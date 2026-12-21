//! Single choke point for the TiKV API v2 `x{keyspace}` physical prefix.
//!
//! Every outbound key is packed here and every inbound key is stripped here.
//! Upper layers only ever see logical keys; a foreign prefix, an empty range
//! end or a range destruction that crosses the keyspace boundary is rejected
//! before any request reaches TiKV.

use core::time::Duration;
use std::{cell::RefCell, time::Instant};

use anydb_base::{
  Error, KeyspaceId, KeyspaceLayout, KeyspaceSlot, KeyspaceUpperBound, RootScope, TimeoutBudget,
  TimeoutKind, ValkeyDomain, validate_valkey_destroy_range, valkey_key_domain,
};
use anydb_kv_proto::{
  coprocessor,
  keyspacepb::{KeyspaceMeta, KeyspaceState},
  kvrpcpb,
};
use anydb_tuple::{ID_LEN, TABLE_PREFIX, decode_i64, encode_memcmp, sql_range_end};
use hio::time::{sleep, timeout_at};
use hipstr::LocalHipStr;

use crate::{
  backend::{DestroyReq, KvClient},
  error::{KvError, KvResult},
  txn::ReadMode,
};

/// Physical table identifiers below this value are reserved for system metadata.
pub const MIN_PHYSICAL_TABLE_ID: i64 = 1024;

/// Fallback TiKV resource control group name when none is configured.
pub const DEFAULT_RESOURCE_GROUP: &str = "default";

/// Number of fixed bounded resource group layers registered by the runtime.
const LAYERED_GROUP_CNT: usize = 6;
/// Maximum distinct node policies retained on one core thread.
const LAYERED_POLICY_MAX_CNT: usize = 8;
/// Layer slot indices shared with the runtime policy ordering.
const IDX_OLTP_HIGH: usize = 0;
const IDX_OLTP_STD: usize = 1;
const IDX_OLAP_BATCH: usize = 2;
const IDX_THROTTLED: usize = 3;
const IDX_INTERNAL_META: usize = 4;
const IDX_INTERNAL_BG: usize = 5;

/// Fixed bounded resource group layer slots in policy order.
#[derive(Debug, Clone)]
struct LayeredGroup {
  group_li: [LocalHipStr<'static>; LAYERED_GROUP_CNT],
}

thread_local! {
  /// Layered resource groups published by the runtime configuration.
  static LAYERED_GROUP_LI: RefCell<Vec<LayeredGroup>> = const { RefCell::new(Vec::new()) };
}

/// Initial delay between two `LoadKeyspace` polls while PD enables a new keyspace.
const KEYSPACE_ENABLE_POLL_DELAY: Duration = Duration::from_millis(50);

/// Keyspace metadata source used while connecting.
pub trait KeyspaceSource {
  /// Loads one keyspace by name.
  fn load_keyspace(&self, name: &str) -> impl Future<Output = KvResult<Option<KeyspaceMeta>>>;

  /// Creates one keyspace through the PD HTTP API v2.
  fn create_keyspace(&self, name: &str) -> impl Future<Output = KvResult<()>>;
}

/// Resolved API v2 keyspace and its precomputed physical bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceCodec {
  id: KeyspaceId,
  name: LocalHipStr<'static>,
  prefix: [u8; 4],
  end_key: KeyspaceUpperBound,
}

impl KeyspaceCodec {
  /// Request source tag of interactive high-priority OLTP work.
  pub const SOURCE_OLTP_HIGH: &'static str = "external_oltp_high";
  /// Request source tag of standard OLTP work.
  pub const SOURCE_OLTP_STD: &'static str = "external_oltp_std";
  /// Request source tag of large scans, aggregations and bulk loads.
  pub const SOURCE_OLAP_BATCH: &'static str = "external_olap_batch";
  /// Request source tag of throttled noisy-tenant work.
  pub const SOURCE_THROTTLED: &'static str = "external_throttled";

  /// Registers the six resource groups of one node policy on this core thread.
  ///
  /// Order is `oltp_high`, `oltp_std`, `olap_batch`, `throttled`,
  /// `internal_meta`, `internal_bg`, matching [`Self::layered_groups`] callers.
  pub fn register_layered_resource_groups(group_li: [&str; LAYERED_GROUP_CNT]) {
    let group_li = group_li.map(|name| LocalHipStr::from(name.trim()));
    LAYERED_GROUP_LI.with(|cell| {
      let mut list = cell.borrow_mut();
      if let Some(existing) = list
        .iter_mut()
        .find(|policy| policy.group_li[1] == group_li[1] || policy.group_li[4] == group_li[4])
      {
        existing.group_li = group_li;
        return;
      }
      if list.len() >= LAYERED_POLICY_MAX_CNT {
        list.remove(0);
      }
      list.push(LayeredGroup { group_li });
    });
  }

  /// Clears registered layered resource groups on this core thread.
  pub fn clear_layered_resource_groups() {
    LAYERED_GROUP_LI.with(|cell| cell.borrow_mut().clear());
  }

  /// Maps a coprocessor workload shape onto a layered request source tag.
  ///
  /// Custom caller labels are preserved; only the generic `external` label is
  /// refined from plan characteristics instead of a fixed benchmark shape.
  pub fn coprocessor_source(
    base: &str,
    analyze: bool,
    paging: bool,
    multi_task: bool,
    not_fill_cache: bool,
    cacheable: bool,
  ) -> Option<&'static str> {
    let base = base.trim();
    if !base.is_empty() && base != "external" {
      return None;
    }
    if analyze || paging || multi_task || not_fill_cache {
      return Some(Self::SOURCE_OLAP_BATCH);
    }
    Some(if cacheable {
      Self::SOURCE_OLTP_HIGH
    } else {
      Self::SOURCE_OLTP_STD
    })
  }

  /// Applies a layered resource group and source tag to one routing context.
  pub fn layer_context(&self, ctx: &mut kvrpcpb::Context, source: &str) {
    ctx.request_source = source.to_owned();
    let Some(control) = ctx.resource_control_context.as_deref_mut() else {
      return;
    };
    if let Some(group) = resolve_layered_group(&control.resource_group_name, source) {
      control.resource_group_name = group.as_str().to_owned();
    }
  }

  /// Builds a codec for an already validated keyspace identifier.
  pub fn new(id: KeyspaceId, name: &str) -> Self {
    Self {
      id,
      name: LocalHipStr::from(name),
      prefix: id.api_v2_prefix(),
      end_key: id.api_v2_upper_bound(),
    }
  }

  /// Keyspace identifier.
  #[inline]
  pub const fn id(&self) -> KeyspaceId {
    self.id
  }

  /// Verifies that this codec belongs to `expected`.
  #[inline]
  pub const fn assert_keyspace_id(&self, expected: KeyspaceId) -> KvResult<()> {
    if self.id.get() != expected.get() {
      return Err(KvError::InvalidKeyspace("keyspace id mismatch"));
    }
    Ok(())
  }

  /// Keyspace name.
  #[inline]
  pub fn name(&self) -> &str {
    self.name.as_str()
  }

  /// Four physical prefix bytes `[b'x', id[2], id[1], id[0]]`.
  #[inline]
  pub const fn prefix(&self) -> &[u8; 4] {
    &self.prefix
  }

  /// Exclusive physical upper bound of this keyspace; never empty.
  #[inline]
  pub fn end_key(&self) -> &[u8] {
    &self.end_key
  }

  /// Prepends the keyspace prefix to one logical key.
  #[inline]
  pub fn pack_key(&self, logical_key: &[u8]) -> Vec<u8> {
    let mut physical = Vec::with_capacity(self.prefix.len() + logical_key.len());
    physical.extend_from_slice(&self.prefix);
    physical.extend_from_slice(logical_key);
    physical
  }

  /// Strips the keyspace prefix, rejecting a key from another keyspace.
  pub fn strip_key<'a>(&self, physical_key: &'a [u8]) -> KvResult<&'a [u8]> {
    physical_key
      .strip_prefix(self.prefix.as_slice())
      .ok_or(KvError::InvalidKeyspace(
        "key outside the configured keyspace",
      ))
  }

  /// Packs a logical half-open range, always producing two non-empty bounds.
  ///
  /// A non-empty end is prefixed with this keyspace prefix, so it always sorts
  /// below the next keyspace prefix (and below `b'y'` for the last keyspace);
  /// only an empty end needs the precomputed keyspace upper bound.
  pub fn pack_range(&self, begin: &[u8], end: &[u8]) -> coprocessor::KeyRange {
    let start = self.pack_key(begin);
    let end = if end.is_empty() {
      self.end_key.to_vec()
    } else {
      self.pack_key(end)
    };
    coprocessor::KeyRange { start, end }
  }

  /// MemComparable bounds `[MCE(prefix), MCE(end_key))` for PD and CDC.
  pub fn mce_bound(&self) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(16);
    let mut end = Vec::with_capacity(16);
    encode_memcmp(&self.prefix, &mut start);
    encode_memcmp(&self.end_key, &mut end);
    (start, end)
  }

  /// MemComparable bounds of one logical sub-range `[start, end)`.
  ///
  /// Both bounds are packed with the API v2 keyspace prefix before the
  /// memcomparable transform, so the result matches the physical key space a
  /// CDC feed observes. An empty `end` is the keyspace upper bound, matching
  /// [`Self::pack_range`]; encoding it as the bare prefix would invert the
  /// interval and produce a range that never covers a row.
  pub fn mce_range(&self, start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let range = self.pack_range(start, end);
    let mut mce_start = Vec::with_capacity(range.start.len() + 16);
    let mut mce_end = Vec::with_capacity(range.end.len() + 16);
    encode_memcmp(&range.start, &mut mce_start);
    encode_memcmp(&range.end, &mut mce_end);
    (mce_start, mce_end)
  }

  /// Rejects a range destruction that leaves this keyspace or touches system data.
  ///
  /// This guard is deliberately local and cannot be bypassed: a caller that
  /// reaches the store layer already proved that `start` belongs to this
  /// keyspace, that `end` stops at its upper bound and that the first physical
  /// table is a user table.
  pub fn validate_unsafe_destroy_range(
    &self,
    start: &[u8],
    end: &[u8],
    min_phys_table_id: i64,
  ) -> KvResult<()> {
    if !start.starts_with(self.prefix.as_slice()) {
      return Err(KvError::UnsafeDestroyRejected(
        "range start is outside the configured keyspace",
      ));
    }
    if end.is_empty() || end > self.end_key.as_slice() {
      return Err(KvError::UnsafeDestroyRejected(
        "range end crosses the keyspace upper bound",
      ));
    }
    if start >= end {
      return Err(KvError::UnsafeDestroyRejected("empty destroy range"));
    }
    let logical = self.strip_key(start)?;
    // Control-domain keys (`SYS_VALKEY_*`) never enter data-domain sweeps;
    // data-domain ranges delegate strictly to the shared `anydb_base` parser
    // and validator so org, generation, database, and container version
    // bounds never drift across crates.
    match valkey_key_domain(logical) {
      Some(ValkeyDomain::Control) => {
        return Err(KvError::UnsafeDestroyRejected(
          "valkey control domain cannot be destroyed by unsafe_destroy_range",
        ));
      }
      Some(ValkeyDomain::Data) => {
        let end = self.strip_key(end).map_err(|_| {
          KvError::UnsafeDestroyRejected("valkey range end is outside the configured keyspace")
        })?;
        return validate_valkey_destroy_range(logical, end).map_err(|err| match err {
          Error::Scope(msg) => KvError::UnsafeDestroyRejected(msg),
          _ => KvError::UnsafeDestroyRejected("invalid valkey destroy range"),
        });
      }
      None => {}
    }
    let table = sql_table_id(logical)?;
    if table < min_phys_table_id {
      return Err(KvError::UnsafeDestroyRejected(
        "range touches a system or reserved table",
      ));
    }
    // A SQL range must end at the unique bound derived from its start, so a
    // tampered endpoint can never widen the destruction into a later table or
    // the keyspace edge. The bound is produced by the same shared rule as the
    // GC task producer and stays inside the owning table or scope interval.
    let expected_end =
      sql_range_end(logical).ok_or(KvError::UnsafeDestroyRejected("malformed sql range start"))?;
    let end_logical = self.strip_key(end).map_err(|_| {
      KvError::UnsafeDestroyRejected("sql range end is outside the configured keyspace")
    })?;
    if end_logical != expected_end.as_slice()
      && !is_phys_extent_range(logical, end_logical, table, min_phys_table_id)
    {
      return Err(KvError::UnsafeDestroyRejected(
        "sql range end does not match the table interval",
      ));
    }
    Ok(())
  }

  /// Builds the routing context attached to every outbound request.
  pub fn build_context(&self, cfg: ContextCfg<'_>) -> KvResult<kvrpcpb::Context> {
    if let Some(kind) = cfg.budget.expired_kind(cfg.now) {
      return Err(KvError::Timeout(kind));
    }
    let remaining_ms = cfg.budget.remaining_ms(cfg.now).unwrap_or(0);
    let trimmed_group = cfg.resource_group.trim();
    let raw_group = if trimmed_group.is_empty() {
      DEFAULT_RESOURCE_GROUP.to_owned()
    } else {
      trimmed_group.to_owned()
    };
    let resource_group_name = resolve_layered_group(&raw_group, cfg.request_source)
      .map_or(raw_group, |group| group.as_str().to_owned());
    let resource_control = kvrpcpb::ResourceControlContext {
      resource_group_name,
      penalty: None,
      override_priority: cfg.override_priority,
    };
    Ok(kvrpcpb::Context {
      region_id: 0,
      region_epoch: None,
      peer: None,
      term: 0,
      priority: 0,
      isolation_level: cfg.read_mode.isolation_level(),
      not_fill_cache: cfg.not_fill_cache,
      sync_log: false,
      record_time_stat: false,
      record_scan_stat: false,
      replica_read: cfg.read_mode.is_follower(),
      resolved_lock_li: cfg.resolved_lock_li,
      max_execution_duration_ms: remaining_ms,
      applied_index: 0,
      task_id: 0,
      stale_read: cfg.read_mode.is_stale(),
      resource_group_tag: Vec::new(),
      disk_full_opt: if cfg.disk_full_allowed {
        kvrpcpb::DiskFullOpt::AllowedOnAlmostFull as i32
      } else {
        kvrpcpb::DiskFullOpt::NotAllowedOnFull as i32
      },
      is_retry_request: cfg.is_retry_request,
      api_version: kvrpcpb::ApiVersion::V2 as i32,
      committed_lock_li: cfg.committed_lock_li,
      trace_context: None,
      request_source: cfg.request_source.to_owned(),
      txn_source: cfg.txn_source,
      busy_threshold_ms: cfg.busy_threshold_ms,
      resource_control_context: Some(Box::new(resource_control)),
      keyspace_id: self.id.get(),
      bucket_version: cfg.bucket_version,
      source_stmt: None,
      cluster_id: cfg.cluster_id,
      // Every request declares that this client parses shared-lock wrappers
      // and resolves each nested holder. A store that cannot serve that
      // contract answers with a structured `IncompatibleRequest`.
      txn_protocol_version: kvrpcpb::TxnProtocolVersion::SharedLock as u32,
    })
  }
}

/// Exclusive upper bound of the contiguous physical table extent band.
pub const PHYS_EXTENT_BAND_END: i64 = 1_i64 << 30;

/// Exclusive end of the allocator-issued contiguous extent starting at `start`.
fn expected_phys_extent_end(start: i64) -> Option<i64> {
  if start < MIN_PHYSICAL_TABLE_ID {
    return None;
  }
  const SIZE_LI: [i64; 5] = [64, 256, 1_024, 4_096, 65_536];
  let mut boundary = MIN_PHYSICAL_TABLE_ID;
  for size in SIZE_LI {
    if start == boundary {
      return start.checked_add(size).filter(|end| *end <= PHYS_EXTENT_BAND_END);
    }
    boundary = boundary.checked_add(size)?;
  }
  if start < boundary || (start - boundary) % 65_536 != 0 {
    return None;
  }
  start
    .checked_add(65_536)
    .filter(|end| *end <= PHYS_EXTENT_BAND_END)
}

/// Whether `[start, end)` is one complete allocator-issued physical extent.
fn is_phys_extent_range(
  logical_start: &[u8],
  logical_end: &[u8],
  start_id: i64,
  min_phys_table_id: i64,
) -> bool {
  let Some(raw) = logical_start.strip_prefix(&[TABLE_PREFIX]) else {
    return false;
  };
  if raw.len() != ID_LEN {
    return false;
  }
  let Some(raw_end) = logical_end.strip_prefix(&[TABLE_PREFIX]) else {
    return false;
  };
  if raw_end.len() != ID_LEN {
    return false;
  }
  let Ok(end_id) = decode_i64(raw_end) else {
    return false;
  };
  start_id >= min_phys_table_id.max(MIN_PHYSICAL_TABLE_ID)
    && start_id < end_id
    && end_id <= PHYS_EXTENT_BAND_END
    && expected_phys_extent_end(start_id) == Some(end_id)
}

/// Resolves the layered group of one request source against registered policies.
fn resolve_layered_group(base: &str, source: &str) -> Option<LocalHipStr<'static>> {
  let base = base.trim();
  let source = source.trim();
  LAYERED_GROUP_LI.with(|cell| {
    for policy in cell.borrow().iter() {
      let group_li = &policy.group_li;
      let is_std = group_li[IDX_OLTP_STD].as_str() == base;
      let is_meta = group_li[IDX_INTERNAL_META].as_str() == base;
      if !is_std && !is_meta {
        continue;
      }
      let idx = if source.starts_with("internal_") {
        if ["ddl", "gc", "backfill", "compact", "stats", "partition"]
          .iter()
          .any(|tag| source.contains(tag))
        {
          IDX_INTERNAL_BG
        } else {
          IDX_INTERNAL_META
        }
      } else if !is_std {
        IDX_INTERNAL_META
      } else if source.contains("olap") {
        IDX_OLAP_BATCH
      } else if source.contains("throttl") {
        IDX_THROTTLED
      } else if source.contains("oltp_high") {
        IDX_OLTP_HIGH
      } else {
        IDX_OLTP_STD
      };
      return Some(group_li[idx].clone());
    }
    None
  })
}

/// Extracts the physical table identifier of one logical SQL key.
fn sql_table_id(logical: &[u8]) -> KvResult<i64> {
  logical
    .strip_prefix(&[TABLE_PREFIX])
    .and_then(|raw| raw.get(..ID_LEN))
    .map(decode_i64)
    .transpose()
    .map_err(|_| KvError::UnsafeDestroyRejected("malformed table key"))?
    .ok_or(KvError::UnsafeDestroyRejected(
      "range does not start at a table",
    ))
}

/// Inputs of [`KeyspaceCodec::build_context`].
#[derive(Debug, Clone)]
pub struct ContextCfg<'a> {
  /// Cluster identifier reported by PD.
  pub cluster_id: u64,
  /// Remaining deadline budget of the running statement.
  pub budget: TimeoutBudget,
  /// Monotonic reading used to evaluate the budget.
  pub now: Instant,
  /// Read routing mode.
  pub read_mode: ReadMode,
  /// Transaction source marker; zero for ordinary SQL.
  pub txn_source: u64,
  /// Resource control group name.
  pub resource_group: &'a str,
  /// Bucket version of the routed region; zero disables buckets.
  pub bucket_version: u64,
  /// Follower-read hedge threshold in milliseconds.
  pub busy_threshold_ms: u32,
  /// Metrics label of the request source.
  pub request_source: &'a str,
  /// Skip filling the block cache.
  pub not_fill_cache: bool,
  /// Resource control priority override.
  pub override_priority: u64,
  /// Whether a cleanup request may proceed on an almost-full store.
  pub disk_full_allowed: bool,
  /// Whether this request is a retry of an earlier attempt.
  pub is_retry_request: bool,
  /// Resolved transaction start timestamps carried by the context.
  ///
  /// The lists are owned so `build_context` can move them into the request
  /// instead of cloning an already allocated vector.
  pub resolved_lock_li: Vec<u64>,
  /// Commit timestamps of resolved transactions.
  pub committed_lock_li: Vec<u64>,
}

impl Default for ContextCfg<'_> {
  fn default() -> Self {
    Self {
      cluster_id: 0,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      read_mode: ReadMode::Leader,
      txn_source: 0,
      resource_group: DEFAULT_RESOURCE_GROUP,
      bucket_version: 0,
      busy_threshold_ms: 0,
      request_source: "external",
      not_fill_cache: false,
      override_priority: 0,
      disk_full_allowed: false,
      is_retry_request: false,
      resolved_lock_li: Vec::new(),
      committed_lock_li: Vec::new(),
    }
  }
}

/// Resolves a root scope through `keyspacepb.LoadKeyspace`.
pub async fn resolve_keyspace<S: KeyspaceSource>(
  source: &S,
  scope: &RootScope,
  auto_create: bool,
) -> KvResult<KeyspaceCodec> {
  if let RootScope::Id(id) = scope {
    // An explicit identifier skips the name lookup, but a metadata record
    // that is reachable under the conventional name must still be enabled;
    // silently accepting a disabled or foreign keyspace would route an org
    // into storage that the control plane already fenced off.
    let name = format!("ks_{}", id.get());
    if let Some(meta) = source.load_keyspace(&name).await?
      && meta.id == Some(id.get())
    {
      return enabled_codec(&meta);
    }
    return Ok(KeyspaceCodec::new(*id, &name));
  }
  let name = scope
    .keyspace_name()
    .ok_or(KvError::InvalidKeyspace("missing keyspace name"))?;
  if !auto_create {
    let meta = named_meta(source, name)
      .await?
      .ok_or(KvError::InvalidKeyspace("keyspace does not exist"))?;
    return enabled_codec(&meta);
  }
  // Bound the entire attempt, including all RPCs and sleeps, by one deadline.
  timeout_at(
    Instant::now() + KEYSPACE_CREATE_TIMEOUT,
    ensure_keyspace(source, name),
  )
  .await
  .map_err(|_| KvError::Timeout(TimeoutKind::Statement))?
}

// PD may wait for TiKV region splitting before publishing a new name.
/// Shared by startup resolution and its HTTP create request.
pub(crate) const KEYSPACE_CREATE_TIMEOUT: Duration = Duration::from_secs(15);
const KEYSPACE_RETRY_CNT: u32 = 5;

async fn named_meta<S: KeyspaceSource>(source: &S, name: &str) -> KvResult<Option<KeyspaceMeta>> {
  let meta = source.load_keyspace(name).await?;
  if let Some(row) = &meta {
    if row.name != name {
      return Err(KvError::InvalidKeyspace("keyspace name mismatch"));
    }
    KeyspaceId::new(
      row
        .id
        .ok_or(KvError::InvalidKeyspace("keyspace id is missing"))?,
    )?;
  }
  Ok(meta)
}

/// Retry a rolled-back create only while the name remains unclaimed.
/// Once PD has exposed a disabled row, pin its ID and only poll for enablement.
async fn ensure_keyspace<S: KeyspaceSource>(source: &S, name: &str) -> KvResult<KeyspaceCodec> {
  let mut meta = named_meta(source, name).await?;
  for round in 0..=KEYSPACE_RETRY_CNT {
    if meta.is_some() {
      break;
    }
    let conflict = match source.create_keyspace(name).await {
      Ok(()) => None,
      Err(err) if err.keyspace_txn_conflict() => Some(err),
      Err(err) if err.keyspace_exists() => None,
      Err(err) => return Err(err),
    };
    meta = named_meta(source, name).await?;
    let Some(err) = conflict else { break };
    if meta.is_some() {
      break;
    }
    if round == KEYSPACE_RETRY_CNT {
      return Err(err);
    }
    sleep(Duration::from_millis(10 << round)).await;
    meta = named_meta(source, name).await?;
  }
  // Region splits may outlast a fixed poll count. Only the outer deadline
  // bounds the wait once a create succeeded or another node won the name.
  let mut seen_id = None;
  let mut delay = KEYSPACE_ENABLE_POLL_DELAY;
  loop {
    if let Some(row) = &meta {
      if seen_id.is_some() && seen_id != row.id {
        return Err(KvError::InvalidKeyspace(
          "keyspace id changed during creation",
        ));
      }
      if row.state != KeyspaceState::Disabled as i32 {
        return enabled_codec(row);
      }
      seen_id = row.id;
    }
    sleep(delay).await;
    delay = (delay * 2).min(Duration::from_millis(300));
    meta = named_meta(source, name).await?;
  }
}

/// Resolves (and optionally creates) every requested slot in `layout`.
pub async fn resolve_keyspace_layout<S: KeyspaceSource>(
  source: &S,
  layout: &KeyspaceLayout,
  slot_li: &[KeyspaceSlot],
  auto_create: bool,
) -> KvResult<Vec<(KeyspaceSlot, KeyspaceCodec)>> {
  let mut out = Vec::with_capacity(slot_li.len());
  for &slot in slot_li {
    let name = layout.name_for(slot);
    let scope = RootScope::named(name.as_str())?;
    let codec = resolve_keyspace(source, &scope, auto_create).await?;
    out.push((slot, codec));
  }
  Ok(out)
}

/// Validates that the loaded keyspace is enabled and inside the 24-bit space.
fn enabled_codec(meta: &KeyspaceMeta) -> KvResult<KeyspaceCodec> {
  if meta.state != KeyspaceState::Enabled as i32 {
    return Err(KvError::InvalidKeyspace("keyspace is not enabled"));
  }
  let id = meta
    .id
    .ok_or(KvError::InvalidKeyspace("keyspace id is missing"))?;
  let id = KeyspaceId::new(id)?;
  Ok(KeyspaceCodec::new(id, &meta.name))
}

/// Validates and then destroys one logical range on every replica store.
///
/// The guard runs before any byte leaves the process, so an out-of-keyspace or
/// system-table range is rejected locally.
pub async fn unsafe_destroy_range<B: KvClient>(
  backend: &B,
  start: &[u8],
  end: &[u8],
  min_phys_table_id: i64,
  budget: TimeoutBudget,
  now: Instant,
) -> KvResult<()> {
  let codec = backend.keyspace();
  let physical_start = codec.pack_key(start);
  let physical_end = if end.is_empty() {
    codec.end_key().to_vec()
  } else {
    codec.pack_key(end)
  };
  let min_phys_table_id = min_phys_table_id.max(MIN_PHYSICAL_TABLE_ID);
  codec.validate_unsafe_destroy_range(&physical_start, &physical_end, min_phys_table_id)?;
  let req = DestroyReq::new(physical_start, physical_end, budget, now)?;
  backend.destroy_range(req).await
}
