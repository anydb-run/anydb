//! Single choke point for the TiKV API v2 `x{keyspace}` physical prefix.
//!
//! Every outbound key is packed here and every inbound key is stripped here.
//! Upper layers only ever see logical keys; a foreign prefix, an empty range
//! end or a range destruction that crosses the keyspace boundary is rejected
//! before any request reaches TiKV.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{
  Error, KeyspaceId, KeyspaceLayout, KeyspaceSlot, KeyspaceUpperBound, RootScope, TimeoutBudget,
  TimeoutKind, ValkeyDomain, validate_valkey_destroy_range, valkey_key_domain,
};
use anydb_kv_proto::{
  coprocessor,
  keyspacepb::{KeyspaceMeta, KeyspaceState},
  kvrpcpb,
};
use anydb_tuple::{ID_LEN, TABLE_PREFIX, decode_i64, encode_i64, encode_memcmp};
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
  pub fn pack_range(&self, begin: &[u8], end: &[u8]) -> coprocessor::KeyRange {
    let start = self.pack_key(begin);
    let mut end = if end.is_empty() {
      self.end_key.to_vec()
    } else {
      self.pack_key(end)
    };
    if end.as_slice() > self.end_key.as_slice() {
      end = self.end_key.to_vec();
    }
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
    let physical_start = self.pack_key(start);
    let physical_end = if end.is_empty() {
      self.end_key.to_vec()
    } else {
      self.pack_key(end)
    };
    let mut mce_start = Vec::with_capacity(physical_start.len() + 16);
    let mut mce_end = Vec::with_capacity(physical_end.len() + 16);
    encode_memcmp(&physical_start, &mut mce_start);
    encode_memcmp(&physical_end, &mut mce_end);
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
    // An explicit SQL range must end at the keyspace bound or at a later user
    // table; a lower end would silently re-sweep data below the start.
    if end != self.end_key.as_slice() {
      let end_logical = self.strip_key(end).map_err(|_| {
        KvError::UnsafeDestroyRejected("sql range end is outside the configured keyspace")
      })?;
      let end_table = sql_table_id(end_logical)?;
      if end_table < min_phys_table_id || end_table < table {
        return Err(KvError::UnsafeDestroyRejected(
          "sql range end crosses a system or earlier table",
        ));
      }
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
    let resource_group_name = if trimmed_group.is_empty() {
      DEFAULT_RESOURCE_GROUP.to_owned()
    } else {
      trimmed_group.to_owned()
    };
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

/// Builds the physical key of `table` plus `handle`.
pub fn table_key(codec: &KeyspaceCodec, table: i64, handle: &[u8]) -> Vec<u8> {
  // Build the physical key in one allocation instead of a logical buffer plus
  // a second keyspace-prefix copy.
  let mut key = Vec::with_capacity(codec.prefix().len() + 1 + ID_LEN + handle.len());
  key.extend_from_slice(codec.prefix().as_slice());
  key.push(TABLE_PREFIX);
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(handle);
  key
}
