//! Durable `<prefix>_sys` org loader and write-skew-free quota slices.
//!
//! [`TiKvOrgStore`] reads the five org control-plane tables at one
//! snapshot timestamp and rebuilds a [`OrgSnapshot`]. Quota reservation runs
//! an optimistic read/prewrite/commit loop on `SYS_CONN_LEASE`: every node
//! scans its scope, sums the live slices of the other nodes and writes its own
//! slice together with a shared fence row, so two nodes under snapshot
//! isolation can never both oversell the same cap. The commit itself is
//! delegated to the single catalog transaction kernel.

mod crud;
mod directory;
mod lease;
mod node_lease;
pub(crate) mod provision;
pub(crate) mod reserve;
mod resource_group;
mod write;

use std::time::Instant;

use anydb_base::{
  DatabaseId, EngineKind, LeaseOwnerId, MetaUsageCtx, MetaUsageDelta, NodeId, OrgId, PrefixRange,
  RoleId, TimeoutBudget, Tso, cas_backoff_wait, next_key, tso_physical_ms,
};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
pub use directory::{DB_RESOURCE_PAGE_MAX, DbRename, DbRetirePage};
use ihash::HashMap;
pub use resource_group::ResourceGroupClient;
pub use write::OrgDestroyPage;

use crate::{
  auth::{IdentityFuture, IdentityLoader},
  cluster_node_id_of,
  error::{Error, Result, check_budget},
  key::{
    ConnLeaseScope, acl_key, acl_prefix, decode_u64_be, engine_alloc_key, engine_alloc_prefix,
    grant_org_prefix, grant_rev_org_prefix, grant_user_prefix, org_key, org_name_key, org_role_key,
    org_role_name_key, org_role_prefix, parse_grant_rev_key, platform_binding_key,
    platform_binding_prefix, user_key, user_name_org_prefix, user_org_prefix,
  },
  lookup::OrgLoader,
  model::{
    ConnLeaseSlice, DbGrant, EngineAllocation, OrgMetaRow, OrgRole, OrgSnapshot, UserRecord,
  },
};

/// Metrics label of every internal org-control-plane request.
pub const REQUEST_SOURCE: &str = "internal_org";
/// Conditional-update attempts before a lease conflict is reported.
pub const MAX_CAS_ROUND: u32 = 16;
/// Rows read by one snapshot scan round trip.
const SCAN_LIMIT: u32 = 512;

/// Rows read by one identity-closure ACL scan round trip.
const IDENTITY_SCAN_LIMIT: u32 = 128;
/// Byte length of one scope fence row: generation followed by the scope cap.
const FENCE_ROW_LEN: usize = 16;
/// Fence cap sentinel recording an unlimited scope.
const FENCE_CAP_UNLIMITED: u64 = u64::MAX;

/// Shared scope fence serializing reservations and renewals.
///
/// The generation is bumped by every writer that changes any slice of the
/// scope, so a concurrent reservation and renewal conflict on this row instead
/// of overwriting each other's capacity computation. The cap remembers the
/// last cluster cap applied to the scope, which is the only cap source for a
/// database layer that has no persisted control-plane row.
#[derive(Debug, Clone, Copy)]
struct FenceRow {
  /// Monotonic write generation.
  generation: u64,
  /// Last cap applied to the scope; `None` means the scope was unlimited.
  cap: Option<u32>,
}

impl FenceRow {
  /// Decodes one durable fence row.
  fn decode(raw: &[u8]) -> Result<Self> {
    let raw: [u8; FENCE_ROW_LEN] = raw.try_into().map_err(|_| Error::CorruptValue)?;
    let generation = u64::from_be_bytes(raw[..8].try_into().map_err(|_| Error::CorruptValue)?);
    let cap_raw = u64::from_be_bytes(raw[8..].try_into().map_err(|_| Error::CorruptValue)?);
    let cap = match cap_raw {
      FENCE_CAP_UNLIMITED => None,
      value if value <= u64::from(u32::MAX) => Some(value as u32),
      _ => return Err(Error::CorruptValue),
    };
    Ok(Self { generation, cap })
  }

  /// Encodes one durable fence row.
  fn encode(&self) -> [u8; FENCE_ROW_LEN] {
    let mut out = [0_u8; FENCE_ROW_LEN];
    out[..8].copy_from_slice(&self.generation.to_be_bytes());
    let cap_raw = self.cap.map_or(FENCE_CAP_UNLIMITED, u64::from);
    out[8..].copy_from_slice(&cap_raw.to_be_bytes());
    out
  }
}

/// Effective cluster cap of one quota scope resolved from the control plane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScopeCap {
  /// The control plane bounds the scope at a finite count.
  Capped(u32),
  /// The control plane leaves the scope unlimited.
  Unlimited,
  /// The control plane cannot supply this layer; use the fence-recorded cap.
  Unknown,
}

impl ScopeCap {
  /// Maps a persisted zero-means-unlimited cap onto [`ScopeCap`].
  fn of_limit(limit: u32) -> Self {
    if limit == 0 {
      Self::Unlimited
    } else {
      Self::Capped(limit)
    }
  }
}

/// One connection-quota reservation request.
#[derive(Debug, Clone, Copy)]
pub struct LeaseReq {
  /// Quota dimension being reserved.
  pub scope: ConnLeaseScope,
  /// Compute node asking for the slice.
  pub node_id: NodeId,
  /// Process-incarnation nonce of the asking node.
  pub owner_id: LeaseOwnerId,
  /// Absolute minimum grant required by the caller (existing base plus need).
  pub min_granted: u32,
  /// Maximum additional credits requested on top of the current grant.
  pub max_granted: u32,
  /// Lease time-to-live in PD TSO physical milliseconds.
  pub ttl_ms: u64,
  /// Cluster-wide cap of the whole scope.
  pub global_cap: u32,
}

/// Durable connection-quota store used by the authentication plane.
///
/// The trait is statically dispatched so a protocol engine binds its own
/// storage seam without a trait object, lock or `Send` requirement.
pub trait ConnLeaseStore {
  /// Current PD TSO physical millisecond.
  fn now_ms(&self) -> impl Future<Output = Result<u64>>;

  /// Reserves or extends one node slice, or reports that the cap is exhausted.
  fn reserve_slice(
    &self,
    req: LeaseReq,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<ConnLeaseSlice>>>;

  /// Extends the expiry of one owned slice.
  fn renew_slice(
    &self,
    slice: &ConnLeaseSlice,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<ConnLeaseSlice>>;

  /// Deletes one slice only while the stored row still matches the caller's
  /// copy, so a renewal or re-fence that replaced it is never erased.
  fn release_slice(
    &self,
    slice: &ConnLeaseSlice,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Deletes every expired slice of one scope and returns the count.
  fn sweep_expired_slice(
    &self,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u32>>;
}

/// Destination receiving committed org control-plane metadata deltas.
pub trait OrgMetaRecorder: Clone {
  /// Records one committed org-wide metadata delta.
  fn record_org_meta(&self, org_id: OrgId, delta: MetaUsageDelta);
}

impl OrgMetaRecorder for () {
  #[inline]
  fn record_org_meta(&self, _org_id: OrgId, _delta: MetaUsageDelta) {}
}

impl OrgMetaRecorder for MetaUsageCtx {
  fn record_org_meta(&self, org_id: OrgId, delta: MetaUsageDelta) {
    self.record(org_id, DatabaseId::new(0), delta);
  }
}

/// TiKV-backed org loader and quota store.
#[derive(Clone)]
pub struct TiKvOrgStore<B: KvClient + Clone + 'static, R: OrgMetaRecorder = ()> {
  backend: B,
  meta_usage: R,
}

/// Whether one control-plane error is an optimistic CAS conflict.
#[inline]
pub(super) fn is_conflict(err: &Error) -> bool {
  matches!(err, Error::Kv(kv) if is_cas_conflict(kv))
}

/// Waits one bounded CAS backoff when `err` is retryable within `MAX_CAS_ROUND`.
pub(super) async fn retry_cas(attempt: &mut u32, err: Error, budget: TimeoutBudget) -> Result<()> {
  if is_conflict(&err) {
    if *attempt < MAX_CAS_ROUND {
      cas_backoff_wait(*attempt, budget).await?;
      *attempt += 1;
      return Ok(());
    }
    return Err(Error::Conflict { attempt: *attempt });
  }
  Err(err)
}

/// One decoded peer slice row: its durable key, node and slice payload.
type PeerSlice = (Vec<u8>, NodeId, ConnLeaseSlice);

impl<B: KvClient + Clone + 'static> TiKvOrgStore<B, ()> {
  /// Creates a store without metadata usage recording.
  ///
  /// Prefer [`Self::with_meta_usage`] for production writers. The explicit
  /// `without_metering` name documents callers that intentionally skip billing.
  #[inline]
  pub fn new(backend: B) -> Self {
    Self::without_metering(backend)
  }

  /// Binds the store to one transaction client with no metadata recorder.
  #[inline]
  pub fn without_metering(backend: B) -> Self {
    Self {
      backend,
      meta_usage: (),
    }
  }
}

impl<B: KvClient + Clone + 'static, R: OrgMetaRecorder> TiKvOrgStore<B, R> {
  /// Binds the store to an explicit metadata usage recorder.
  #[inline]
  pub fn with_meta_usage(backend: B, meta_usage: R) -> Self {
    Self {
      backend,
      meta_usage,
    }
  }

  /// Borrows the metadata usage recorder receiving committed org deltas.
  #[inline]
  pub fn meta_usage(&self) -> &R {
    &self.meta_usage
  }

  /// Reads one key at `ts`, returning its value when it exists.
  async fn get_one(&self, key: &[u8], ts: u64, budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    let req = GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(REQUEST_SOURCE.into()),
    };
    let value_li = self.backend.get(req).await?;
    Ok(value_li.into_iter().next().flatten())
  }

  /// Scans one prefix at `ts` until it is exhausted.
  async fn scan_all(
    &self,
    begin: Vec<u8>,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    self
      .scan_prefix_paged(begin, SCAN_LIMIT, ts, budget, |page| {
        out.extend(page);
      })
      .await?;
    Ok(out)
  }

  /// Scans one prefix page by page and hands every page to `on_page`.
  ///
  /// The caller consumes a page before the next request starts, so one request
  /// stays in flight and a cancelled or budget-expired load never publishes a
  /// partial result.
  async fn scan_prefix_paged(
    &self,
    begin: Vec<u8>,
    limit: u32,
    ts: u64,
    budget: TimeoutBudget,
    mut on_page: impl FnMut(Vec<(Vec<u8>, Vec<u8>)>),
  ) -> Result<()> {
    let end = PrefixRange::new(&begin)
      .end()
      .map(<[u8]>::to_vec)
      .unwrap_or_default();
    let mut cursor = begin;
    loop {
      check_budget(&budget)?;
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor,
          end: end.clone(),
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      let full = pair_li.len() == limit as usize;
      let Some(last) = pair_li.last() else {
        break;
      };
      cursor = next_key(&last.0);
      on_page(pair_li);
      if !full {
        break;
      }
    }
    Ok(())
  }

  /// Scans one bounded prefix page and returns the continuation key when the
  /// page has more rows.
  async fn scan_prefix_page(
    &self,
    prefix: &[u8],
    cursor: &[u8],
    limit: u32,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, Option<Vec<u8>>)> {
    let end = PrefixRange::new(prefix)
      .end()
      .map(<[u8]>::to_vec)
      .ok_or(Error::CorruptKey)?;
    let begin = if cursor.is_empty() {
      prefix.to_vec()
    } else {
      cursor.to_vec()
    };
    if !begin.starts_with(prefix) || begin >= end {
      return Err(Error::CorruptKey);
    }
    let limit = limit.max(1);
    let pair_li = self
      .backend
      .scan(ScanReq {
        begin,
        end,
        limit,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    let next_cursor = if pair_li.len() == limit as usize {
      pair_li.last().map(|(key, _)| next_key(key))
    } else {
      None
    };
    Ok((pair_li, next_cursor))
  }

  /// Commits one mutation list through the shared transaction kernel.
  async fn mutate(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    Ok(
      commit_mutation_li_at(
        &self.backend,
        start_ts,
        mutation_li,
        primary,
        budget,
        REQUEST_SOURCE,
      )
      .await?,
    )
  }

  /// Resolves the current cluster cap of one quota scope at `ts`.
  ///
  /// The org row owns the org layer, the engine allocation row owns the engine
  /// layer and the role row owns the role layer. A database cap is a login
  /// policy that is never persisted in the control plane, and a raw node test
  /// may omit the org rows altogether, so both report [`ScopeCap::Unknown`] and
  /// renewal falls back to the fence-recorded cap.
  async fn scope_cap_at(
    &self,
    scope: ConnLeaseScope,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<ScopeCap> {
    if matches!(scope, ConnLeaseScope::Database { .. }) {
      return Ok(ScopeCap::Unknown);
    }
    let org_id = scope.org_id();
    let Some(org_raw) = self.get_one(&org_key(org_id), ts, budget).await? else {
      return Ok(ScopeCap::Unknown);
    };
    let meta_row = OrgMetaRow::decode(&org_raw)?;
    if meta_row.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    match scope {
      ConnLeaseScope::Org { .. } => Ok(ScopeCap::of_limit(meta_row.meta.max_conn)),
      ConnLeaseScope::Engine { engine, .. } => {
        let Some(raw) = self
          .get_one(&engine_alloc_key(org_id, engine), ts, budget)
          .await?
        else {
          return Ok(ScopeCap::Unknown);
        };
        let allocation = EngineAllocation::decode(&raw)?;
        if allocation.org_id != org_id || allocation.engine != engine {
          return Err(Error::CorruptKey);
        }
        Ok(ScopeCap::of_limit(allocation.max_conn))
      }
      ConnLeaseScope::Role {
        engine, role_id, ..
      } => {
        let Some(raw) = self
          .get_one(&org_role_key(org_id, engine, role_id), ts, budget)
          .await?
        else {
          return Ok(ScopeCap::Unknown);
        };
        let role = OrgRole::decode(&raw)?;
        if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
          return Err(Error::CorruptKey);
        }
        Ok(match role.conn_limit {
          0 => ScopeCap::Capped(0),
          limit if limit > 0 => {
            ScopeCap::Capped(u32::try_from(limit).map_err(|_| Error::CorruptValue)?)
          }
          _ => ScopeCap::Unlimited,
        })
      }
      ConnLeaseScope::Database { .. } => Ok(ScopeCap::Unknown),
    }
  }

  /// Current PD TSO physical time in microseconds.
  pub async fn tso_us(&self) -> Result<u64> {
    let ts = self.backend.tso().await?;
    Ok(tso_physical_ms(ts).saturating_mul(1_000))
  }

  /// Loads one org at an explicit snapshot timestamp.
  ///
  /// `known_name_raw` carries the routing-name row when the caller already read
  /// it, so a name-keyed load never reads and decodes the same index row twice.
  async fn load_at(
    &self,
    org_id: OrgId,
    expect_name: Option<&str>,
    known_name_raw: Option<Vec<u8>>,
    read_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgSnapshot>> {
    let main_key = org_key(org_id);
    let Some(main_raw) = self.get_one(&main_key, read_ts, budget).await? else {
      return Ok(None);
    };
    let meta_row = OrgMetaRow::decode(&main_raw)?;
    if meta_row.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    if let Some(name) = expect_name
      && meta_row.meta.name.as_str() != name
    {
      return Err(Error::CorruptKey);
    }
    let name_key = org_name_key(meta_row.meta.name.as_str());
    let name_raw = match known_name_raw {
      Some(raw) => raw,
      None => self
        .get_one(&name_key, read_ts, budget)
        .await?
        .ok_or(Error::CorruptKey)?,
    };
    if decode_u64_be(&name_raw)? != org_id.get() {
      return Err(Error::CorruptKey);
    }
    let mut row_li = vec![(main_key, main_raw), (name_key, name_raw)];
    // The eight child directories are independent prefixes, so one cold load
    // scans all of them concurrently in a single round trip.
    let (
      ((alloc_pair, role_pair), (acl_pair, binding_pair)),
      ((user_pair, user_name_pair), (grant_pair, grant_rev_pair)),
    ) = hio::try_join(
      hio::try_join(
        hio::try_join(
          self.scan_all(engine_alloc_prefix(org_id), read_ts, budget),
          self.scan_all(org_role_prefix(org_id), read_ts, budget),
        ),
        hio::try_join(
          self.scan_all(acl_prefix(org_id), read_ts, budget),
          self.scan_all(platform_binding_prefix(org_id), read_ts, budget),
        ),
      ),
      hio::try_join(
        hio::try_join(
          self.scan_all(user_org_prefix(org_id), read_ts, budget),
          self.scan_all(user_name_org_prefix(org_id), read_ts, budget),
        ),
        hio::try_join(
          self.scan_all(grant_org_prefix(org_id), read_ts, budget),
          self.scan_all(grant_rev_org_prefix(org_id), read_ts, budget),
        ),
      ),
    )
    .await?;
    row_li.extend(alloc_pair);
    row_li.extend(role_pair);
    row_li.extend(acl_pair);
    row_li.extend(binding_pair);
    row_li.extend(user_pair);
    row_li.extend(user_name_pair);
    row_li.extend(grant_pair);
    row_li.extend(grant_rev_pair);
    let mut snapshot = OrgSnapshot::decode_row_li(&row_li)?;
    if snapshot.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    snapshot.commit_ts = snapshot.commit_ts.max(Tso::new(read_ts));
    Ok(Some(snapshot))
  }

  /// Loads the identity closure of one login at an explicit read timestamp.
  ///
  /// The org and role resolve by point reads, the engine allocation and
  /// platform binding are point reads of their own keys, and the ACL scan stays
  /// under the authenticated role prefix. Unrelated roles and their ACLs are
  /// therefore never read, decoded or retained.
  async fn load_identity_at(
    &self,
    org_name: &str,
    engine: EngineKind,
    role_name: &str,
    read_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgSnapshot>> {
    let name_key = org_name_key(org_name);
    let Some(name_raw) = self.get_one(&name_key, read_ts, budget).await? else {
      return Ok(None);
    };
    let org_id = OrgId::new(decode_u64_be(&name_raw)?);
    let main_key = org_key(org_id);
    let alloc_key = engine_alloc_key(org_id, engine);
    let role_name_key = org_role_name_key(org_id, engine, role_name);
    let mut head_li = self
      .get_many(
        &[main_key.clone(), alloc_key.clone(), role_name_key.clone()],
        read_ts,
        budget,
      )
      .await?
      .into_iter();
    let Some(main_raw) = head_li.next().flatten() else {
      return Ok(None);
    };
    let meta_row = OrgMetaRow::decode(&main_raw)?;
    if meta_row.meta.org_id != org_id || meta_row.meta.name.as_str() != org_name {
      return Err(Error::CorruptKey);
    }
    let mut row_li = vec![(main_key, main_raw), (name_key, name_raw)];
    if let Some(raw) = head_li.next().flatten() {
      row_li.push((alloc_key, raw));
    }
    let Some(role_name_raw) = head_li.next().flatten() else {
      // The org exists but the role does not. A scoped snapshot without a
      // role keeps that difference from an unknown org visible to the caller.
      let mut snapshot = OrgSnapshot::decode_row_li(&row_li)?;
      snapshot.commit_ts = snapshot.commit_ts.max(Tso::new(read_ts));
      return Ok(Some(snapshot));
    };
    let role_id = RoleId::new(decode_u64_be(&role_name_raw)?);
    let role_key = org_role_key(org_id, engine, role_id);
    let binding_key = platform_binding_key(org_id, engine, role_id);
    let mut role_li = self
      .get_many(&[role_key.clone(), binding_key.clone()], read_ts, budget)
      .await?
      .into_iter();
    let Some(role_raw) = role_li.next().flatten() else {
      return Err(Error::CorruptKey);
    };
    let binding_raw = role_li.next().flatten();
    row_li.push((role_name_key, role_name_raw));
    row_li.push((role_key, role_raw.clone()));
    if let Some(raw) = binding_raw {
      row_li.push((binding_key, raw));
    }
    let role = OrgRole::decode(&role_raw)?;
    if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
      return Err(Error::CorruptKey);
    }
    // The role-scoped ACL scan and the optional user record / reverse grant
    // scan are independent once the role is known, so they run concurrently.
    let acl_begin = acl_key(org_id, engine, role_id, "");
    let acl_fut = async {
      let mut acl_row_li = Vec::new();
      self
        .scan_prefix_paged(acl_begin, IDENTITY_SCAN_LIMIT, read_ts, budget, |page| {
          acl_row_li.extend(page);
        })
        .await?;
      Ok::<_, Error>(acl_row_li)
    };
    let user_fut = async {
      let Some(user_id) = role.user_id else {
        return Ok::<_, Error>((None, Vec::new()));
      };
      let key = user_key(org_id, user_id);
      let (user_raw, rev_pair) = hio::try_join(
        self.get_one(&key, read_ts, budget),
        self.scan_all(grant_user_prefix(org_id, user_id), read_ts, budget),
      )
      .await?;
      let user = match user_raw {
        Some(raw) => {
          let user = UserRecord::decode(&raw)?;
          if user.org_id != org_id || user.user_id != user_id {
            return Err(Error::CorruptKey);
          }
          Some(user)
        }
        None => None,
      };
      let mut grant_li = Vec::with_capacity(rev_pair.len());
      for (rev_key, rev_raw) in rev_pair {
        let Some((key_org, key_user, db_id)) = parse_grant_rev_key(&rev_key) else {
          return Err(Error::CorruptKey);
        };
        if key_org != org_id || key_user != user_id || !rev_raw.is_empty() {
          return Err(Error::CorruptKey);
        }
        grant_li.push(DbGrant {
          org_id,
          db_id,
          user_id,
        });
      }
      Ok((user, grant_li))
    };
    let (acl_row_li, (user, grant_li)) = hio::try_join(acl_fut, user_fut).await?;
    row_li.extend(acl_row_li);
    let mut snapshot = OrgSnapshot::decode_row_li(&row_li)?;
    if snapshot.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
    if let Some(user) = user {
      snapshot.user_li.push(user);
    }
    snapshot.grant_li = grant_li;
    snapshot.commit_ts = snapshot.commit_ts.max(Tso::new(read_ts));
    Ok(Some(snapshot))
  }

  /// Loads the identity closure of one login at a fresh read timestamp.
  ///
  /// This is the scoped counterpart of [`OrgLoader::load_by_name`]: it
  /// returns the org metadata, the allocation and binding of `engine`, the
  /// named role and only that role's ACL rows.
  pub async fn load_identity(
    &self,
    org_name: &str,
    engine: EngineKind,
    role_name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<OrgSnapshot>> {
    let read_ts = self.backend.tso().await?;
    self
      .load_identity_at(org_name, engine, role_name, read_ts, budget)
      .await
  }
}

impl<B: KvClient + Clone + 'static, R: OrgMetaRecorder> OrgLoader for TiKvOrgStore<B, R> {
  async fn load_by_name(&self, name: &str, budget: TimeoutBudget) -> Result<Option<OrgSnapshot>> {
    let read_ts = self.backend.tso().await?;
    let Some(raw) = self.get_one(&org_name_key(name), read_ts, budget).await? else {
      return Ok(None);
    };
    let org_id = OrgId::new(decode_u64_be(&raw)?);
    self
      .load_at(org_id, Some(name), Some(raw), read_ts, budget)
      .await
  }

  async fn load_by_id(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<Option<OrgSnapshot>> {
    let read_ts = self.backend.tso().await?;
    self.load_at(org_id, None, None, read_ts, budget).await
  }
}

impl<B: KvClient + Clone + 'static, R: OrgMetaRecorder> IdentityLoader for TiKvOrgStore<B, R> {
  fn load_identity<'a>(
    &'a self,
    org_name: &'a str,
    engine: EngineKind,
    role_name: &'a str,
    budget: TimeoutBudget,
  ) -> IdentityFuture<'a> {
    Box::pin(async move {
      let read_ts = self.backend.tso().await?;
      self
        .load_identity_at(org_name, engine, role_name, read_ts, budget)
        .await
    })
  }
}

/// Host compute-node id that registered the `SYS_NODE_LEASE` of `node_id`.
///
/// Quota rows are keyed by the per-worker pack while the heartbeat table is
/// keyed by the raw compute-node id, so every liveness probe must translate.
fn host_node_id(node_id: NodeId) -> u64 {
  u64::from(cluster_node_id_of(node_id))
}

/// Expiry of the heartbeat that owns `node_id`, if one was registered.
///
/// Every quota slice is keyed by a packed worker id and resolves through its
/// host compute-node heartbeat; a missing row still means "never registered",
/// never "dead".
fn node_expire_of(node_expire: &HashMap<u64, u64>, node_id: NodeId) -> Option<u64> {
  node_expire.get(&host_node_id(node_id)).copied()
}
