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
mod node_lease;
pub(crate) mod provision;
pub(crate) mod reserve;
mod resource_group;
mod write;

use std::time::Instant;

use anydb_base::{
  EngineKind, LeaseOwnerId, NodeId, OrgId, PrefixRange, RoleId, TimeoutBudget, Tso,
  cas_backoff_wait, next_key, tso_physical_ms,
};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
pub use directory::{DB_RESOURCE_PAGE_MAX, DbRename};
use ihash::HashMap;
pub use resource_group::ResourceGroupClient;

use crate::{
  auth::{IdentityFuture, IdentityLoader},
  cluster_node_id_of,
  error::{Error, Result, check_budget},
  key::{
    ConnLeaseRow, ConnLeaseScope, acl_key, acl_prefix, conn_lease_fence_key, conn_lease_key,
    conn_lease_scope_prefix, decode_u64_be, engine_alloc_key, engine_alloc_prefix, grant_key,
    grant_org_prefix, grant_rev_org_prefix, grant_user_prefix, org_key, org_name_key, org_role_key,
    org_role_name_key, org_role_prefix, parse_conn_lease_key, parse_grant_rev_key,
    platform_binding_key, platform_binding_prefix, user_key, user_name_key, user_name_org_prefix,
    user_org_prefix,
  },
  lookup::OrgLoader,
  model::{ConnLeaseSlice, EngineAllocation, OrgMetaRow, OrgRole, OrgSnapshot, UserRecord},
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
    let generation = u64::from_be_bytes(
      raw[..8]
        .try_into()
        .map_err(|_| Error::CorruptValue)?,
    );
    let cap_raw = u64::from_be_bytes(
      raw[8..]
        .try_into()
        .map_err(|_| Error::CorruptValue)?,
    );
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
  /// Minimum grant that still satisfies the caller.
  pub min_granted: u32,
  /// Largest additional grant requested by one round.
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

/// TiKV-backed org loader and quota store.
#[derive(Clone)]
pub struct TiKvOrgStore<B: KvClient + Clone + 'static> {
  backend: B,
}

/// One decoded peer slice row: its durable key, node and slice payload.
type PeerSlice = (Vec<u8>, NodeId, ConnLeaseSlice);

impl<B: KvClient + Clone + 'static> TiKvOrgStore<B> {
  /// Binds the store to one cloneable transaction client.
  #[inline]
  pub fn new(backend: B) -> Self {
    Self { backend }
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

  /// Scans one prefix at `ts`.
  async fn scan_prefix(
    &self,
    begin: Vec<u8>,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_all(begin, ts, budget).await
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
    // The four child directories are independent prefixes, so one cold load
    // scans them concurrently instead of paying four sequential round trips.
    let (alloc_pair, role_pair) = hio::try_join(
      self.scan_prefix(engine_alloc_prefix(org_id), read_ts, budget),
      self.scan_prefix(org_role_prefix(org_id), read_ts, budget),
    )
    .await?;
    let (acl_pair, binding_pair) = hio::try_join(
      self.scan_prefix(acl_prefix(org_id), read_ts, budget),
      self.scan_prefix(platform_binding_prefix(org_id), read_ts, budget),
    )
    .await?;
    let (user_pair, user_name_pair) = hio::try_join(
      self.scan_prefix(user_org_prefix(org_id), read_ts, budget),
      self.scan_prefix(user_name_org_prefix(org_id), read_ts, budget),
    )
    .await?;
    let (grant_pair, grant_rev_pair) = hio::try_join(
      self.scan_prefix(grant_org_prefix(org_id), read_ts, budget),
      self.scan_prefix(grant_rev_org_prefix(org_id), read_ts, budget),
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
    let Some(main_raw) = self.get_one(&main_key, read_ts, budget).await? else {
      return Ok(None);
    };
    let meta_row = OrgMetaRow::decode(&main_raw)?;
    if meta_row.meta.org_id != org_id || meta_row.meta.name.as_str() != org_name {
      return Err(Error::CorruptKey);
    }
    let mut row_li = vec![(main_key, main_raw), (name_key, name_raw)];
    let alloc_key = engine_alloc_key(org_id, engine);
    if let Some(raw) = self.get_one(&alloc_key, read_ts, budget).await? {
      row_li.push((alloc_key, raw));
    }
    let role_name_key = org_role_name_key(org_id, engine, role_name);
    let Some(role_name_raw) = self.get_one(&role_name_key, read_ts, budget).await? else {
      // The org exists but the role does not. A scoped snapshot without a
      // role keeps that difference from an unknown org visible to the caller.
      let mut snapshot = OrgSnapshot::decode_row_li(&row_li)?;
      snapshot.commit_ts = snapshot.commit_ts.max(Tso::new(read_ts));
      return Ok(Some(snapshot));
    };
    let role_id = RoleId::new(decode_u64_be(&role_name_raw)?);
    let role_key = org_role_key(org_id, engine, role_id);
    let Some(role_raw) = self.get_one(&role_key, read_ts, budget).await? else {
      return Err(Error::CorruptKey);
    };
    row_li.push((role_name_key, role_name_raw));
    row_li.push((role_key, role_raw.clone()));
    let role = OrgRole::decode(&role_raw)?;
    if role.org_id != org_id || role.engine != engine || role.role_id != role_id {
      return Err(Error::CorruptKey);
    }
    if let Some(user_id) = role.user_id {
      let key = user_key(org_id, user_id);
      if let Some(raw) = self.get_one(&key, read_ts, budget).await? {
        let user = UserRecord::decode(&raw)?;
        if user.org_id != org_id || user.user_id != user_id {
          return Err(Error::CorruptKey);
        }
        let name_key = user_name_key(org_id, user.name.as_str());
        let name_raw = self
          .get_one(&name_key, read_ts, budget)
          .await?
          .ok_or(Error::CorruptKey)?;
        if decode_u64_be(&name_raw)? != user_id.get() {
          return Err(Error::CorruptKey);
        }
        row_li.push((key, raw));
        row_li.push((name_key, name_raw));
      }
      let rev_pair = self
        .scan_prefix(grant_user_prefix(org_id, user_id), read_ts, budget)
        .await?;
      for (rev_key, rev_raw) in rev_pair {
        let Some((key_org, key_user, db_id)) = parse_grant_rev_key(&rev_key) else {
          return Err(Error::CorruptKey);
        };
        if key_org != org_id || key_user != user_id || !rev_raw.is_empty() {
          return Err(Error::CorruptKey);
        }
        let fwd_key = grant_key(org_id, db_id, user_id);
        let fwd_raw = self
          .get_one(&fwd_key, read_ts, budget)
          .await?
          .ok_or(Error::CorruptKey)?;
        if !fwd_raw.is_empty() {
          return Err(Error::CorruptValue);
        }
        row_li.push((fwd_key, fwd_raw));
        row_li.push((rev_key, rev_raw));
      }
    }
    let binding_key = platform_binding_key(org_id, engine, role_id);
    if let Some(raw) = self.get_one(&binding_key, read_ts, budget).await? {
      row_li.push((binding_key, raw));
    }
    // The role-scoped prefix is exactly the authorization closure of this
    // identity; every other role's ACL rows live under another role id.
    let acl_begin = acl_key(org_id, engine, role_id, "");
    self
      .scan_prefix_paged(acl_begin, IDENTITY_SCAN_LIMIT, read_ts, budget, |page| {
        row_li.extend(page);
      })
      .await?;
    let mut snapshot = OrgSnapshot::decode_row_li(&row_li)?;
    if snapshot.meta.org_id != org_id {
      return Err(Error::CorruptKey);
    }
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

impl<B: KvClient + Clone + 'static> OrgLoader for TiKvOrgStore<B> {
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

impl<B: KvClient + Clone + 'static> IdentityLoader for TiKvOrgStore<B> {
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

impl<B: KvClient + Clone + 'static> ConnLeaseStore for TiKvOrgStore<B> {
  async fn now_ms(&self) -> Result<u64> {
    let ts = self.backend.tso().await?;
    Ok(tso_physical_ms(ts))
  }

  async fn reserve_slice(
    &self,
    req: LeaseReq,
    budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>> {
    if req.ttl_ms == 0 {
      return Err(Error::InvalidLeaseTtl);
    }
    let scope = req.scope;
    let begin = conn_lease_scope_prefix(scope);
    let fence_key = conn_lease_fence_key(scope);
    let slice_key = conn_lease_key(scope, req.node_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(start_ts);
      let pair_li = self.scan_all(begin.clone(), start_ts, budget).await?;
      let mut fence: Option<FenceRow> = None;
      let mut peer_li: Vec<PeerSlice> = Vec::new();
      let mut other_live_sum = 0_u32;
      let mut self_slice: Option<ConnLeaseSlice> = None;
      let mut self_key_present = false;
      let mut mutation_li = Vec::new();
      for (key, value) in pair_li {
        if key == fence_key {
          fence = Some(FenceRow::decode(&value)?);
          continue;
        }
        let Some((row_scope, row)) = parse_conn_lease_key(&key) else {
          continue;
        };
        if row_scope != scope {
          continue;
        }
        let ConnLeaseRow::Slice(node_id) = row else {
          continue;
        };
        let slice = ConnLeaseSlice::decode(&value)?;
        if slice.scope != scope || slice.node_id != node_id {
          return Err(Error::CorruptKey);
        }
        if node_id == req.node_id {
          self_key_present = true;
          if slice.is_live(now_ms) && slice.owner_id == req.owner_id {
            self_slice = Some(slice);
          }
          // A crashed incarnation left this slice behind; the fresh row below
          // overwrites it with `Assertion::Exist`, so no contradictory delete
          // and put share the same transaction.
          continue;
        }
        peer_li.push((key, node_id, slice));
      }
      let owner_li: Vec<NodeId> = peer_li.iter().map(|(_, node_id, _)| *node_id).collect();
      let node_expire = self.node_expire_slot(&owner_li, start_ts, budget).await?;
      for (key, node_id, slice) in peer_li {
        let dead_node =
          node_expire_of(&node_expire, node_id).is_some_and(|expire| expire <= now_ms);
        if !slice.is_live(now_ms) || dead_node {
          mutation_li.push(MutationEntry::delete(&key));
          continue;
        }
        other_live_sum = other_live_sum.saturating_add(slice.granted);
      }
      let available = req.global_cap.saturating_sub(other_live_sum);
      let base = self_slice.map_or(0, |slice| slice.granted);
      let want = base.saturating_add(req.max_granted.max(req.min_granted));
      let granted = want.min(available);
      if granted < req.min_granted {
        if mutation_li.is_empty() {
          return Ok(None);
        }
        // Commit the expired-slice cleanup even when this node cannot grow.
        let primary = mutation_li[0].key.clone();
        match self.mutate(start_ts, mutation_li, &primary, budget).await {
          Ok(_) => return Ok(None),
          Err(error) if is_lease_conflict(&error) && attempt + 1 < MAX_CAS_ROUND => {
            cas_backoff_wait(attempt, budget).await?;
            continue;
          }
          Err(error) if is_lease_conflict(&error) => {}
          Err(error) => return Err(error),
        }
        continue;
      }
      let slice = ConnLeaseSlice {
        scope,
        node_id: req.node_id,
        owner_id: req.owner_id,
        granted,
        expires_at_ms: now_ms.saturating_add(req.ttl_ms),
      };
      let slice_assertion = if self_key_present {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      mutation_li
        .push(MutationEntry::put(&slice_key, &slice.encode()?).with_assertion(slice_assertion));
      let fence_value = FenceRow {
        generation: fence
          .map_or(0, |row| row.generation)
          .saturating_add(1),
        cap: Some(req.global_cap),
      }
      .encode();
      let fence_assertion = if fence.is_some() {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      mutation_li
        .push(MutationEntry::put(&fence_key, &fence_value).with_assertion(fence_assertion));
      match self.mutate(start_ts, mutation_li, &slice_key, budget).await {
        Ok(_) => return Ok(Some(slice)),
        Err(error) if is_lease_conflict(&error) && attempt + 1 < MAX_CAS_ROUND => {
          cas_backoff_wait(attempt, budget).await?;
        }
        Err(error) if is_lease_conflict(&error) => {}
        Err(error) => return Err(error),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn renew_slice(
    &self,
    slice: &ConnLeaseSlice,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<ConnLeaseSlice> {
    if ttl_ms == 0 {
      return Err(Error::InvalidLeaseTtl);
    }
    let scope = slice.scope;
    let begin = conn_lease_scope_prefix(scope);
    let fence_key = conn_lease_fence_key(scope);
    let key = conn_lease_key(scope, slice.node_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(start_ts);
      let pair_li = self.scan_all(begin.clone(), start_ts, budget).await?;
      let mut fence: Option<FenceRow> = None;
      let mut current: Option<ConnLeaseSlice> = None;
      let mut peer_li: Vec<(NodeId, ConnLeaseSlice)> = Vec::new();
      for (row_key, value) in pair_li {
        if row_key == fence_key {
          fence = Some(FenceRow::decode(&value)?);
          continue;
        }
        let Some((row_scope, row)) = parse_conn_lease_key(&row_key) else {
          continue;
        };
        if row_scope != scope {
          continue;
        }
        let ConnLeaseRow::Slice(node_id) = row else {
          continue;
        };
        let stored = ConnLeaseSlice::decode(&value)?;
        if stored.scope != scope || stored.node_id != node_id {
          return Err(Error::CorruptKey);
        }
        if node_id == slice.node_id {
          // An expired or re-fenced slice must re-run the cross-node fence
          // instead of being extended in place: another node may already have
          // resold its quota.
          if stored.owner_id != slice.owner_id || !stored.is_live(now_ms) {
            return Err(Error::LeaseLost);
          }
          current = Some(stored);
          continue;
        }
        peer_li.push((node_id, stored));
      }
      let Some(current) = current else {
        return Err(Error::LeaseLost);
      };
      // A slice whose owning node heartbeat expired can never be extended; the
      // node must reserve under a fresh lease identity. Peers whose host lease
      // expired are no longer live and must not pin the scope cap.
      let mut owner_li: Vec<NodeId> = peer_li.iter().map(|(node_id, _)| *node_id).collect();
      owner_li.push(slice.node_id);
      let node_expire = self.node_expire_slot(&owner_li, start_ts, budget).await?;
      if node_expire_of(&node_expire, slice.node_id).is_some_and(|expire| expire <= now_ms) {
        return Err(Error::LeaseLost);
      }
      let mut other_live_sum = 0_u32;
      for (node_id, peer) in peer_li {
        let dead_node =
          node_expire_of(&node_expire, node_id).is_some_and(|expire| expire <= now_ms);
        if !peer.is_live(now_ms) || dead_node {
          continue;
        }
        other_live_sum = other_live_sum.saturating_add(peer.granted);
      }
      let (cap, fence_cap) = match self.scope_cap_at(scope, start_ts, budget).await? {
        ScopeCap::Capped(cap) => (Some(cap), Some(cap)),
        ScopeCap::Unlimited => (None, None),
        ScopeCap::Unknown => {
          let cap = fence.and_then(|row| row.cap);
          (cap, cap)
        }
      };
      let granted = match cap {
        Some(cap) => current
          .granted
          .min(cap.saturating_sub(other_live_sum)),
        None => current.granted,
      };
      let renewed = ConnLeaseSlice {
        granted,
        expires_at_ms: now_ms.saturating_add(ttl_ms),
        ..current
      };
      let fence_value = FenceRow {
        generation: fence
          .map_or(0, |row| row.generation)
          .saturating_add(1),
        cap: fence_cap,
      }
      .encode();
      let fence_assertion = if fence.is_some() {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let mutation_li = vec![
        MutationEntry::put(&key, &renewed.encode()?).with_assertion(Assertion::Exist),
        MutationEntry::put(&fence_key, &fence_value).with_assertion(fence_assertion),
      ];
      match self.mutate(start_ts, mutation_li, &key, budget).await {
        Ok(_) => return Ok(renewed),
        Err(error) if is_lease_conflict(&error) && attempt + 1 < MAX_CAS_ROUND => {
          cas_backoff_wait(attempt, budget).await?;
        }
        Err(error) if is_lease_conflict(&error) => {}
        Err(error) => return Err(error),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn release_slice(&self, slice: &ConnLeaseSlice, budget: TimeoutBudget) -> Result<()> {
    let key = conn_lease_key(slice.scope, slice.node_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.backend.tso().await?;
      let Some(raw) = self.get_one(&key, start_ts, budget).await? else {
        return Err(Error::LeaseLost);
      };
      let current = ConnLeaseSlice::decode(&raw)?;
      // A renewal or another incarnation's re-fence replaced the row; deleting
      // it now would erase a slice this caller no longer owns.
      if current != *slice {
        return Err(Error::LeaseLost);
      }
      let mutation = MutationEntry::delete(&key).with_assertion(Assertion::Exist);
      match self.mutate(start_ts, vec![mutation], &key, budget).await {
        Ok(_) => return Ok(()),
        Err(error) if is_lease_conflict(&error) && attempt + 1 < MAX_CAS_ROUND => {
          cas_backoff_wait(attempt, budget).await?;
        }
        Err(error) if is_lease_conflict(&error) => {}
        Err(error) => return Err(error),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn sweep_expired_slice(&self, scope: ConnLeaseScope, budget: TimeoutBudget) -> Result<u32> {
    let begin = conn_lease_scope_prefix(scope);
    let mut removed = 0_u32;
    let mut attempt = 0_u32;
    loop {
      check_budget(&budget)?;
      let start_ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(start_ts);
      let pair_li = self.scan_all(begin.clone(), start_ts, budget).await?;
      let mut slice_li: Vec<(Vec<u8>, ConnLeaseSlice)> = Vec::new();
      for (key, value) in pair_li {
        let Some((_, ConnLeaseRow::Slice(_))) = parse_conn_lease_key(&key) else {
          continue;
        };
        slice_li.push((key, ConnLeaseSlice::decode(&value)?));
      }
      let owner_li: Vec<NodeId> = slice_li.iter().map(|(_, slice)| slice.node_id).collect();
      let node_expire = self.node_expire_slot(&owner_li, start_ts, budget).await?;
      let mut mutation_li = Vec::new();
      for (key, slice) in slice_li {
        let dead_node =
          node_expire_of(&node_expire, slice.node_id).is_some_and(|expire| expire <= now_ms);
        if !slice.is_live(now_ms) || dead_node {
          mutation_li.push(MutationEntry::delete(&key).with_assertion(Assertion::Exist));
        }
      }
      let Some(primary) = mutation_li.first().map(|mutation| mutation.key.clone()) else {
        return Ok(removed);
      };
      let count = u32::try_from(mutation_li.len()).unwrap_or(u32::MAX);
      match self.mutate(start_ts, mutation_li, &primary, budget).await {
        Ok(_) => {
          removed = removed.saturating_add(count);
          attempt = 0;
        }
        Err(error) if is_lease_conflict(&error) && attempt + 1 < MAX_CAS_ROUND => {
          attempt = attempt.saturating_add(1);
          cas_backoff_wait(attempt, budget).await?;
        }
        Err(error) if is_lease_conflict(&error) => {
          attempt = attempt.saturating_add(1);
          if attempt >= MAX_CAS_ROUND {
            return Err(Error::Conflict {
              attempt: MAX_CAS_ROUND,
            });
          }
          cas_backoff_wait(attempt, budget).await?;
        }
        Err(error) => return Err(error),
      }
    }
  }
}

/// Whether one failure means another writer won the lease CAS.
fn is_lease_conflict(error: &Error) -> bool {
  match error {
    Error::Kv(inner) => is_cas_conflict(inner),
    _ => false,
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
/// A worker pack resolves through its host compute node. An explicit raw
/// `NodeId` passed to `with_store` has no pack to decode, so its own key is the
/// last fallback; a missing row still means "never registered", never "dead".
fn node_expire_of(node_expire: &HashMap<u64, u64>, node_id: NodeId) -> Option<u64> {
  node_expire
    .get(&host_node_id(node_id))
    .or_else(|| node_expire.get(&node_id.get()))
    .copied()
}
