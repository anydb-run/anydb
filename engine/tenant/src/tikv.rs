//! Durable `<prefix>_sys` tenant loader and write-skew-free quota slices.
//!
//! [`TiKvTenantStore`] reads the five tenant control-plane tables at one
//! snapshot timestamp and rebuilds a [`TenantSnapshot`]. Quota reservation runs
//! an optimistic read/prewrite/commit loop on `SYS_CONN_LEASE`: every node
//! scans its scope, sums the live slices of the other nodes and writes its own
//! slice together with a shared fence row, so two nodes under snapshot
//! isolation can never both oversell the same cap. The commit itself is
//! delegated to the single catalog transaction kernel.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  time::{Duration, Instant},
};

use anydb_base::{LeaseOwnerId, NodeId, TenantId, TimeoutBudget, Tso, tso_physical_ms};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use hio::time::sleep;
use ihash::HashMap;

use crate::{
  error::{Error, Result},
  key::{
    ConnLeaseRow, ConnLeaseScope, acl_prefix, conn_lease_fence_key, conn_lease_key,
    conn_lease_scope_prefix, conn_lease_tenant_prefix, engine_alloc_prefix, parse_conn_lease_key,
    platform_binding_prefix, tenant_key, tenant_name_key, tenant_role_prefix,
  },
  lookup::TenantLoader,
  model::{ConnLeaseSlice, TenantMetaRow, TenantSnapshot},
};

/// Metrics label of every internal tenant-control-plane request.
pub const REQUEST_SOURCE: &str = "internal_tenant";
/// Conditional-update attempts before a lease conflict is reported.
pub const MAX_CAS_ROUND: u32 = 16;
/// Rows read by one snapshot scan round trip.
const SCAN_LIMIT: u32 = 512;
/// Largest jittered retry delay after a lease conflict, in microseconds.
const CAS_BACKOFF_CAP_US: u64 = 16_000;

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

  /// Deletes one owned slice.
  fn release_slice(
    &self,
    scope: ConnLeaseScope,
    node_id: NodeId,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Deletes every expired slice of one scope and returns the count.
  fn sweep_expired_slice(
    &self,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u32>>;
}

/// Local state of one [`LocalLeaseStore`].
#[derive(Default)]
struct LocalState {
  slice: HashMap<(ConnLeaseScope, NodeId), ConnLeaseSlice>,
  fence: HashMap<ConnLeaseScope, u64>,
}

/// Single-node quota store with a deterministic logical TSO clock.
///
/// It mirrors every durable-store rule, including expiry and owner fencing,
/// but never reads the local wall clock. Tests advance [`Self::set_now_ms`].
#[derive(Default)]
pub struct LocalLeaseStore {
  now_ms: Cell<u64>,
  state: RefCell<LocalState>,
}

impl LocalLeaseStore {
  /// Creates a store whose logical clock starts at zero.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Sets the logical PD TSO physical-millisecond clock.
  #[inline]
  pub fn set_now_ms(&self, now_ms: u64) {
    self.now_ms.set(now_ms);
  }
}

impl ConnLeaseStore for LocalLeaseStore {
  async fn now_ms(&self) -> Result<u64> {
    Ok(self.now_ms.get())
  }

  async fn reserve_slice(
    &self,
    req: LeaseReq,
    _budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>> {
    if req.ttl_ms == 0 {
      return Err(Error::InvalidLeaseTtl);
    }
    let now_ms = self.now_ms.get();
    let mut state = self.state.borrow_mut();
    purge_expired(&mut state, req.scope, now_ms);
    let mut other_live_sum = 0_u32;
    let mut base = 0_u32;
    for ((scope, node_id), slice) in &state.slice {
      if *scope != req.scope || !slice.is_live(now_ms) {
        continue;
      }
      if *node_id == req.node_id {
        if slice.owner_id == req.owner_id {
          base = slice.granted;
        }
        continue;
      }
      other_live_sum = other_live_sum.saturating_add(slice.granted);
    }
    let available = req.global_cap.saturating_sub(other_live_sum);
    let want = base.saturating_add(req.max_granted.max(req.min_granted));
    let granted = want.min(available);
    if granted < req.min_granted {
      return Ok(None);
    }
    let slice = ConnLeaseSlice {
      scope: req.scope,
      node_id: req.node_id,
      owner_id: req.owner_id,
      granted,
      expires_at_ms: now_ms.saturating_add(req.ttl_ms),
    };
    state.slice.insert((req.scope, req.node_id), slice);
    let fence = state.fence.entry(req.scope).or_insert(0);
    *fence = fence.saturating_add(1);
    Ok(Some(slice))
  }

  async fn renew_slice(
    &self,
    slice: &ConnLeaseSlice,
    ttl_ms: u64,
    _budget: TimeoutBudget,
  ) -> Result<ConnLeaseSlice> {
    if ttl_ms == 0 {
      return Err(Error::InvalidLeaseTtl);
    }
    let mut state = self.state.borrow_mut();
    let key = (slice.scope, slice.node_id);
    let Some(current) = state.slice.get(&key).copied() else {
      return Err(Error::LeaseLost);
    };
    if current.owner_id != slice.owner_id {
      return Err(Error::LeaseLost);
    }
    let renewed = ConnLeaseSlice {
      expires_at_ms: self.now_ms.get().saturating_add(ttl_ms),
      ..current
    };
    state.slice.insert(key, renewed);
    Ok(renewed)
  }

  async fn release_slice(
    &self,
    scope: ConnLeaseScope,
    node_id: NodeId,
    owner_id: LeaseOwnerId,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    let mut state = self.state.borrow_mut();
    let key = (scope, node_id);
    match state.slice.get(&key).copied() {
      None => Ok(()),
      Some(current) if current.owner_id == owner_id => {
        state.slice.remove(&key);
        Ok(())
      }
      Some(_) => Err(Error::LeaseLost),
    }
  }

  async fn sweep_expired_slice(
    &self,
    scope: ConnLeaseScope,
    _budget: TimeoutBudget,
  ) -> Result<u32> {
    let now_ms = self.now_ms.get();
    let mut state = self.state.borrow_mut();
    let expired_li: Vec<(ConnLeaseScope, NodeId)> = state
      .slice
      .iter()
      .filter(|((row_scope, _), slice)| *row_scope == scope && !slice.is_live(now_ms))
      .map(|(key, _)| *key)
      .collect();
    let count = u32::try_from(expired_li.len()).unwrap_or(u32::MAX);
    for key in expired_li {
      state.slice.remove(&key);
    }
    Ok(count)
  }
}

/// Removes expired slices of one scope from local state.
fn purge_expired(state: &mut LocalState, scope: ConnLeaseScope, now_ms: u64) {
  let expired_li: Vec<(ConnLeaseScope, NodeId)> = state
    .slice
    .iter()
    .filter(|((row_scope, _), slice)| *row_scope == scope && !slice.is_live(now_ms))
    .map(|(key, _)| *key)
    .collect();
  for key in expired_li {
    state.slice.remove(&key);
  }
}

/// TiKV-backed tenant loader and quota store.
pub struct TiKvTenantStore<B: KvClient + Clone + 'static> {
  backend: B,
}

impl<B: KvClient + Clone + 'static> TiKvTenantStore<B> {
  /// Binds the store to one cloneable transaction client.
  #[inline]
  pub fn new(backend: B) -> Self {
    Self { backend }
  }

  /// Reads one key at `ts`, returning its value when it exists.
  async fn get_one(&self, key: &[u8], ts: u64, budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    let value_li = self
      .backend
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await?;
    Ok(value_li.into_iter().next().flatten())
  }

  /// Scans one half-open range at `ts` until the range is exhausted.
  async fn scan_all(
    &self,
    begin: Vec<u8>,
    end: Vec<u8>,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut out = Vec::new();
    let mut cursor = begin;
    loop {
      check_budget(&budget)?;
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor,
          end: end.clone(),
          limit: SCAN_LIMIT,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      let full = pair_li.len() == SCAN_LIMIT as usize;
      let Some(last) = pair_li.last() else {
        break;
      };
      cursor = next_key(&last.0);
      out.extend(pair_li);
      if !full {
        break;
      }
    }
    Ok(out)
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

  /// Sleeps for one bounded, fully jittered retry delay.
  async fn backoff(&self, attempt: u32, budget: &TimeoutBudget) -> Result<()> {
    check_budget(budget)?;
    let shift = attempt.min(4);
    let ceiling = 1_000_u64
      .checked_shl(shift)
      .unwrap_or(CAS_BACKOFF_CAP_US)
      .min(CAS_BACKOFF_CAP_US);
    let mut dur = Duration::from_micros(fastrand::u64(1..=ceiling));
    if let Some(rem) = budget.remaining_dur(Instant::now()) {
      dur = dur.min(rem);
    }
    if !dur.is_zero() {
      sleep(dur).await;
    }
    check_budget(budget)
  }

  /// Loads one tenant at an explicit snapshot timestamp.
  async fn load_at(
    &self,
    tenant_id: TenantId,
    expect_name: Option<&str>,
    read_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>> {
    let main_key = tenant_key(tenant_id);
    let Some(main_raw) = self.get_one(&main_key, read_ts, budget).await? else {
      return Ok(None);
    };
    let meta_row = TenantMetaRow::decode(&main_raw)?;
    if meta_row.meta.tenant_id != tenant_id {
      return Err(Error::CorruptKey);
    }
    if let Some(name) = expect_name
      && meta_row.meta.name.as_str() != name
    {
      return Err(Error::CorruptKey);
    }
    let name_key = tenant_name_key(meta_row.meta.name.as_str());
    let Some(name_raw) = self.get_one(&name_key, read_ts, budget).await? else {
      return Err(Error::CorruptKey);
    };
    if decode_id(&name_raw)? != tenant_id.get() {
      return Err(Error::CorruptKey);
    }
    let mut row_li = vec![(main_key, main_raw), (name_key, name_raw)];
    for (begin, end) in [
      prefix_range(engine_alloc_prefix(tenant_id)),
      prefix_range(tenant_role_prefix(tenant_id)),
      prefix_range(acl_prefix(tenant_id)),
      prefix_range(platform_binding_prefix(tenant_id)),
    ] {
      row_li.extend(self.scan_all(begin, end, read_ts, budget).await?);
    }
    let mut snapshot = TenantSnapshot::decode_row_li(&row_li)?;
    if snapshot.meta.tenant_id != tenant_id {
      return Err(Error::CorruptKey);
    }
    snapshot.commit_ts = snapshot.commit_ts.max(Tso::new(read_ts));
    Ok(Some(snapshot))
  }
}

impl<B: KvClient + Clone + 'static> TenantLoader for TiKvTenantStore<B> {
  async fn load_by_name(
    &self,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>> {
    let read_ts = self.backend.tso().await?;
    let Some(raw) = self
      .get_one(&tenant_name_key(name), read_ts, budget)
      .await?
    else {
      return Ok(None);
    };
    let tenant_id = TenantId::new(decode_id(&raw)?);
    self.load_at(tenant_id, Some(name), read_ts, budget).await
  }

  async fn load_by_id(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantSnapshot>> {
    let read_ts = self.backend.tso().await?;
    self.load_at(tenant_id, None, read_ts, budget).await
  }
}

impl<B: KvClient + Clone + 'static> TiKvTenantStore<B> {
  /// Writes every row of one snapshot in a single transaction.
  pub async fn put_snapshot(
    &self,
    snapshot: &TenantSnapshot,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let row_li = snapshot.encode_row_li()?;
    let Some(primary) = row_li.first().map(|(key, _)| key.clone()) else {
      return Err(Error::CorruptKey);
    };
    let start_ts = self.backend.tso().await?;
    let mutation_li = row_li
      .iter()
      .map(|(key, value)| MutationEntry::put(key, value))
      .collect();
    let commit_ts = self.mutate(start_ts, mutation_li, &primary, budget).await?;
    Ok(Tso::new(commit_ts))
  }

  /// Deletes every row of one tenant in a single transaction.
  pub async fn delete_tenant(&self, tenant_id: TenantId, budget: TimeoutBudget) -> Result<()> {
    let read_ts = self.backend.tso().await?;
    let Some(main_raw) = self
      .get_one(&tenant_key(tenant_id), read_ts, budget)
      .await?
    else {
      return Ok(());
    };
    let meta_row = TenantMetaRow::decode(&main_raw)?;
    let mut key_li = vec![
      tenant_key(tenant_id),
      tenant_name_key(meta_row.meta.name.as_str()),
    ];
    for (begin, end) in [
      prefix_range(engine_alloc_prefix(tenant_id)),
      prefix_range(tenant_role_prefix(tenant_id)),
      prefix_range(acl_prefix(tenant_id)),
      prefix_range(platform_binding_prefix(tenant_id)),
      prefix_range(conn_lease_tenant_prefix(tenant_id)),
    ] {
      let pair_li = self.scan_all(begin, end, read_ts, budget).await?;
      key_li.extend(pair_li.into_iter().map(|(key, _)| key));
    }
    let primary = key_li[0].clone();
    let mutation_li = key_li
      .iter()
      .map(|key| MutationEntry::delete(key))
      .collect();
    self.mutate(read_ts, mutation_li, &primary, budget).await?;
    Ok(())
  }
}

impl<B: KvClient + Clone + 'static> ConnLeaseStore for TiKvTenantStore<B> {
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
    let (begin, end) = prefix_range(conn_lease_scope_prefix(scope));
    let fence_key = conn_lease_fence_key(scope);
    let slice_key = conn_lease_key(scope, req.node_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(start_ts);
      let pair_li = self
        .scan_all(begin.clone(), end.clone(), start_ts, budget)
        .await?;
      let mut fence: Option<u64> = None;
      let mut other_live_sum = 0_u32;
      let mut self_slice: Option<ConnLeaseSlice> = None;
      let mut self_key_present = false;
      let mut mutation_li = Vec::new();
      for (key, value) in pair_li {
        if key == fence_key {
          fence = Some(decode_fence(&value)?);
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
          } else {
            // A crashed incarnation left this slice behind; delete it before
            // writing the fresh slice in the same transaction.
            mutation_li.push(MutationEntry::delete(&slice_key));
          }
          continue;
        }
        if !slice.is_live(now_ms) {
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
            self.backoff(attempt, &budget).await?;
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
      let fence_value = fence.unwrap_or(0).saturating_add(1).to_be_bytes();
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
          self.backoff(attempt, &budget).await?;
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
    let key = conn_lease_key(slice.scope, slice.node_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.backend.tso().await?;
      let Some(raw) = self.get_one(&key, start_ts, budget).await? else {
        return Err(Error::LeaseLost);
      };
      let current = ConnLeaseSlice::decode(&raw)?;
      if current.owner_id != slice.owner_id {
        return Err(Error::LeaseLost);
      }
      let renewed = ConnLeaseSlice {
        expires_at_ms: tso_physical_ms(start_ts).saturating_add(ttl_ms),
        ..current
      };
      let mutation = MutationEntry::put(&key, &renewed.encode()?).with_assertion(Assertion::Exist);
      match self.mutate(start_ts, vec![mutation], &key, budget).await {
        Ok(_) => return Ok(renewed),
        Err(error) if is_lease_conflict(&error) && attempt + 1 < MAX_CAS_ROUND => {
          self.backoff(attempt, &budget).await?;
        }
        Err(error) if is_lease_conflict(&error) => {}
        Err(error) => return Err(error),
      }
    }
    Err(Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn release_slice(
    &self,
    scope: ConnLeaseScope,
    node_id: NodeId,
    owner_id: LeaseOwnerId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let key = conn_lease_key(scope, node_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.backend.tso().await?;
      let Some(raw) = self.get_one(&key, start_ts, budget).await? else {
        return Ok(());
      };
      let current = ConnLeaseSlice::decode(&raw)?;
      if current.owner_id != owner_id {
        return Err(Error::LeaseLost);
      }
      let mutation = MutationEntry::delete(&key).with_assertion(Assertion::Exist);
      match self.mutate(start_ts, vec![mutation], &key, budget).await {
        Ok(_) => return Ok(()),
        Err(error) if is_lease_conflict(&error) && attempt + 1 < MAX_CAS_ROUND => {
          self.backoff(attempt, &budget).await?;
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
    let (begin, end) = prefix_range(conn_lease_scope_prefix(scope));
    let mut removed = 0_u32;
    let mut attempt = 0_u32;
    loop {
      check_budget(&budget)?;
      let start_ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(start_ts);
      let pair_li = self
        .scan_all(begin.clone(), end.clone(), start_ts, budget)
        .await?;
      let mut mutation_li = Vec::new();
      for (key, value) in pair_li {
        let Some((_, ConnLeaseRow::Slice(_))) = parse_conn_lease_key(&key) else {
          continue;
        };
        let slice = ConnLeaseSlice::decode(&value)?;
        if !slice.is_live(now_ms) {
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
          self.backoff(attempt, &budget).await?;
        }
        Err(error) if is_lease_conflict(&error) => {
          attempt = attempt.saturating_add(1);
          if attempt >= MAX_CAS_ROUND {
            return Err(Error::Conflict {
              attempt: MAX_CAS_ROUND,
            });
          }
          self.backoff(attempt, &budget).await?;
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

/// Fails fast when the caller statement budget already expired.
fn check_budget(budget: &TimeoutBudget) -> Result<()> {
  if let Some(kind) = budget.expired_kind(Instant::now()) {
    return Err(Error::Timeout(kind));
  }
  Ok(())
}

/// Decodes the eight-byte fence generation.
fn decode_fence(raw: &[u8]) -> Result<u64> {
  decode_id(raw)
}

/// Decodes an eight-byte big-endian identifier.
fn decode_id(raw: &[u8]) -> Result<u64> {
  let raw: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(raw))
}

/// Builds the exclusive upper bound of one prefix range.
fn prefix_range(prefix: Vec<u8>) -> (Vec<u8>, Vec<u8>) {
  let end = prefix_end(prefix.as_slice());
  (prefix, end)
}

/// Lexicographic successor of one prefix, or the keyspace bound when every byte
/// is already `0xFF`.
fn prefix_end(prefix: &[u8]) -> Vec<u8> {
  let mut out = prefix.to_vec();
  while let Some(last) = out.last_mut() {
    if *last < 0xFF {
      *last += 1;
      return out;
    }
    out.pop();
  }
  Vec::new()
}

/// Immediate successor used to advance a truncated range scan.
fn next_key(last: &[u8]) -> Vec<u8> {
  let mut next = Vec::with_capacity(last.len() + 1);
  next.extend_from_slice(last);
  next.push(0);
  next
}
