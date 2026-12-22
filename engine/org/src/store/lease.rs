//! Connection lease trait implementation backed by storage fences.

use anydb_catalog::CatalogMutation;
use anydb_kv_spi::{KvStore, KvTxn, WriteCond};

use super::{
  node_lease::node_expire_of,
  *,
};
use crate::{
  key::{
    ConnLeaseRow, conn_lease_fence_key, conn_lease_key, conn_lease_scope_prefix, engine_alloc_key,
    parse_conn_lease_key,
  },
  model::EngineAllocation,
};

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

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Resolves the current cluster cap of one quota scope at the snapshot of `txn`.
  ///
  /// The org row owns the org layer, the engine allocation row owns the engine
  /// layer and the role row owns the role layer. A database cap is a login
  /// policy that is never persisted in the control plane, and a raw node test
  /// may omit the org rows altogether, so both report [`ScopeCap::Unknown`] and
  /// renewal falls back to the fence-recorded cap.
  async fn scope_cap_txn(
    &self,
    txn: &B::Txn,
    scope: ConnLeaseScope,
    budget: TimeoutBudget,
  ) -> Result<ScopeCap> {
    if matches!(scope, ConnLeaseScope::Database { .. }) {
      return Ok(ScopeCap::Unknown);
    }
    let org_id = scope.org_id();
    let Some(org_raw) = self.get_one_txn(txn, &org_key(org_id), budget).await? else {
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
          .get_one_txn(txn, &engine_alloc_key(org_id, engine), budget)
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
          .get_one_txn(txn, &org_role_key(org_id, engine, role_id), budget)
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
}

impl<B: KvStore, R: OrgMetaRecorder> ConnLeaseStore for OrgStore<B, R> {
  async fn now_ms(&self) -> Result<u64> {
    let txn = self.backend.begin(None).await?;
    let ms = txn.start_ts().physical_ms;
    let _ = txn.rollback().await;
    Ok(ms)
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
    let heartbeat_bound = req.ttl_ms == u64::MAX;
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let now_ms = txn.start_ts().physical_ms;
      let prepare = async {
        let pair_li = self.scan_all_txn(&txn, begin.clone(), budget).await?;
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
            // overwrites it with `WriteCond::IfPresent`, so no contradictory
            // delete and put share the same transaction.
            continue;
          }
          peer_li.push((key, node_id, slice));
        }
        let mut owner_li: Vec<NodeId> = peer_li.iter().map(|(_, node_id, _)| *node_id).collect();
        if heartbeat_bound {
          owner_li.push(req.node_id);
        }
        let node_expire = self.node_expire_slot_txn(&txn, &owner_li, budget).await?;
        if heartbeat_bound
          && node_expire_of(&node_expire, req.node_id).is_some_and(|expire| expire <= now_ms)
        {
          return Err(Error::LeaseLost);
        }
        for (key, node_id, slice) in peer_li {
          let dead_node =
            node_expire_of(&node_expire, node_id).is_some_and(|expire| expire <= now_ms);
          if !slice.is_live(now_ms) || dead_node {
            mutation_li.push(CatalogMutation::delete(&key));
            continue;
          }
          other_live_sum = other_live_sum.saturating_add(slice.granted);
        }
        let available = req.global_cap.saturating_sub(other_live_sum);
        let base = self_slice.map_or(0, |slice| slice.granted);
        let want = base.saturating_add(req.max_granted).max(req.min_granted);
        let granted = want.min(available);
        if granted < req.min_granted {
          return Ok((None, mutation_li));
        }
        let slice = ConnLeaseSlice {
          scope,
          node_id: req.node_id,
          owner_id: req.owner_id,
          granted,
          expires_at_ms: if heartbeat_bound {
            u64::MAX
          } else {
            now_ms.saturating_add(req.ttl_ms)
          },
        };
        let slice_cond = if self_key_present {
          WriteCond::IfPresent
        } else {
          WriteCond::IfAbsent
        };
        mutation_li
          .push(CatalogMutation::put(&slice_key, &slice.encode()?).with_cond(slice_cond));
        let fence_value = FenceRow {
          generation: fence.map_or(0, |row| row.generation).saturating_add(1),
          cap: Some(req.global_cap),
        }
        .encode();
        let fence_cond = if fence.is_some() {
          WriteCond::IfPresent
        } else {
          WriteCond::IfAbsent
        };
        mutation_li
          .push(CatalogMutation::put(&fence_key, &fence_value).with_cond(fence_cond));
        Ok((Some(slice), mutation_li))
      }
      .await;
      let (slice, mutation_li) = match prepare {
        Ok(res) => res,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      if mutation_li.is_empty() {
        let _ = txn.rollback().await;
        return Ok(None);
      }
      match self.mutate_txn(txn, mutation_li, budget).await {
        Ok(_) => return Ok(slice),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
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
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let now_ms = txn.start_ts().physical_ms;
      let prepare = async {
        let pair_li = self.scan_all_txn(&txn, begin.clone(), budget).await?;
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
        let node_expire = self.node_expire_slot_txn(&txn, &owner_li, budget).await?;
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
        let (cap, fence_cap) = match self.scope_cap_txn(&txn, scope, budget).await? {
          ScopeCap::Capped(cap) => (Some(cap), Some(cap)),
          ScopeCap::Unlimited => (None, None),
          ScopeCap::Unknown => {
            let cap = fence.and_then(|row| row.cap);
            (cap, cap)
          }
        };
        let granted = match cap {
          Some(cap) => current.granted.min(cap.saturating_sub(other_live_sum)),
          None => current.granted,
        };
        let renewed = ConnLeaseSlice {
          granted,
          expires_at_ms: if ttl_ms == u64::MAX {
            u64::MAX
          } else {
            now_ms.saturating_add(ttl_ms)
          },
          ..current
        };
        let fence_value = FenceRow {
          generation: fence.map_or(0, |row| row.generation).saturating_add(1),
          cap: fence_cap,
        }
        .encode();
        let fence_cond = if fence.is_some() {
          WriteCond::IfPresent
        } else {
          WriteCond::IfAbsent
        };
        let mutation_li = vec![
          CatalogMutation::put(&key, &renewed.encode()?).with_cond(WriteCond::IfPresent),
          CatalogMutation::put(&fence_key, &fence_value).with_cond(fence_cond),
        ];
        Ok((renewed, mutation_li))
      }
      .await;
      let (renewed, mutation_li) = match prepare {
        Ok(res) => res,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      match self.mutate_txn(txn, mutation_li, budget).await {
        Ok(_) => return Ok(renewed),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  async fn release_slice(&self, slice: &ConnLeaseSlice, budget: TimeoutBudget) -> Result<()> {
    let key = conn_lease_key(slice.scope, slice.node_id);
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let raw = match self.get_one_txn(&txn, &key, budget).await {
        Ok(Some(raw)) => raw,
        Ok(None) => {
          let _ = txn.rollback().await;
          return Err(Error::LeaseLost);
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let current = match ConnLeaseSlice::decode(&raw) {
        Ok(slice) => slice,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      // A renewal or another incarnation's re-fence replaced the row; deleting
      // it now would erase a slice this caller no longer owns.
      if current != *slice {
        let _ = txn.rollback().await;
        return Err(Error::LeaseLost);
      }
      let mutation = CatalogMutation::delete(&key).with_cond(WriteCond::IfPresent);
      match self.mutate_txn(txn, vec![mutation], budget).await {
        Ok(_) => return Ok(()),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  async fn sweep_expired_slice(&self, scope: ConnLeaseScope, budget: TimeoutBudget) -> Result<u32> {
    let begin = conn_lease_scope_prefix(scope);
    let mut removed = 0_u32;
    let mut attempt = 1;
    loop {
      check_budget(&budget)?;
      let txn = self.begin_txn(budget).await?;
      let now_ms = txn.start_ts().physical_ms;
      let prepare = async {
        let pair_li = self.scan_all_txn(&txn, begin.clone(), budget).await?;
        let mut slice_li: Vec<(Vec<u8>, ConnLeaseSlice)> = Vec::new();
        for (key, value) in pair_li {
          let Some((_, ConnLeaseRow::Slice(_))) = parse_conn_lease_key(&key) else {
            continue;
          };
          slice_li.push((key, ConnLeaseSlice::decode(&value)?));
        }
        let owner_li: Vec<NodeId> = slice_li.iter().map(|(_, slice)| slice.node_id).collect();
        let node_expire = self.node_expire_slot_txn(&txn, &owner_li, budget).await?;
        let mut mutation_li = Vec::new();
        for (key, slice) in slice_li {
          let dead_node =
            node_expire_of(&node_expire, slice.node_id).is_some_and(|expire| expire <= now_ms);
          if !slice.is_live(now_ms) || dead_node {
            mutation_li.push(CatalogMutation::delete(&key).with_cond(WriteCond::IfPresent));
          }
        }
        Ok(mutation_li)
      }
      .await;
      let mutation_li = match prepare {
        Ok(list) => list,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      if mutation_li.is_empty() {
        let _ = txn.rollback().await;
        return Ok(removed);
      }
      let count = u32::try_from(mutation_li.len()).unwrap_or(u32::MAX);
      match self.mutate_txn(txn, mutation_li, budget).await {
        Ok(_) => {
          removed = removed.saturating_add(count);
          attempt = 1;
        }
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }
}
