//! Connection lease trait implementation backed by TiKV fences.

use anydb_base::{cas_backoff_wait, tso_physical_ms};
use anydb_catalog::is_cas_conflict;
use anydb_kv_proto::kvrpcpb::Assertion;

use super::*;
use crate::key::{
  ConnLeaseRow, conn_lease_fence_key, conn_lease_key, conn_lease_scope_prefix,
  parse_conn_lease_key,
};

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
    let heartbeat_bound = req.ttl_ms == u64::MAX;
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
      let mut owner_li: Vec<NodeId> = peer_li.iter().map(|(_, node_id, _)| *node_id).collect();
      if heartbeat_bound {
        owner_li.push(req.node_id);
      }
      let node_expire = self.node_expire_slot(&owner_li, start_ts, budget).await?;
      if heartbeat_bound
        && node_expire_of(&node_expire, req.node_id).is_some_and(|expire| expire <= now_ms)
      {
        return Err(Error::LeaseLost);
      }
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
        expires_at_ms: if heartbeat_bound {
          u64::MAX
        } else {
          now_ms.saturating_add(req.ttl_ms)
        },
      };
      let slice_assertion = if self_key_present {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      mutation_li
        .push(MutationEntry::put(&slice_key, &slice.encode()?).with_assertion(slice_assertion));
      let fence_value = FenceRow {
        generation: fence.map_or(0, |row| row.generation).saturating_add(1),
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
