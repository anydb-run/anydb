//! PD 9 split GC control plane, barrier TTL/global fences, and `ScanLock` helpers.

use std::ops::Bound;

use anydb_base::KeyspaceId;
use anydb_kv::{
  GcBarrier, GcCoordinator, GcLockProgress, GcLockProof, GcLockStore, GcPd, GcState, KvError,
  KvResult, LockedKey, ScanLockPage, ScanLockReq, ScanLockResp, TxnSafePointAdvance,
  locked_key_byte,
};
use anydb_kv_proto::kvrpcpb;

use super::{
  ClusterState, MOCK_LOG_CAP, MockCluster, MockLock, MockRegion, MockTiKvClient, insert_holder,
};

/// Stored GC barrier with an expiration deadline in cluster physical milliseconds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MockBarrier {
  pub barrier_ts: u64,
  pub ttl_second: i64,
  pub expire_at_ms: u64,
}

/// One `ScanLock` RPC observed by [`MockCluster`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockScanLockCall {
  /// Target region identifier that served or rejected the RPC.
  pub region_id: u64,
  /// Leader store identifier at the moment of dispatch.
  pub store_id: u64,
  /// Inclusive physical scan start key.
  pub start: Vec<u8>,
  /// Exclusive physical scan end key.
  pub end: Vec<u8>,
  /// Requested `max_version` upper bound.
  pub max_version: u64,
}

/// Fault or topology mutation injected into the next matching `ScanLock` RPC.
#[derive(Debug)]
pub enum MockScanLockFaultKind {
  /// Fails the matching `ScanLock` call immediately.
  Error(KvError),
  /// Splits the target region at physical `split_key` mid-scan, optionally failing after.
  Split {
    /// Physical split boundary inside the target region.
    split_key: Vec<u8>,
    /// Optional error returned after committing the split.
    fail_after: Option<KvError>,
  },
  /// Moves region leadership to `new_store_id` mid-scan, optionally failing after.
  SwitchLeader {
    /// Replacement leader store identifier.
    new_store_id: u64,
    /// Optional error returned after moving leadership.
    fail_after: Option<KvError>,
  },
}

/// Targeted fault entry for `MockTiKvClient::scan_lock`.
#[derive(Debug)]
pub struct MockScanLockFault {
  /// Optional region filter (`None` matches any region).
  pub region_id: Option<u64>,
  /// Optional physical key that must fall inside the scanned slice.
  pub key_in_range: Option<Vec<u8>>,
  /// Fault action to execute once matched.
  pub kind: MockScanLockFaultKind,
}

impl MockBarrier {
  fn new(physical_ms: u64, barrier_ts: u64, ttl_second: i64) -> KvResult<Self> {
    if ttl_second <= 0 {
      return Err(KvError::RegionError(
        "gc barrier ttl_second must be positive",
      ));
    }
    let expire_at_ms = if ttl_second == i64::MAX {
      u64::MAX
    } else {
      let ttl_ms = u64::try_from(ttl_second)
        .unwrap_or(u64::MAX)
        .saturating_mul(1_000);
      physical_ms.saturating_add(ttl_ms)
    };
    Ok(Self {
      barrier_ts,
      ttl_second,
      expire_at_ms,
    })
  }

  fn is_expired(&self, physical_ms: u64) -> bool {
    physical_ms >= self.expire_at_ms
  }

  fn remaining_ttl_second(&self, physical_ms: u64) -> i64 {
    if self.expire_at_ms == u64::MAX {
      return i64::MAX;
    }
    let rem_ms = self.expire_at_ms.saturating_sub(physical_ms);
    let rem_sec = rem_ms.div_ceil(1_000);
    i64::try_from(rem_sec).unwrap_or(i64::MAX)
  }
}

fn prune_expired_barriers(state: &mut ClusterState) {
  let now_ms = state.physical_ms;
  state
    .barrier_map
    .retain(|_, entry| !entry.is_expired(now_ms));
  state
    .global_barrier_map
    .retain(|_, entry| !entry.is_expired(now_ms));
}

impl MockCluster {
  /// Advances simulated PD physical time in milliseconds and returns the new value.
  pub fn advance_physical_ms(&self, delta_ms: u64) -> u64 {
    let mut state = self.state.borrow_mut();
    state.physical_ms = state.physical_ms.saturating_add(delta_ms);
    state.logical = 0;
    state.physical_ms
  }

  /// Current `txn_safe_point` of `keyspace_id`.
  pub fn txn_safe_point(&self, keyspace_id: u32) -> u64 {
    self
      .state
      .borrow()
      .txn_safe_point
      .get(&keyspace_id)
      .copied()
      .unwrap_or(0)
  }

  /// Current physical `gc_safe_point` of `keyspace_id`.
  pub fn gc_safe_point(&self, keyspace_id: u32) -> u64 {
    self
      .state
      .borrow()
      .gc_safe_point
      .get(&keyspace_id)
      .copied()
      .unwrap_or(0)
  }

  /// Independently advances the physical `gc_safe_point` of `keyspace_id`.
  ///
  /// The resulting physical GC safe point never moves ahead of `txn_safe_point`
  /// and is never mutated automatically by `advance_txn_safe_point`.
  pub fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64) -> KvResult<u64> {
    KeyspaceId::new(keyspace_id)?;
    let mut state = self.state.borrow_mut();
    let txn_sp = state.txn_safe_point.get(&keyspace_id).copied().unwrap_or(0);
    let old = state.gc_safe_point.get(&keyspace_id).copied().unwrap_or(0);
    let next = target.min(txn_sp);
    let new = old.max(next);
    state.gc_safe_point.insert(keyspace_id, new);
    Ok(new)
  }

  /// Installs a cluster-wide global GC barrier pinning every keyspace's `txn_safe_point`.
  pub fn set_global_gc_barrier(
    &self,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    if barrier_id.is_empty() {
      return Err(KvError::RegionError("global barrier id cannot be empty"));
    }
    let mut state = self.state.borrow_mut();
    prune_expired_barriers(&mut state);
    let entry = MockBarrier::new(state.physical_ms, barrier_ts, ttl_second)?;
    state
      .global_barrier_map
      .insert(barrier_id.to_owned(), entry);
    Ok(GcBarrier {
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    })
  }

  /// Deletes a cluster-wide global GC barrier.
  pub fn delete_global_gc_barrier(&self, barrier_id: &str) -> KvResult<()> {
    self
      .state
      .borrow_mut()
      .global_barrier_map
      .remove(barrier_id);
    Ok(())
  }

  /// Active cluster-wide global GC barriers.
  pub fn global_gc_barrier_li(&self) -> Vec<GcBarrier> {
    let mut state = self.state.borrow_mut();
    prune_expired_barriers(&mut state);
    let now_ms = state.physical_ms;
    state
      .global_barrier_map
      .iter()
      .map(|(id, entry)| GcBarrier {
        barrier_id: id.clone(),
        barrier_ts: entry.barrier_ts,
        ttl_second: entry.remaining_ttl_second(now_ms),
      })
      .collect()
  }

  /// Number of `ScanLock` RPC calls handled so far.
  pub fn scan_lock_call_cnt(&self) -> u64 {
    self.state.borrow().scan_lock_call_cnt
  }

  /// `ScanLock` RPC calls observed in dispatch order.
  pub fn scan_lock_log_li(&self) -> Vec<MockScanLockCall> {
    self.state.borrow().scan_lock_log_li.clone()
  }

  /// Clears recorded `ScanLock` call logs and counter.
  pub fn clear_scan_lock_log(&self) {
    let mut state = self.state.borrow_mut();
    state.scan_lock_call_cnt = 0;
    state.scan_lock_log_li.clear();
  }

  /// Queues a targeted fault or mid-scan topology change for `scan_lock`.
  pub fn inject_scan_lock_fault(&self, fault: MockScanLockFault) {
    self.state.borrow_mut().scan_lock_fault_li.push_back(fault);
  }

  /// Queues an unconditional error on the next `scan_lock` call.
  pub fn inject_scan_lock_error(&self, err: KvError) {
    self.inject_scan_lock_fault(MockScanLockFault {
      region_id: None,
      key_in_range: None,
      kind: MockScanLockFaultKind::Error(err),
    });
  }

  /// Queues an error when `scan_lock` targets `region_id`.
  pub fn inject_scan_lock_region_error(&self, region_id: u64, err: KvError) {
    self.inject_scan_lock_fault(MockScanLockFault {
      region_id: Some(region_id),
      key_in_range: None,
      kind: MockScanLockFaultKind::Error(err),
    });
  }

  /// Seeds a raw lock directly on physical `key` with physical `primary`.
  pub fn seed_lock(
    &self,
    key: &[u8],
    primary: &[u8],
    start_ts: u64,
    ttl_ms: u64,
    lock_type: kvrpcpb::Op,
  ) {
    let mut state = self.state.borrow_mut();
    insert_holder(
      state.lock.entry(key.to_vec()).or_default(),
      MockLock {
        start_ts,
        primary: primary.to_vec(),
        ttl_ms,
        for_update_ts: 0,
        value: None,
        lock_type: lock_type as i32,
        min_commit_ts: 0,
        use_async_commit: false,
        secondary_li: Vec::new(),
        txn_size: 1,
      },
    );
  }

  /// Lists `(physical_key, start_ts)` for all live lock holders under `prefix`.
  pub fn lock_ts_li(&self, prefix: &[u8]) -> Vec<(Vec<u8>, u64)> {
    let state = self.state.borrow();
    let mut out = Vec::new();
    for (key, holder_li) in state.lock.range(prefix.to_vec()..) {
      if !key.starts_with(prefix) {
        break;
      }
      for holder in holder_li {
        out.push((key.clone(), holder.start_ts));
      }
    }
    out
  }

  /// Updates the epoch fence in the mock progress/proof store.
  pub fn fence_gc_epoch(&self, keyspace_id: u32, lease_epoch: u64) -> KvResult<()> {
    self
      .state
      .borrow()
      .gc_lock_store
      .fence_epoch(keyspace_id, lease_epoch)
  }

  pub(super) fn region_at(&self, physical_key: &[u8]) -> KvResult<MockRegion> {
    let state = self.state.borrow();
    state
      .region
      .values()
      .find(|region| region.contains(physical_key))
      .cloned()
      .ok_or(KvError::RegionError("no region covers key"))
  }

  pub(super) fn take_matching_scan_lock_fault(
    &self,
    region_id: u64,
    start: &[u8],
    end: &[u8],
  ) -> Option<MockScanLockFaultKind> {
    let mut state = self.state.borrow_mut();
    let pos = state.scan_lock_fault_li.iter().position(|fault| {
      let region_ok = fault.region_id.is_none_or(|id| id == region_id);
      let key_ok = fault
        .key_in_range
        .as_ref()
        .is_none_or(|k| k.as_slice() >= start && (end.is_empty() || k.as_slice() < end));
      region_ok && key_ok
    })?;
    state.scan_lock_fault_li.remove(pos).map(|f| f.kind)
  }

  pub(super) fn record_scan_lock_call(&self, call: MockScanLockCall) {
    let mut state = self.state.borrow_mut();
    state.scan_lock_call_cnt = state.scan_lock_call_cnt.saturating_add(1);
    if state.scan_lock_log_li.len() >= MOCK_LOG_CAP {
      state.scan_lock_log_li.drain(..MOCK_LOG_CAP / 2);
    }
    state.scan_lock_log_li.push(call);
  }

  pub(super) fn switch_region_leader(&self, region_id: u64, new_store_id: u64) -> bool {
    let mut state = self.state.borrow_mut();
    for region in state.region.values_mut() {
      if region.id == region_id {
        region.store_id = new_store_id;
        state.region_gen = state.region_gen.wrapping_add(1);
        return true;
      }
    }
    false
  }
}

impl GcLockStore for MockCluster {
  async fn load_progress(&self, keyspace_id: u32) -> KvResult<Option<GcLockProgress>> {
    let store = self.state.borrow().gc_lock_store.clone();
    store.load_progress(keyspace_id).await
  }

  async fn save_progress(&self, progress: &GcLockProgress) -> KvResult<()> {
    let store = self.state.borrow().gc_lock_store.clone();
    store.save_progress(progress).await
  }

  async fn save_proof(&self, proof: &GcLockProof) -> KvResult<()> {
    let store = self.state.borrow().gc_lock_store.clone();
    store.save_proof(proof).await
  }

  async fn load_proof(&self, keyspace_id: u32) -> KvResult<Option<GcLockProof>> {
    let store = self.state.borrow().gc_lock_store.clone();
    store.load_proof(keyspace_id).await
  }
}

impl GcPd for MockCluster {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    KeyspaceId::new(keyspace_id)?;
    let mut state = self.state.borrow_mut();
    prune_expired_barriers(&mut state);
    let now_ms = state.physical_ms;
    let barrier_li = state
      .barrier_map
      .range((keyspace_id, String::new())..)
      .take_while(|((ks, _), _)| *ks == keyspace_id)
      .map(|((_, id), entry)| GcBarrier {
        barrier_id: id.clone(),
        barrier_ts: entry.barrier_ts,
        ttl_second: entry.remaining_ttl_second(now_ms),
      })
      .collect();
    Ok(GcState {
      is_keyspace_level_gc: true,
      txn_safe_point: state.txn_safe_point.get(&keyspace_id).copied().unwrap_or(0),
      gc_safe_point: state.gc_safe_point.get(&keyspace_id).copied().unwrap_or(0),
      barrier_li,
    })
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    KeyspaceId::new(keyspace_id)?;
    let mut state = self.state.borrow_mut();
    prune_expired_barriers(&mut state);
    let old = state.txn_safe_point.get(&keyspace_id).copied().unwrap_or(0);
    let keyspace_floor = state
      .barrier_map
      .range((keyspace_id, String::new())..)
      .take_while(|((ks, _), _)| *ks == keyspace_id)
      .map(|(_, entry)| entry.barrier_ts)
      .min();
    let global_floor = state
      .global_barrier_map
      .values()
      .map(|entry| entry.barrier_ts)
      .min();
    let floor = match (keyspace_floor, global_floor) {
      (Some(a), Some(b)) => a.min(b),
      (Some(a), None) => a,
      (None, Some(b)) => b,
      (None, None) => target,
    };
    let next = target.min(floor);
    let new = old.max(next);
    state.txn_safe_point.insert(keyspace_id, new);
    // Do NOT advance physical `gc_safe_point` here: in PD 9, advancing
    // `txn_safe_point` and lock-resolution completion (`r5k2`) are separate
    // from advancing physical `gc_safe_point` (`r5k5`).
    Ok(TxnSafePointAdvance {
      old_txn_safe_point: old,
      new_txn_safe_point: new,
      blocker_description: if new < target {
        String::from("gc barrier blocks the transaction safe point")
      } else {
        String::new()
      },
    })
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    KeyspaceId::new(keyspace_id)?;
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    let mut state = self.state.borrow_mut();
    prune_expired_barriers(&mut state);
    let entry = MockBarrier::new(state.physical_ms, barrier_ts, ttl_second)?;
    state
      .barrier_map
      .insert((keyspace_id, barrier_id.to_owned()), entry);
    Ok(GcBarrier {
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    })
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    KeyspaceId::new(keyspace_id)?;
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    self
      .state
      .borrow_mut()
      .barrier_map
      .remove(&(keyspace_id, barrier_id.to_owned()));
    Ok(())
  }
}

impl MockTiKvClient {
  pub(super) async fn scan_lock_impl(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    if req.limit == 0 {
      return Ok(ScanLockResp {
        region_end: req.end,
        ..Default::default()
      });
    }
    let range = self.keyspace.pack_range(&req.start, &req.end);
    if range.start >= range.end {
      return Ok(ScanLockResp {
        region_end: req.end,
        ..Default::default()
      });
    }

    let mut region;
    let mut clamped_end;
    loop {
      region = self.cluster.region_at(&range.start)?;
      clamped_end = if region.end_key.is_empty() || region.end_key > range.end {
        range.end.clone()
      } else {
        region.end_key.clone()
      };
      self.cluster.record_scan_lock_call(MockScanLockCall {
        region_id: region.id,
        store_id: region.store_id,
        start: range.start.clone(),
        end: clamped_end.clone(),
        max_version: req.max_version,
      });
      if let Some(fault) =
        self
          .cluster
          .take_matching_scan_lock_fault(region.id, &range.start, &clamped_end)
      {
        match fault {
          MockScanLockFaultKind::Error(err) => return Err(err),
          MockScanLockFaultKind::Split {
            split_key,
            fail_after,
          } => {
            if split_key > region.start_key && split_key < clamped_end {
              self.cluster.split_region(&split_key);
            }
            if let Some(err) = fail_after {
              return Err(err);
            }
            continue;
          }
          MockScanLockFaultKind::SwitchLeader {
            new_store_id,
            fail_after,
          } => {
            self.cluster.switch_region_leader(region.id, new_store_id);
            if let Some(err) = fail_after {
              return Err(err);
            }
            continue;
          }
        }
      }
      break;
    }

    let state = self.cluster.state.borrow();
    let limit = usize::try_from(req.limit).unwrap_or(usize::MAX);
    let mut raw_li = Vec::new();
    let mut entry_cnt = 0_usize;
    let mut byte_len = 0_usize;
    let mut hit_server_limit = false;

    for (key, holder_li) in state.lock.range::<[u8], _>((
      Bound::Included(range.start.as_slice()),
      Bound::Excluded(clamped_end.as_slice()),
    )) {
      let mut exclusive: Option<LockedKey> = None;
      let mut shared_li: Vec<LockedKey> = Vec::new();
      for holder in holder_li {
        if holder.start_ts > req.max_version {
          continue;
        }
        let view = holder.view(key);
        if holder.is_shared() {
          shared_li.push(view);
        } else if exclusive.is_none() {
          exclusive = Some(view);
        }
      }
      if let Some(single) = exclusive {
        let add_byte = locked_key_byte(&single);
        if entry_cnt >= limit
          || (req.max_byte > 0
            && !raw_li.is_empty()
            && byte_len.saturating_add(add_byte) > req.max_byte)
        {
          hit_server_limit = true;
          break;
        }
        entry_cnt = entry_cnt.saturating_add(1);
        byte_len = byte_len.saturating_add(add_byte);
        raw_li.push(single);
      }
      if !shared_li.is_empty() {
        let remaining_limit = limit.saturating_sub(entry_cnt);
        if remaining_limit == 0 {
          hit_server_limit = true;
          break;
        }
        let total_shared = shared_li.len();
        let mut kept_shared = Vec::new();
        for holder in shared_li {
          if kept_shared.len() >= remaining_limit {
            hit_server_limit = true;
            break;
          }
          let add_byte = locked_key_byte(&holder);
          if req.max_byte > 0
            && (!raw_li.is_empty() || !kept_shared.is_empty())
            && byte_len.saturating_add(add_byte) > req.max_byte
          {
            hit_server_limit = true;
            break;
          }
          byte_len = byte_len.saturating_add(add_byte);
          kept_shared.push(holder);
        }
        if kept_shared.len() < total_shared {
          hit_server_limit = true;
        }
        if kept_shared.is_empty() {
          hit_server_limit = true;
          break;
        }
        entry_cnt = entry_cnt.saturating_add(kept_shared.len());
        raw_li.push(LockedKey {
          key: key.clone(),
          lock_ts: 0,
          primary: Vec::new(),
          ttl: 0,
          lock_type: kvrpcpb::Op::SharedLock as i32,
          min_commit_ts: 0,
          use_async_commit: false,
          secondary_li: Vec::new(),
          txn_size: 0,
          for_update_ts: 0,
          shared_lock_li: kept_shared,
        });
        if hit_server_limit {
          break;
        }
      }
    }
    drop(state);

    req.build_page(ScanLockPage {
      keyspace: &self.keyspace,
      raw_li,
      physical_start: &range.start,
      physical_end: &clamped_end,
      region_id: region.id,
      hit_server_limit,
    })
  }
}
