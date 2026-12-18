//! PD 9 GC state/advance RPCs and fault injection for [`super::MockCluster`].

use anydb_base::{KeyspaceId, TimeoutKind};
use anydb_kv::{
  ConfirmedEnd, GcBarrier, GcCoordinator, GcLockMetric, GcLockProof, GcLockStore, GcPd,
  GcSafePointAdvance, GcState, KvError, KvResult, TxnSafePointAdvance,
};
use anydb_kv_proto::pdpb;

use super::{
  MOCK_LOG_CAP, MockCluster,
  gc::{MockBarrier, prune_expired_barriers},
};

/// One `AdvanceGcSafePoint` RPC observed by [`super::MockCluster`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockGcAdvanceCall {
  /// Target keyspace identifier.
  pub keyspace_id: u32,
  /// Requested physical `gc_safe_point` target.
  pub target: u64,
  /// Observed `gc_safe_point` before the call.
  pub old_gc_safe_point: u64,
  /// `gc_safe_point` after the call (or unchanged value on rejection).
  pub new_gc_safe_point: u64,
  /// Whether the call returned `Ok`.
  pub succeeded: bool,
}

/// Fault injected into the next matching `GcPd::advance_gc_safe_point` call.
#[derive(Debug)]
pub enum MockGcAdvanceFaultKind {
  /// Rejects the call before mutating `gc_safe_point`.
  Reject(KvError),
  /// Times out before mutating `gc_safe_point`.
  Timeout,
  /// Commits `gc_safe_point` on PD (when valid) and then returns a timeout
  /// error to simulate a lost commit acknowledgement.
  CommitAckLost,
  /// Simulates a concurrent/reentrant worker advancing `gc_safe_point` (and
  /// optionally fencing the lock store epoch) before this call finishes.
  ReentrantTakeover {
    /// Target committed by the concurrent peer worker.
    peer_target: u64,
    /// Optional `SYS_GC_LEASE` epoch fence applied to the mock lock store.
    fence_epoch: Option<u64>,
    /// Optional error returned immediately after the peer takeover.
    fail_with: Option<KvError>,
  },
  /// Returns an arbitrary response without mutating `gc_safe_point`.
  ForgedResponse {
    /// Forged `old_gc_safe_point` returned to the caller.
    old_gc_safe_point: u64,
    /// Forged `new_gc_safe_point` returned to the caller.
    new_gc_safe_point: u64,
  },
}

/// Targeted fault entry for `MockCluster`'s `GcPd::advance_gc_safe_point`.
#[derive(Debug)]
pub struct MockGcAdvanceFault {
  /// Optional keyspace filter (`None` matches any keyspace).
  pub keyspace_id: Option<u32>,
  /// Fault action to execute once matched.
  pub kind: MockGcAdvanceFaultKind,
}

/// Fault injected into the next matching `GcPd::get_gc_state` call.
#[derive(Debug)]
pub enum MockGcStateFaultKind {
  /// Fails the `get_gc_state` call immediately.
  Error(KvError),
  /// Returns a non-keyspace-level global GC state (`is_keyspace_level_gc = false`).
  RedirectToGlobal,
  /// Returns a GC state tagged with a different keyspace identifier.
  MismatchedKeyspace(u32),
  /// Overrides `txn_safe_point` and `gc_safe_point` in the returned state.
  OverrideSafePoint {
    /// Overridden `txn_safe_point`.
    txn_safe_point: u64,
    /// Overridden `gc_safe_point`.
    gc_safe_point: u64,
  },
}

/// Targeted fault entry for `MockCluster`'s `GcPd::get_gc_state`.
#[derive(Debug)]
pub struct MockGcStateFault {
  /// Optional keyspace filter (`None` matches any keyspace).
  pub keyspace_id: Option<u32>,
  /// Fault action to execute once matched.
  pub kind: MockGcStateFaultKind,
}

/// Applies strict PD 9 `AdvanceGCSafePoint` bounds against `old` and `txn_sp`.
fn check_pd_gc_advance(old: u64, txn_sp: u64, target: u64) -> KvResult<()> {
  if target < old {
    return Err(KvError::PdError {
      error_type: pdpb::ErrorType::Unknown as i32,
      message: format!("ErrDecreasingGCSafePoint: old={old}, target={target}").into_boxed_str(),
    });
  }
  if target > txn_sp {
    return Err(KvError::PdError {
      error_type: pdpb::ErrorType::Unknown as i32,
      message: format!(
        "ErrGCSafePointExceedsTxnSafePoint: old={old}, target={target}, txn_safe_point={txn_sp}"
      )
      .into_boxed_str(),
    });
  }
  Ok(())
}

impl MockCluster {
  /// Number of `AdvanceGcSafePoint` RPC calls handled so far.
  pub fn gc_advance_call_cnt(&self) -> u64 {
    self.state.borrow().gc_advance_call_cnt
  }

  /// `AdvanceGcSafePoint` RPC calls observed in dispatch order.
  pub fn gc_advance_log_li(&self) -> Vec<MockGcAdvanceCall> {
    self.state.borrow().gc_advance_log_li.clone()
  }

  /// Clears recorded `AdvanceGcSafePoint` logs and counter.
  pub fn clear_gc_advance_log(&self) {
    let mut state = self.state.borrow_mut();
    state.gc_advance_call_cnt = 0;
    state.gc_advance_log_li.clear();
  }

  /// Queues a fault for `GcPd::advance_gc_safe_point`.
  pub fn inject_gc_advance_fault(&self, fault: MockGcAdvanceFault) {
    self.state.borrow_mut().gc_advance_fault_li.push_back(fault);
  }

  /// Queues a rejection for `GcPd::advance_gc_safe_point`.
  pub fn inject_gc_advance_reject(&self, keyspace_id: Option<u32>, err: KvError) {
    self.inject_gc_advance_fault(MockGcAdvanceFault {
      keyspace_id,
      kind: MockGcAdvanceFaultKind::Reject(err),
    });
  }

  /// Queues a pre-commit timeout for `GcPd::advance_gc_safe_point`.
  pub fn inject_gc_advance_timeout(&self, keyspace_id: Option<u32>) {
    self.inject_gc_advance_fault(MockGcAdvanceFault {
      keyspace_id,
      kind: MockGcAdvanceFaultKind::Timeout,
    });
  }

  /// Queues a commit-ack-lost timeout for `GcPd::advance_gc_safe_point`.
  pub fn inject_gc_advance_ack_lost(&self, keyspace_id: Option<u32>) {
    self.inject_gc_advance_fault(MockGcAdvanceFault {
      keyspace_id,
      kind: MockGcAdvanceFaultKind::CommitAckLost,
    });
  }

  /// Queues a fault for `GcPd::get_gc_state`.
  pub fn inject_gc_state_fault(&self, fault: MockGcStateFault) {
    self.state.borrow_mut().gc_state_fault_li.push_back(fault);
  }

  fn take_gc_advance_fault(&self, keyspace_id: u32) -> Option<MockGcAdvanceFaultKind> {
    let mut state = self.state.borrow_mut();
    let pos = state
      .gc_advance_fault_li
      .iter()
      .position(|fault| fault.keyspace_id.is_none_or(|id| id == keyspace_id))?;
    state.gc_advance_fault_li.remove(pos).map(|f| f.kind)
  }

  fn take_gc_state_fault(&self, keyspace_id: u32) -> Option<MockGcStateFaultKind> {
    let mut state = self.state.borrow_mut();
    let pos = state
      .gc_state_fault_li
      .iter()
      .position(|fault| fault.keyspace_id.is_none_or(|id| id == keyspace_id))?;
    state.gc_state_fault_li.remove(pos).map(|f| f.kind)
  }

  fn record_gc_advance_call(&self, call: MockGcAdvanceCall) {
    let mut state = self.state.borrow_mut();
    state.gc_advance_call_cnt = state.gc_advance_call_cnt.saturating_add(1);
    if state.gc_advance_log_li.len() >= MOCK_LOG_CAP {
      state.gc_advance_log_li.drain(..MOCK_LOG_CAP / 2);
    }
    state.gc_advance_log_li.push(call);
  }

  fn commit_pd_gc_advance(&self, keyspace_id: u32, target: u64) -> KvResult<(u64, u64)> {
    let mut state = self.state.borrow_mut();
    let old = state.gc_safe_point.get(&keyspace_id).copied().unwrap_or(0);
    let txn_sp = state.txn_safe_point.get(&keyspace_id).copied().unwrap_or(0);
    check_pd_gc_advance(old, txn_sp, target)?;
    state.gc_safe_point.insert(keyspace_id, target);
    Ok((old, target))
  }

  fn fail_gc_advance<T>(
    &self,
    keyspace_id: u32,
    target: u64,
    old: u64,
    new: u64,
    err: KvError,
  ) -> KvResult<T> {
    self.record_gc_advance_call(MockGcAdvanceCall {
      keyspace_id,
      target,
      old_gc_safe_point: old,
      new_gc_safe_point: new,
      succeeded: false,
    });
    Err(err)
  }
}

impl GcPd for MockCluster {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    KeyspaceId::new(keyspace_id)?;
    let fault = self.take_gc_state_fault(keyspace_id);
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
    let mut txn_safe_point = state.txn_safe_point.get(&keyspace_id).copied().unwrap_or(0);
    let mut gc_safe_point = state.gc_safe_point.get(&keyspace_id).copied().unwrap_or(0);
    drop(state);
    if let Some(kind) = fault {
      match kind {
        MockGcStateFaultKind::Error(err) => return Err(err),
        MockGcStateFaultKind::RedirectToGlobal | MockGcStateFaultKind::MismatchedKeyspace(_) => {
          return Err(KvError::InvalidKeyspace(
            "PD did not return independent GC state for this keyspace",
          ));
        }
        MockGcStateFaultKind::OverrideSafePoint {
          txn_safe_point: txn_sp,
          gc_safe_point: gc_sp,
        } => {
          txn_safe_point = txn_sp;
          gc_safe_point = gc_sp;
        }
      }
    }
    Ok(GcState {
      is_keyspace_level_gc: true,
      txn_safe_point,
      gc_safe_point,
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

  async fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<GcSafePointAdvance> {
    KeyspaceId::new(keyspace_id)?;
    let current = self.gc_safe_point(keyspace_id);
    if let Some(fault) = self.take_gc_advance_fault(keyspace_id) {
      match fault {
        MockGcAdvanceFaultKind::Reject(err) => {
          return self.fail_gc_advance(keyspace_id, target, current, current, err);
        }
        MockGcAdvanceFaultKind::Timeout => {
          return self.fail_gc_advance(
            keyspace_id,
            target,
            current,
            current,
            KvError::Timeout(TimeoutKind::Statement),
          );
        }
        MockGcAdvanceFaultKind::CommitAckLost => {
          let (old, new) = match self.commit_pd_gc_advance(keyspace_id, target) {
            Ok(pair) => pair,
            Err(err) => return self.fail_gc_advance(keyspace_id, target, current, current, err),
          };
          return self.fail_gc_advance(
            keyspace_id,
            target,
            old,
            new,
            KvError::Timeout(TimeoutKind::Statement),
          );
        }
        MockGcAdvanceFaultKind::ReentrantTakeover {
          peer_target,
          fence_epoch,
          fail_with,
        } => {
          let _ = self.commit_pd_gc_advance(keyspace_id, peer_target);
          if let Some(epoch) = fence_epoch {
            self.fence_gc_epoch(keyspace_id, epoch)?;
            if peer_target > 0 {
              let peer_proof = GcLockProof {
                keyspace_id,
                lease_epoch: epoch,
                owner_id: [0xFE_u8; 16],
                txn_safe_point: peer_target,
                max_version: peer_target - 1,
                range_start: Vec::new(),
                range_end: Vec::new(),
                confirmed_end: ConfirmedEnd::Complete,
                metric: GcLockMetric::default(),
              };
              self.save_proof(&peer_proof).await?;
            }
          }
          if let Some(err) = fail_with {
            let now_sp = self.gc_safe_point(keyspace_id);
            return self.fail_gc_advance(keyspace_id, target, current, now_sp, err);
          }
        }
        MockGcAdvanceFaultKind::ForgedResponse {
          old_gc_safe_point,
          new_gc_safe_point,
        } => {
          self.record_gc_advance_call(MockGcAdvanceCall {
            keyspace_id,
            target,
            old_gc_safe_point,
            new_gc_safe_point,
            succeeded: true,
          });
          return Ok(GcSafePointAdvance {
            old_gc_safe_point,
            new_gc_safe_point,
          });
        }
      }
    }
    let now_old = self.gc_safe_point(keyspace_id);
    match self.commit_pd_gc_advance(keyspace_id, target) {
      Ok((old, new)) => {
        self.record_gc_advance_call(MockGcAdvanceCall {
          keyspace_id,
          target,
          old_gc_safe_point: old,
          new_gc_safe_point: new,
          succeeded: true,
        });
        Ok(GcSafePointAdvance {
          old_gc_safe_point: old,
          new_gc_safe_point: new,
        })
      }
      Err(err) => self.fail_gc_advance(keyspace_id, target, now_old, now_old, err),
    }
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
