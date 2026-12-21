//! Batched pessimistic locking fanned out across regions.
//!
//! Every region of one request is locked by its own task, so the wall-clock
//! cost is the slowest region RPC rather than the sum of all of them. The
//! primary region alone carries the first-lock flag, and a failed region either
//! regroups the remaining keys or aborts every task and rolls back the keys
//! already locked. Spawning never falls back to a serial loop.

use std::{cell::RefCell, mem::take, rc::Rc, time::Instant};

use anydb_base::{FlowError, TSO_LOGICAL_BIT, TimeoutBudget};
use anydb_grpc::sched::BACKGROUND_GROUP;
use anydb_kv_proto::{kvrpcpb, tikvpb};
use hio::try_spawn_local_in;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  TiKvClient,
  fanout::{FanoutLabel, key_byte_cnt, map_fanout_err},
  retry_mode::RequestRound,
  route::{KvRoute, pick_pessimistic_lock, with_source},
  step_regroup,
};
use crate::{
  backend::{ForceLockResult, PessimisticReq, PessimisticResp, RollbackReq},
  error::{KvError, KvResult, LockedKey},
  join::FanoutStep,
  lock::ResolvedLockCache,
  region::RegionMeta,
  txn::ReadMode,
};

const PESSIMISTIC_LABEL: FanoutLabel = FanoutLabel {
  spawn_msg: "pessimistic lock task spawn failed",
  task_msg: "pessimistic lock task failed",
};

/// Scalar request fields one region task needs; the key list stays per region.
#[derive(Clone)]
struct RegionLockCfg {
  /// Primary key, already packed for the physical keyspace.
  primary: Vec<u8>,
  /// Keys this transaction already holds and must not register for cleanup.
  held_key_li: Vec<Vec<u8>>,
  /// Transaction start timestamp.
  start_ts: u64,
  /// Lock lease in milliseconds.
  lock_ttl: u64,
  /// `for_update_ts` to attach.
  for_update_ts: u64,
  /// Current cluster physical time estimate in milliseconds.
  now_phys: u64,
  /// Server-side wait budget; `-1` means `NOWAIT`.
  wait_timeout: i64,
  /// Return the current value through `LockedWithConflict`.
  return_value: bool,
  /// Whether this is the first lock of the transaction.
  first_lock: bool,
  /// Whether this request acquires shared pessimistic locks.
  is_shared: bool,
  /// Remaining statement budget.
  budget: TimeoutBudget,
  /// Metrics label of the request source.
  request_source: Option<LocalHipStr<'static>>,
}

impl RegionLockCfg {
  /// Extracts the scalar fields of `req` and packs the primary key once.
  fn new(req: &PessimisticReq, primary: Vec<u8>, now_phys: u64) -> Self {
    Self {
      primary,
      held_key_li: req.held_key_li.clone(),
      start_ts: req.start_ts,
      lock_ttl: req.lock_ttl,
      for_update_ts: req.for_update_ts,
      now_phys,
      wait_timeout: req.wait_timeout,
      return_value: req.return_value,
      first_lock: req.first_lock,
      is_shared: req.is_shared,
      budget: req.budget,
      request_source: req.request_source.clone(),
    }
  }
}

/// Physical key and the value observed under it.
type KeyValue = (Vec<u8>, Option<Vec<u8>>);

/// Physical key to the value observed under it.
type KeyValueMap = HashMap<Vec<u8>, Option<Vec<u8>>>;

/// Locks acquired for one region in one round.
struct RegionLockOutcome {
  /// Physical keys this region locked.
  physical_li: Vec<Vec<u8>>,
  /// Physical key and the value observed for it.
  value_li: Vec<KeyValue>,
  /// Force-lock results reported by this region.
  force_li: Vec<ForceLockResult>,
}

/// Logical keys already locked by one in-flight pessimistic request.
type LockedKeyCell = Rc<RefCell<Vec<Vec<u8>>>>;

/// Failure of one region task.
enum RegionLockError {
  /// A stale region split or merge; the caller regroups the remaining keys.
  Regroup(KvError),
  /// Any other failure aborts the whole request.
  Fatal(KvError),
}

/// Releases locks acquired so far when the pessimistic request is cancelled.
///
/// Every region registers its logical keys as soon as its RPC succeeds, so a
/// future dropped while other regions are still in flight never leaks a lock
/// that the transaction layer has not recorded yet.
struct LockCleanup {
  client: TiKvClient,
  locked_li: LockedKeyCell,
  start_ts: u64,
  for_update_ts: u64,
  armed: bool,
}

impl LockCleanup {
  /// Arms cleanup for one request.
  fn new(client: TiKvClient, locked_li: LockedKeyCell, start_ts: u64, for_update_ts: u64) -> Self {
    Self {
      client,
      locked_li,
      start_ts,
      for_update_ts,
      armed: true,
    }
  }

  /// Transfers lock ownership to the transaction layer.
  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl Drop for LockCleanup {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let key_li = take(&mut *self.locked_li.borrow_mut());
    if key_li.is_empty() {
      return;
    }
    let client = self.client.clone();
    let start_ts = self.start_ts;
    let for_update_ts = self.for_update_ts;
    let spawned = try_spawn_local_in(BACKGROUND_GROUP, async move {
      let rollback = client
        .pessimistic_rollback(RollbackReq {
          key_li,
          start_ts,
          for_update_ts,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await;
      if rollback.is_err() {
        // A failed background rollback is recorded on the owning client; the
        // lock lease still expires and TiKV's resolver reclaims the lock.
        client.record_lock_cleanup_fail();
      }
    });
    if let Err(_error) = spawned {
      // Without a running local executor the cleanup task cannot be scheduled;
      // record it instead of discarding the spawn failure.
      self.client.record_lock_cleanup_fail();
    }
  }
}

/// Registers one region's logical keys for cancellation cleanup.
///
/// Regions partition the key space, so a key is normally registered once; a
/// regrouped region may register the same key again, which is harmless because
/// `PessimisticRollback` is idempotent.
fn register_locked(locked_li: &LockedKeyCell, logical_li: &[Vec<u8>], held_set: &HashSet<&[u8]>) {
  locked_li.borrow_mut().extend(
    logical_li
      .iter()
      .filter(|key| !held_set.contains(key.as_slice()))
      .cloned(),
  );
}

/// Whether a failed lock RPC may still have acquired locks on the server.
fn lock_result_uncertain(err: &KvError) -> bool {
  matches!(
    err,
    KvError::Timeout(_) | KvError::Grpc(_) | KvError::Undetermined
  ) || matches!(err, KvError::Flow(kind) if !matches!(kind, FlowError::RetryExhausted))
}

impl TiKvClient {
  /// Locks every key of one region and returns the observed values.
  async fn pessimistic_region(
    &self,
    meta: &RegionMeta,
    key_li: Vec<Vec<u8>>,
    cfg: &RegionLockCfg,
    force_single: bool,
    locked_li: &LockedKeyCell,
  ) -> Result<RegionLockOutcome, RegionLockError> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let logical_li: Vec<Vec<u8>> = key_li
      .iter()
      .map(|key| self.keyspace.strip_key(key).map(<[u8]>::to_vec))
      .collect::<KvResult<_>>()
      .map_err(RegionLockError::Fatal)?;
    let held_set: HashSet<&[u8]> = cfg.held_key_li.iter().map(Vec::as_slice).collect();
    let sent_li = key_li;
    let region_byte_cnt: usize = sent_li.iter().map(Vec::len).sum();
    let mutation_li: Vec<kvrpcpb::Mutation> = sent_li
      .iter()
      .map(|key| kvrpcpb::Mutation {
        op: if cfg.is_shared {
          kvrpcpb::Op::SharedPessimisticLock as i32
        } else {
          kvrpcpb::Op::PessimisticLock as i32
        },
        key: key.clone(),
        value: Vec::new(),
        assertion: 0,
      })
      .collect();
    // Deadlock detection is only primed by the request that owns the primary;
    // sending `is_first_lock` on every region of a multi-region batch disables
    // it for the later regions.
    let is_first_lock = cfg.first_lock && sent_li.iter().any(|key| key.as_slice() == cfg.primary);
    let call = kvrpcpb::PessimisticLockRequest {
      context: None,
      mutation_li,
      primary_lock: cfg.primary.clone(),
      start_version: cfg.start_ts,
      lock_ttl: cfg.lock_ttl,
      for_update_ts: cfg.for_update_ts,
      is_first_lock,
      wait_timeout: cfg.wait_timeout,
      return_value: cfg.return_value,
      min_commit_ts: 0,
      // A caller asking for values needs TiKV to report whether each key
      // exists; otherwise a missing key is indistinguishable from an empty
      // value and would materialise a tombstone.
      check_existence: cfg.return_value,
      lock_only_if_exists: false,
      wake_up_mode: if force_single {
        kvrpcpb::WakeUpMode::WakeUpModeForceLock as i32
      } else {
        kvrpcpb::WakeUpMode::WakeUpModeNormal as i32
      },
    };
    // A blocking lock is resolved through `LockResolver` and the request is
    // re-issued; NOWAIT or unresolvable failures abort keys locked so far.
    let mut round = RequestRound::new(cfg.budget, self.abort());
    let resp: kvrpcpb::PessimisticLockResponse = loop {
      let resp = match self
        .kv_retry(
          KvRoute::new(meta, 0, ReadMode::Leader)
            .regroup()
            .at(sent_li.first().map_or(&[][..], |key| key.as_slice())),
          cfg.budget,
          |ctx| {
            let mut attempt = call.clone();
            attempt.context = Some(with_source(ctx, cfg.request_source.as_deref()));
            tikvpb::batch_req::Cmd::PessimisticLock(attempt)
          },
          pick_pessimistic_lock,
          &lock_cache,
        )
        .await
      {
        Ok(resp) => resp,
        Err(err @ KvError::RegionError(_)) => return Err(RegionLockError::Regroup(err)),
        Err(err) => {
          if lock_result_uncertain(&err) {
            register_locked(locked_li, &logical_li, &held_set);
          }
          return Err(RegionLockError::Fatal(err));
        }
      };
      if let Some(error) = resp.region_error {
        if error.undetermined_result.is_some() {
          register_locked(locked_li, &logical_li, &held_set);
          return Err(RegionLockError::Fatal(KvError::RegionError(
            "pessimistic lock result is undetermined",
          )));
        }
        let mapped = self.region_error(meta, error);
        return Err(if matches!(mapped, KvError::RegionError(_)) {
          RegionLockError::Regroup(mapped)
        } else {
          RegionLockError::Fatal(mapped)
        });
      }
      if let Some(error) = resp.error_li.first().cloned() {
        match Self::key_error(error) {
          KvError::KeyLocked(lock) => {
            if cfg.wait_timeout < 0 {
              return Err(RegionLockError::Fatal(KvError::KeyLocked(lock)));
            }
            let lock = *lock;
            let cached = self.status_cache.borrow().get(lock.lock_ts).is_some()
              || lock_cache.borrow().get(lock.lock_ts).is_some();
            if !cached && !pessimistic_lock_may_be_expired(&lock, cfg.now_phys) {
              // Return an active blocking lock immediately so the outer
              // transaction loop backs off with jitter and refreshes
              // `for_update_ts` instead of piling on `CheckTxnStatus` RPCs.
              return Err(RegionLockError::Fatal(KvError::KeyLocked(Box::new(lock))));
            }
            self
              .resolve_locked(&lock_cache, &lock, cfg.budget, Instant::now())
              .await
              .map_err(RegionLockError::Fatal)?;
            if !round.advance() {
              return Err(RegionLockError::Fatal(KvError::KeyLocked(Box::new(lock))));
            }
            round.pause().await.map_err(RegionLockError::Fatal)?;
            continue;
          }
          other => return Err(RegionLockError::Fatal(other)),
        }
      }
      break resp;
    };
    // The region accepted the request, so its keys are locked even if a later
    // per-key error is fatal; register them before parsing the results so a
    // cancellation or a fatal error still releases them.
    register_locked(locked_li, &logical_li, &held_set);
    let not_found_li = resp.not_found_li;
    let raw_val_li = resp.value_li;
    let no_result = resp.result_li.is_empty();
    if !no_result && resp.result_li.len() != sent_li.len() {
      return Err(RegionLockError::Fatal(KvError::RegionError(
        "pessimistic lock result length mismatch",
      )));
    }
    let mut value_li: Vec<KeyValue> = Vec::with_capacity(sent_li.len());
    let mut force_li = Vec::new();
    for (index, result) in resp.result_li.into_iter().enumerate() {
      let Some(phys) = sent_li.get(index) else {
        return Err(RegionLockError::Fatal(KvError::RegionError(
          "pessimistic lock result index is out of range",
        )));
      };
      let Some(key) = logical_li.get(index) else {
        return Err(RegionLockError::Fatal(KvError::RegionError(
          "pessimistic lock result index is out of range",
        )));
      };
      let is_missing = not_found_li
        .get(index)
        .copied()
        .unwrap_or(!result.existence);
      let Ok(kind) = kvrpcpb::PessimisticLockKeyResultType::try_from(result.r#type) else {
        return Err(RegionLockError::Fatal(KvError::RegionError(
          "unknown pessimistic lock key result type",
        )));
      };
      match kind {
        kvrpcpb::PessimisticLockKeyResultType::LockResultFailed => {
          return Err(RegionLockError::Fatal(KvError::Conflict));
        }
        kvrpcpb::PessimisticLockKeyResultType::LockResultLockedWithConflict => {
          force_li.push(ForceLockResult {
            key: key.clone(),
            value: (!is_missing).then_some(result.value),
            conflict_ts: result.locked_with_conflict_ts,
          });
        }
        kvrpcpb::PessimisticLockKeyResultType::LockResultNormal => {
          value_li.push((phys.clone(), (!is_missing).then_some(result.value)));
        }
      }
    }
    self.record_write_byte(cfg.request_source.as_deref(), region_byte_cnt);
    self.record_write(
      cfg.request_source.as_deref(),
      resp.exec_detail_v2.as_deref(),
    );
    if no_result {
      if !raw_val_li.is_empty() && raw_val_li.len() != sent_li.len() {
        return Err(RegionLockError::Fatal(KvError::RegionError(
          "pessimistic lock value length mismatch",
        )));
      }
      for (index, phys) in sent_li.iter().enumerate() {
        let value = raw_val_li.get(index).cloned().unwrap_or_default();
        let is_missing = not_found_li.get(index).copied().unwrap_or(value.is_empty());
        value_li.push((phys.clone(), (!is_missing).then_some(value)));
      }
    }
    Ok(RegionLockOutcome {
      physical_li: sent_li,
      value_li,
      force_li,
    })
  }

  pub(super) async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let now_phys = req.for_update_ts >> TSO_LOGICAL_BIT;
    self.pessimistic_lock_at(req, now_phys).await
  }

  /// Locks keys using the caller's current physical time estimate in
  /// milliseconds to decide whether a blocking lock may have expired.
  pub(super) async fn pessimistic_lock_at(
    &self,
    req: PessimisticReq,
    now_phys: u64,
  ) -> KvResult<PessimisticResp> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let primary = self.keyspace.pack_key(&req.primary);
    let force = req.force_single;
    let cfg = RegionLockCfg::new(&req, primary, now_phys);
    let mut val_map: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::with_capacity(physical_li.len());
    let mut force_li = Vec::new();
    // Regions register their keys as soon as they lock them, so this list is
    // rolled back if the request future is cancelled before it returns.
    let locked_li: LockedKeyCell = Rc::new(RefCell::new(Vec::new()));
    let mut cleanup = LockCleanup::new(
      self.clone(),
      Rc::clone(&locked_li),
      req.start_ts,
      req.for_update_ts,
    );
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        break;
      }
      let group_li = self.group_by_region_li_with(remaining, req.budget).await?;
      // A single region keeps the direct call: no task, no scheduling.
      if group_li.len() == 1 {
        for (meta, key_li) in group_li {
          match self
            .pessimistic_region(&meta, key_li, &cfg, force, &locked_li)
            .await
          {
            Ok(outcome) => {
              apply_region(outcome, &mut val_map, &mut force_li, &mut done_set);
            }
            Err(RegionLockError::Regroup(err)) => {
              if step_regroup(err, &mut regrouped).is_ok() {
                continue 'regroup;
              }
              return Err(
                self
                  .abort_pessimistic_lock(
                    KvError::RegionError("pessimistic lock region error"),
                    &locked_li,
                    &mut cleanup,
                    &req,
                  )
                  .await,
              );
            }
            Err(RegionLockError::Fatal(err)) => {
              return Err(
                self
                  .abort_pessimistic_lock(err, &locked_li, &mut cleanup, &req)
                  .await,
              );
            }
          }
        }
        break;
      }
      // Join already in-flight siblings on failure so any region that locked on
      // the server still registers in `locked_li`, while stopping new admissions.
      let mut fatal = None;
      let mut regroup_err = None;
      if let Err(err) = self
        .fanout_ctx()
        .run(
          group_li,
          |(_, key_li)| key_byte_cnt(key_li),
          |_, (meta, key_li)| {
            let client = self.clone();
            let task_cfg = cfg.clone();
            let task_locked = Rc::clone(&locked_li);
            async move {
              client
                .pessimistic_region(&meta, key_li, &task_cfg, force, &task_locked)
                .await
            }
          },
          |_, result| match result {
            Ok(outcome) => {
              apply_region(outcome, &mut val_map, &mut force_li, &mut done_set);
              FanoutStep::Continue
            }
            Err(RegionLockError::Regroup(err)) => {
              regroup_err.get_or_insert(err);
              FanoutStep::StopAdmit
            }
            Err(RegionLockError::Fatal(err)) => {
              fatal.get_or_insert(err);
              FanoutStep::StopAdmit
            }
          },
        )
        .await
      {
        return Err(
          self
            .abort_pessimistic_lock(
              map_fanout_err(err, PESSIMISTIC_LABEL),
              &locked_li,
              &mut cleanup,
              &req,
            )
            .await,
        );
      }
      if let Some(err) = fatal {
        return Err(
          self
            .abort_pessimistic_lock(err, &locked_li, &mut cleanup, &req)
            .await,
        );
      }
      if let Some(err) = regroup_err {
        if step_regroup(err, &mut regrouped).is_ok() {
          continue 'regroup;
        }
        return Err(
          self
            .abort_pessimistic_lock(
              KvError::RegionError("pessimistic lock region error"),
              &locked_li,
              &mut cleanup,
              &req,
            )
            .await,
        );
      }
      break;
    }
    // Every acquired lock is now owned by the transaction layer; the guard must
    // not roll it back.
    cleanup.disarm();
    let value_li = physical_li
      .iter()
      .map(|phys| val_map.get(phys).cloned().unwrap_or(None))
      .collect();
    Ok(PessimisticResp {
      value_li,
      conflict_li: Vec::new(),
      force_li,
    })
  }

  /// Releases registered locks and disarms the cancellation guard on failure.
  async fn abort_pessimistic_lock(
    &self,
    err: KvError,
    locked_li: &LockedKeyCell,
    cleanup: &mut LockCleanup,
    req: &PessimisticReq,
  ) -> KvError {
    let locked = locked_snapshot(locked_li);
    let out = self
      .abort_lock(err, &locked, req.start_ts, req.for_update_ts)
      .await;
    cleanup.disarm();
    out
  }
}

/// Merges one region's locks into the request-wide accumulators.
fn apply_region(
  outcome: RegionLockOutcome,
  val_map: &mut KeyValueMap,
  force_li: &mut Vec<ForceLockResult>,
  done_set: &mut HashSet<Vec<u8>>,
) {
  for (phys, value) in outcome.value_li {
    val_map.insert(phys, value);
  }
  force_li.extend(outcome.force_li);
  done_set.extend(outcome.physical_li);
}

/// Whether a blocking lock may already have exceeded its lease.
///
/// Active locks with remaining TTL skip `CheckTxnStatus` storms and return
/// straight to the outer jittered retry loop. Zero-TTL locks or locks whose
/// `lock_ts + ttl` already passed the transaction's current physical clock
/// estimate still enter lock resolution so crashed transactions are reclaimed
/// promptly, regardless of when the transaction started.
fn pessimistic_lock_may_be_expired(lock: &LockedKey, now_phys: u64) -> bool {
  if lock.ttl == 0 {
    return true;
  }
  let lock_phys = lock.lock_ts >> TSO_LOGICAL_BIT;
  lock_phys.saturating_add(lock.ttl) <= now_phys
}

/// Snapshot of the locks registered for cancellation cleanup.
fn locked_snapshot(locked_li: &LockedKeyCell) -> Vec<Vec<u8>> {
  locked_li.borrow().clone()
}
