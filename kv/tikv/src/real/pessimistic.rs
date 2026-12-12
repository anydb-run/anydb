//! Batched pessimistic locking fanned out across regions.
//!
//! Every region of one request is locked by its own task, so the wall-clock
//! cost is the slowest region RPC rather than the sum of all of them. The
//! primary region alone carries the first-lock flag, and a failed region either
//! regroups the remaining keys or aborts every task and rolls back the keys
//! already locked. Spawning never falls back to a serial loop.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::sched::OLTP_GROUP;
use anydb_kv_proto::{kvrpcpb, tikvpb};
use hio::try_spawn_local_in;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  TXN_PROTOCOL_VERSION, TiKvClient,
  route::{KvRoute, pick_pessimistic_lock, with_source},
  step_regroup,
};
use crate::{
  backend::{ForceLockResult, PessimisticReq, PessimisticResp},
  error::{KvError, KvResult},
  join::JoinGuard,
  lock::ResolvedLockCache,
  region::RegionMeta,
  txn::ReadMode,
};

/// Scalar request fields one region task needs; the key list stays per region.
#[derive(Clone)]
struct RegionLockCfg {
  /// Primary key, already packed for the physical keyspace.
  primary: Vec<u8>,
  /// Transaction start timestamp.
  start_ts: u64,
  /// Lock lease in milliseconds.
  lock_ttl: u64,
  /// `for_update_ts` to attach.
  for_update_ts: u64,
  /// Server-side wait budget; `-1` means `NOWAIT`.
  wait_timeout: i64,
  /// Return the current value through `LockedWithConflict`.
  return_value: bool,
  /// Whether this is the first lock of the transaction.
  first_lock: bool,
  /// Whether the request acquires a shared lock instead of an exclusive one.
  is_shared: bool,
  /// Remaining statement budget.
  budget: TimeoutBudget,
  /// Metrics label of the request source.
  request_source: Option<LocalHipStr<'static>>,
}

impl RegionLockCfg {
  /// Extracts the scalar fields of `req` and packs the primary key once.
  fn new(req: &PessimisticReq, primary: Vec<u8>) -> Self {
    Self {
      primary,
      start_ts: req.start_ts,
      lock_ttl: req.lock_ttl,
      for_update_ts: req.for_update_ts,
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
  /// Logical keys this region locked.
  logical_li: Vec<Vec<u8>>,
}

/// Failure of one region task.
enum RegionLockError {
  /// A stale region split or merge; the caller regroups the remaining keys.
  Regroup(KvError),
  /// Any other failure aborts the whole request.
  Fatal(KvError),
}

impl TiKvClient {
  /// Locks every key of one region and returns the observed values.
  async fn pessimistic_region(
    &self,
    meta: &RegionMeta,
    key_li: Vec<Vec<u8>>,
    cfg: &RegionLockCfg,
    force_single: bool,
  ) -> Result<RegionLockOutcome, RegionLockError> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let logical_li: Vec<Vec<u8>> = key_li
      .iter()
      .map(|key| self.keyspace.strip_key(key).map(<[u8]>::to_vec))
      .collect::<KvResult<_>>()
      .map_err(RegionLockError::Fatal)?;
    let sent_li = key_li;
    let region_byte_cnt: usize = sent_li.iter().map(Vec::len).sum();
    let lock_op = if cfg.is_shared {
      kvrpcpb::Op::SharedLock as i32
    } else {
      kvrpcpb::Op::PessimisticLock as i32
    };
    let mutation_li: Vec<kvrpcpb::Mutation> = sent_li
      .iter()
      .map(|key| kvrpcpb::Mutation {
        op: lock_op,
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
      check_existence: false,
      lock_only_if_exists: false,
      wake_up_mode: if force_single {
        kvrpcpb::WakeUpMode::WakeUpModeForceLock as i32
      } else {
        kvrpcpb::WakeUpMode::WakeUpModeNormal as i32
      },
    };
    // A blocking lock is resolved through `LockResolver` and the request is
    // re-issued; NOWAIT or unresolvable failures abort keys locked so far.
    let resp: kvrpcpb::PessimisticLockResponse = loop {
      let resp = match self
        .kv_retry(
          KvRoute::new(meta, 0, ReadMode::Leader)
            .regroup()
            .at(sent_li.first().map_or(&[][..], |key| key.as_slice())),
          cfg.budget,
          |ctx| {
            let mut attempt = call.clone();
            let mut context = with_source(ctx, cfg.request_source.as_deref());
            if cfg.is_shared {
              context.txn_protocol_version = TXN_PROTOCOL_VERSION;
            }
            attempt.context = Some(context);
            tikvpb::batch_req::Cmd::PessimisticLock(attempt)
          },
          pick_pessimistic_lock,
          &lock_cache,
        )
        .await
      {
        Ok(resp) => resp,
        Err(err @ KvError::RegionError(_)) => return Err(RegionLockError::Regroup(err)),
        Err(err) => return Err(RegionLockError::Fatal(err)),
      };
      if let Some(error) = resp.region_error {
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
            self
              .resolve_locked(&lock_cache, &lock, cfg.budget, Instant::now())
              .await
              .map_err(RegionLockError::Fatal)?;
            continue;
          }
          other => return Err(RegionLockError::Fatal(other)),
        }
      }
      break resp;
    };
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
      logical_li,
    })
  }

  pub(super) async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let primary = self.keyspace.pack_key(&req.primary);
    let force_single = req.force_single && physical_li.len() == 1;
    let cfg = RegionLockCfg::new(&req, primary);
    let mut val_map: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::with_capacity(physical_li.len());
    let mut force_li = Vec::new();
    let mut locked_li: Vec<Vec<u8>> = Vec::new();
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
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      // A single region keeps the direct call: no task, no scheduling.
      if group.len() == 1 {
        for (_, (meta, key_li)) in group {
          match self
            .pessimistic_region(&meta, key_li, &cfg, force_single)
            .await
          {
            Ok(outcome) => apply_region(
              outcome,
              &mut val_map,
              &mut force_li,
              &mut locked_li,
              &mut done_set,
            ),
            Err(RegionLockError::Regroup(err)) => {
              if step_regroup(err, &mut regrouped).is_ok() {
                continue 'regroup;
              }
              return Err(
                self
                  .abort_lock(
                    KvError::RegionError("pessimistic lock region error"),
                    &locked_li,
                    req.start_ts,
                    req.for_update_ts,
                  )
                  .await,
              );
            }
            Err(RegionLockError::Fatal(err)) => {
              return Err(
                self
                  .abort_lock(err, &locked_li, req.start_ts, req.for_update_ts)
                  .await,
              );
            }
          }
        }
        break;
      }
      let mut handle_li = JoinGuard::new();
      for (_, (meta, key_li)) in group {
        let client = self.clone();
        let task_cfg = cfg.clone();
        let meta_rc = Rc::new(meta);
        let handle = match try_spawn_local_in(OLTP_GROUP, async move {
          client
            .pessimistic_region(&meta_rc, key_li, &task_cfg, force_single)
            .await
        }) {
          Ok(handle) => handle,
          Err(_) => {
            return Err(
              self
                .abort_lock(
                  KvError::RegionError("pessimistic lock task spawn failed"),
                  &locked_li,
                  req.start_ts,
                  req.for_update_ts,
                )
                .await,
            );
          }
        };
        handle_li.push(handle);
      }
      // Join every task even after a failure: a sibling may already hold locks
      // that `abort_lock` has to release, and dropping the guard discards tasks
      // whose RPCs are still in flight.
      let mut fatal = None;
      let mut regroup_err = None;
      while let Some(joined) = handle_li.join_next().await {
        match joined {
          Ok(Ok(outcome)) => {
            apply_region(
              outcome,
              &mut val_map,
              &mut force_li,
              &mut locked_li,
              &mut done_set,
            );
          }
          Ok(Err(RegionLockError::Regroup(err))) => {
            regroup_err.get_or_insert(err);
          }
          Ok(Err(RegionLockError::Fatal(err))) => {
            fatal.get_or_insert(err);
          }
          Err(_) => {
            fatal.get_or_insert(KvError::RegionError("pessimistic lock task failed"));
          }
        }
      }
      if let Some(err) = fatal {
        return Err(
          self
            .abort_lock(err, &locked_li, req.start_ts, req.for_update_ts)
            .await,
        );
      }
      if let Some(err) = regroup_err {
        if step_regroup(err, &mut regrouped).is_ok() {
          continue 'regroup;
        }
        return Err(
          self
            .abort_lock(
              KvError::RegionError("pessimistic lock region error"),
              &locked_li,
              req.start_ts,
              req.for_update_ts,
            )
            .await,
        );
      }
      break;
    }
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
}

/// Merges one region's locks into the request-wide accumulators.
fn apply_region(
  outcome: RegionLockOutcome,
  val_map: &mut KeyValueMap,
  force_li: &mut Vec<ForceLockResult>,
  locked_li: &mut Vec<Vec<u8>>,
  done_set: &mut HashSet<Vec<u8>>,
) {
  for (phys, value) in outcome.value_li {
    val_map.insert(phys, value);
  }
  force_li.extend(outcome.force_li);
  locked_li.extend(outcome.logical_li);
  done_set.extend(outcome.physical_li);
}
