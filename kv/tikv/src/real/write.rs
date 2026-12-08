//! Transactional writes: prewrite, commit, rollback, pessimistic locks and
//! pipelined flushing.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_grpc::sched::OLTP_GROUP;
use anydb_kv_proto::{kvrpcpb, tikvpb};
use hio::try_spawn_local_in;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  REGION_REGROUP_MAX, TXN_PROTOCOL_VERSION, TiKvClient,
  retry::{
    PrewriteRegionOutcome, PrewriteShared, combined_min_commit_ts, prewrite_protocol_version,
  },
  route::{
    KvRoute, pick_batch_rollback, pick_flush, pick_pessimistic_lock, pick_pessimistic_rollback,
    pick_resolve_lock, with_source,
  },
  step_regroup,
};
use crate::{
  backend::{
    FlushReq, ForceLockResult, PessimisticReq, PessimisticResp, PrewriteReq, PrewriteResp,
    ResolveLockReq, RollbackReq,
  },
  error::{KvError, KvResult},
  join::JoinGuard,
  lock::ResolvedLockCache,
  region::RegionMeta,
  txn::{MutationEntry, ReadMode},
};

impl TiKvClient {
  pub(super) async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let physical_li: Vec<Vec<u8>> = req
      .mutation_li
      .iter()
      .map(|entry| self.keyspace.pack_key(&entry.key))
      .collect();
    let secondary_li: Vec<Vec<u8>> = req
      .secondary_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let primary = self.keyspace.pack_key(&req.primary);
    // Per-mutation actions: locked rows carry `DoPessimisticCheck` explicitly from
    // `TiKvTxn::commit`, while unlocked rows default to skipping pessimistic check.
    let default_action = kvrpcpb::PessimisticAction::SkipPessimisticCheck as i32;
    let mut action_map: HashMap<Vec<u8>, i32> = HashMap::new();
    let mut constraint_map: HashMap<Vec<u8>, u64> = HashMap::new();
    let mut has_assertion = false;
    for (entry, key) in req.mutation_li.iter().zip(&physical_li) {
      if let Some(action) = entry.pessimistic_action {
        action_map.insert(key.clone(), action as i32);
      }
      if let Some(ts) = entry.for_update_ts_constraint {
        constraint_map.insert(key.clone(), ts);
      }
      has_assertion |= entry.assertion.is_some();
    }
    let txn_protocol_version = prewrite_protocol_version(&req.mutation_li);
    let shared = Rc::new(PrewriteShared {
      action_map,
      constraint_map,
      secondary_li,
      primary,
      default_action,
      has_assertion,
      txn_protocol_version,
      req,
    });
    let mut regrouped = 0_u32;
    loop {
      // Regroup the mutations on every round: a split between attempts would
      // otherwise replay a stale per-region batch forever.
      self.warm_key_li(&physical_li).await?;
      let group = self.group_mutation_packed(&shared.req.mutation_li, &physical_li)?;
      // Multi-region batches (including splits discovered after regrouping)
      // must use 2PC rather than trying 1PC on only one sub-region.
      let try_one_pc = shared.req.try_one_pc && group.len() == 1;
      let mut out = PrewriteResp::default();
      let mut resp_min_li = Vec::with_capacity(group.len());
      let mut failure = None;
      if group.len() <= 1 {
        for (_, (meta, mutation_li)) in group {
          match self
            .prewrite_region(&meta, mutation_li, &shared, try_one_pc)
            .await
          {
            Ok(PrewriteRegionOutcome::Done {
              min_commit_ts,
              one_pc_commit_ts,
            }) => {
              resp_min_li.push(min_commit_ts);
              if one_pc_commit_ts != 0 {
                out.one_pc_commit_ts = one_pc_commit_ts;
              }
              out.region_cnt += 1;
            }
            Ok(PrewriteRegionOutcome::AlreadyCommitted(commit_ts)) => {
              out.already_committed_ts = commit_ts;
              return Ok(out);
            }
            Err(error) => {
              failure = Some(error);
              break;
            }
          }
        }
      } else {
        type RegionMutationEntry = (Rc<RegionMeta>, Rc<Vec<kvrpcpb::Mutation>>);
        let mut handle_li = JoinGuard::new();
        let mut seq_fallback: Option<Vec<RegionMutationEntry>> = None;
        for (_, (meta, mutation_li)) in group {
          if let Some(rem) = seq_fallback.as_mut() {
            rem.push((meta, Rc::new(mutation_li)));
            continue;
          }
          let client = self.clone();
          let shared_ref = Rc::clone(&shared);
          let spawn_meta = Rc::clone(&meta);
          let mutation_rc = Rc::new(mutation_li);
          let spawn_mutation = Rc::clone(&mutation_rc);
          match try_spawn_local_in(OLTP_GROUP, async move {
            client
              .prewrite_region(
                &spawn_meta,
                unwrap_or_clone_mutation(spawn_mutation),
                &shared_ref,
                false,
              )
              .await
          }) {
            Ok(handle) => {
              // Drop the local reference so the task's `Rc` is the only strong
              // reference and unwraps without cloning.
              drop(mutation_rc);
              handle_li.push(handle);
            }
            Err(_) => {
              seq_fallback = Some(vec![(meta, mutation_rc)]);
            }
          }
        }
        // A 1PC region may report `AlreadyCommitted` while siblings are still
        // pending; the guard aborts them when this function returns early.
        while let Some(joined) = handle_li.join_next().await {
          match joined {
            Ok(Ok(PrewriteRegionOutcome::Done {
              min_commit_ts,
              one_pc_commit_ts,
            })) => {
              resp_min_li.push(min_commit_ts);
              if one_pc_commit_ts != 0 {
                out.one_pc_commit_ts = one_pc_commit_ts;
              }
              out.region_cnt += 1;
            }
            Ok(Ok(PrewriteRegionOutcome::AlreadyCommitted(commit_ts))) => {
              out.already_committed_ts = commit_ts;
              return Ok(out);
            }
            Ok(Err(error)) if failure.is_none() => failure = Some(error),
            Ok(Err(_)) => {}
            Err(_) if failure.is_none() => {
              failure = Some(KvError::RegionError("prewrite task failed"));
            }
            Err(_) => {}
          }
        }
        if let Some(rem_li) = seq_fallback {
          for (meta, mutation_li) in rem_li {
            if failure.is_some() {
              break;
            }
            match self
              .prewrite_region(&meta, unwrap_or_clone_mutation(mutation_li), &shared, false)
              .await
            {
              Ok(PrewriteRegionOutcome::Done {
                min_commit_ts,
                one_pc_commit_ts,
              }) => {
                resp_min_li.push(min_commit_ts);
                if one_pc_commit_ts != 0 {
                  out.one_pc_commit_ts = one_pc_commit_ts;
                }
                out.region_cnt += 1;
              }
              Ok(PrewriteRegionOutcome::AlreadyCommitted(commit_ts)) => {
                out.already_committed_ts = commit_ts;
                return Ok(out);
              }
              Err(error) => failure = Some(error),
            }
          }
        }
      }
      let Some(error) = failure else {
        out.min_commit_ts = combined_min_commit_ts(&resp_min_li, shared.req.use_async_commit);
        return Ok(out);
      };
      // A one-phase region may already have committed, so regrouping would
      // replay an outcome that is no longer atomic; only a plain region error
      // before any 1PC commit is safe to retry.
      if matches!(error, KvError::RegionError(_))
        && out.one_pc_commit_ts == 0
        && regrouped < REGION_REGROUP_MAX
      {
        regrouped = regrouped.saturating_add(1);
        continue;
      }
      return Err(error);
    }
  }

  pub(super) async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(());
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let call = kvrpcpb::BatchRollbackRequest {
          context: None,
          start_version: req.start_ts,
          key_li,
          is_txn_file: false,
        };
        let retry_key = call.key_li.first().map_or(&[][..], |key| key.as_slice());
        let resp: kvrpcpb::BatchRollbackResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader)
              .cleanup()
              .regroup()
              .at(retry_key),
            req.budget,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(ctx);
              tikvpb::batch_req::Cmd::BatchRollback(attempt)
            },
            pick_batch_rollback,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          return Err(Self::key_error(error));
        }
        done_set.extend(sent_li);
      }
      return Ok(());
    }
  }

  pub(super) async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let primary = self.keyspace.pack_key(&req.primary);
    let force_single = req.force_single && physical_li.len() == 1;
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
      for (_, (meta, key_li)) in group {
        let logical_li: Vec<Vec<u8>> = key_li
          .iter()
          .map(|key| self.keyspace.strip_key(key).map(<[u8]>::to_vec))
          .collect::<KvResult<_>>()?;
        let sent_li = key_li.clone();
        let region_byte_cnt: usize = key_li.iter().map(Vec::len).sum();
        let lock_op = if req.is_shared {
          kvrpcpb::Op::SharedLock as i32
        } else {
          kvrpcpb::Op::PessimisticLock as i32
        };
        let mutation_li: Vec<kvrpcpb::Mutation> = key_li
          .iter()
          .map(|key| kvrpcpb::Mutation {
            op: lock_op,
            key: key.clone(),
            value: Vec::new(),
            assertion: 0,
          })
          .collect();
        // Deadlock detection is only primed by the request that owns the
        // primary; sending `is_first_lock` on every region of a multi-region
        // batch disables it for the later regions.
        let is_first_lock = req.first_lock && key_li.contains(&primary);
        let call = kvrpcpb::PessimisticLockRequest {
          context: None,
          mutation_li,
          primary_lock: primary.clone(),
          start_version: req.start_ts,
          lock_ttl: req.lock_ttl,
          for_update_ts: req.for_update_ts,
          is_first_lock,
          wait_timeout: req.wait_timeout,
          return_value: req.return_value,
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
              KvRoute::new(&meta, 0, ReadMode::Leader)
                .regroup()
                .at(key_li.first().map_or(&[][..], |key| key.as_slice())),
              req.budget,
              |ctx| {
                let mut attempt = call.clone();
                let mut context = with_source(ctx, req.request_source.as_deref());
                if req.is_shared {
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
            Err(err @ KvError::RegionError(_)) => {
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
            Err(err) => {
              return Err(
                self
                  .abort_lock(err, &locked_li, req.start_ts, req.for_update_ts)
                  .await,
              );
            }
          };
          if let Some(error) = resp.region_error {
            let mapped = self.region_error(&meta, error);
            if matches!(mapped, KvError::RegionError(_)) && regrouped < REGION_REGROUP_MAX {
              regrouped = regrouped.saturating_add(1);
              continue 'regroup;
            }
            return Err(
              self
                .abort_lock(mapped, &locked_li, req.start_ts, req.for_update_ts)
                .await,
            );
          }
          if let Some(error) = resp.error_li.first().cloned() {
            match Self::key_error(error) {
              KvError::KeyLocked(lock) => {
                if req.wait_timeout < 0 {
                  return Err(
                    self
                      .abort_lock(
                        KvError::KeyLocked(lock),
                        &locked_li,
                        req.start_ts,
                        req.for_update_ts,
                      )
                      .await,
                  );
                }
                if let Err(err) = self
                  .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                  .await
                {
                  return Err(
                    self
                      .abort_lock(err, &locked_li, req.start_ts, req.for_update_ts)
                      .await,
                  );
                }
                continue;
              }
              other => {
                return Err(
                  self
                    .abort_lock(other, &locked_li, req.start_ts, req.for_update_ts)
                    .await,
                );
              }
            }
          }
          break resp;
        };
        let mut failed = false;
        let not_found_li = resp.not_found_li;
        let raw_val_li = resp.value_li;
        let no_result = resp.result_li.is_empty();
        if !no_result && resp.result_li.len() != sent_li.len() {
          return Err(
            self
              .abort_lock(
                KvError::RegionError("pessimistic lock result length mismatch"),
                &locked_li,
                req.start_ts,
                req.for_update_ts,
              )
              .await,
          );
        }
        for (index, result) in resp.result_li.into_iter().enumerate() {
          let phys = sent_li[index].clone();
          let key = logical_li[index].clone();
          let is_missing = not_found_li
            .get(index)
            .copied()
            .unwrap_or(!result.existence);
          let Ok(kind) = kvrpcpb::PessimisticLockKeyResultType::try_from(result.r#type) else {
            return Err(
              self
                .abort_lock(
                  KvError::RegionError("unknown pessimistic lock key result type"),
                  &locked_li,
                  req.start_ts,
                  req.for_update_ts,
                )
                .await,
            );
          };
          match kind {
            kvrpcpb::PessimisticLockKeyResultType::LockResultFailed => {
              failed = true;
              break;
            }
            kvrpcpb::PessimisticLockKeyResultType::LockResultLockedWithConflict => {
              force_li.push(ForceLockResult {
                key,
                value: (!is_missing).then_some(result.value),
                conflict_ts: result.locked_with_conflict_ts,
              });
            }
            kvrpcpb::PessimisticLockKeyResultType::LockResultNormal => {
              val_map.insert(phys, (!is_missing).then_some(result.value));
            }
          }
        }
        if failed {
          return Err(
            self
              .abort_lock(
                KvError::Conflict,
                &locked_li,
                req.start_ts,
                req.for_update_ts,
              )
              .await,
          );
        }
        self.record_write_byte(req.request_source.as_deref(), region_byte_cnt);
        self.record_write(
          req.request_source.as_deref(),
          resp.exec_detail_v2.as_deref(),
        );
        if no_result {
          if !raw_val_li.is_empty() && raw_val_li.len() != sent_li.len() {
            return Err(
              self
                .abort_lock(
                  KvError::RegionError("pessimistic lock value length mismatch"),
                  &locked_li,
                  req.start_ts,
                  req.for_update_ts,
                )
                .await,
            );
          }
          for (index, phys) in sent_li.iter().enumerate() {
            let value = raw_val_li.get(index).cloned().unwrap_or_default();
            let is_missing = not_found_li.get(index).copied().unwrap_or(value.is_empty());
            val_map.insert(phys.clone(), (!is_missing).then_some(value));
          }
        }
        locked_li.extend(logical_li);
        done_set.extend(sent_li);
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

  pub(super) async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(());
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let call = kvrpcpb::PessimisticRollbackRequest {
          context: None,
          start_version: req.start_ts,
          for_update_ts: req.for_update_ts,
          key_li,
        };
        let retry_key = call.key_li.first().map_or(&[][..], |key| key.as_slice());
        let resp: kvrpcpb::PessimisticRollbackResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader)
              .cleanup()
              .regroup()
              .at(retry_key),
            req.budget,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(ctx);
              tikvpb::batch_req::Cmd::PessimisticRollback(attempt)
            },
            pick_pessimistic_rollback,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error_li.into_iter().next() {
          return Err(Self::key_error(error));
        }
        done_set.extend(sent_li);
      }
      return Ok(());
    }
  }

  pub(super) async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let lite = !req.key_li.is_empty();
    let mut physical_li = req.key_li.clone();
    if !lite {
      // A large transaction is resolved through the region that owns its
      // primary with `txn_info_li` instead of a per-key list, but the blocking
      // key's region must still be resolved explicitly: TiKV write RPCs never
      // bypass a lock from `Context.resolved_lock_li`, so a secondary lock in
      // another region would otherwise be retried forever.
      physical_li.push(req.primary.clone());
      if req.blocking_key != req.primary && !physical_li.contains(&req.blocking_key) {
        physical_li.push(req.blocking_key.clone());
      }
    }
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(());
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let resolve_primary = !lite && key_li.contains(&req.primary);
        let call = kvrpcpb::ResolveLockRequest {
          context: None,
          start_version: req.start_ts,
          commit_version: req.commit_ts,
          txn_info_li: if resolve_primary {
            vec![kvrpcpb::TxnInfo {
              txn: req.start_ts,
              status: req.commit_ts,
              is_txn_file: false,
            }]
          } else {
            Vec::new()
          },
          key_li: if resolve_primary { Vec::new() } else { key_li },
          is_txn_file: false,
        };
        let resp: kvrpcpb::ResolveLockResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader)
              .cleanup()
              .regroup()
              .at(
                call
                  .key_li
                  .first()
                  .map_or(req.primary.as_slice(), |key| key.as_slice()),
              ),
            req.budget,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(ctx);
              tikvpb::batch_req::Cmd::ResolveLock(attempt)
            },
            pick_resolve_lock,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(error) => {
            step_regroup(error, &mut regrouped)?;
            continue 'regroup;
          }
        };
        if let Some(error) = resp.region_error {
          step_regroup(self.region_error(&meta, error), &mut regrouped)?;
          continue 'regroup;
        }
        if let Some(error) = resp.error {
          return Err(Self::key_error(error));
        }
        done_set.extend(sent_li);
      }
      return Ok(());
    }
  }

  pub(super) async fn flush(&self, req: FlushReq) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let primary = self.keyspace.pack_key(&req.primary);
    let packed_li: Vec<(Vec<u8>, &MutationEntry)> = req
      .mutation_li
      .iter()
      .map(|entry| (self.keyspace.pack_key(&entry.key), entry))
      .collect();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(packed_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let mut remaining = Vec::new();
      let mut remaining_phys_li = Vec::new();
      for (phys, entry) in &packed_li {
        if !done_set.contains(phys) {
          remaining.push((*entry).clone());
          remaining_phys_li.push(phys.clone());
        }
      }
      if remaining.is_empty() {
        return Ok(());
      }
      self.warm_key_li(&remaining_phys_li).await?;
      let group = self.group_mutation(&remaining)?;
      for (_, (meta, mutation_li)) in group {
        let sent_li: Vec<Vec<u8>> = mutation_li.iter().map(|m| m.key.clone()).collect();
        let call = kvrpcpb::FlushRequest {
          context: None,
          mutation_li,
          primary_key: primary.clone(),
          start_ts: req.start_ts,
          min_commit_ts: req.min_commit_ts,
          generation: req.generation,
          lock_ttl: req.lock_ttl,
          assertion_level: 0,
        };
        let retry_key = call
          .mutation_li
          .first()
          .map_or(&[][..], |mutation| mutation.key.as_slice());
        loop {
          let resp: kvrpcpb::FlushResponse = match self
            .kv_retry(
              KvRoute::new(&meta, 0, ReadMode::Leader)
                .regroup()
                .at(retry_key),
              req.budget,
              |ctx| {
                let mut attempt = call.clone();
                attempt.context = Some(ctx);
                tikvpb::batch_req::Cmd::Flush(attempt)
              },
              pick_flush,
              &lock_cache,
            )
            .await
          {
            Ok(resp) => resp,
            Err(error) => {
              step_regroup(error, &mut regrouped)?;
              continue 'regroup;
            }
          };
          if let Some(error) = resp.region_error {
            step_regroup(self.region_error(&meta, error), &mut regrouped)?;
            continue 'regroup;
          }
          match resp.error_li.into_iter().next() {
            Some(error) => match Self::key_error(error) {
              // A pipelined flush hitting a secondary lock must resolve it and
              // reissue instead of failing the whole transaction.
              KvError::KeyLocked(lock) => {
                self
                  .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                  .await?;
                continue;
              }
              other => return Err(other),
            },
            None => break,
          }
        }
        done_set.extend(sent_li);
      }
      return Ok(());
    }
  }
}

/// Unwraps a shared mutation list, cloning only when the `Rc` is still shared.
fn unwrap_or_clone_mutation(rc: Rc<Vec<kvrpcpb::Mutation>>) -> Vec<kvrpcpb::Mutation> {
  Rc::try_unwrap(rc).unwrap_or_else(|shared| (*shared).clone())
}
