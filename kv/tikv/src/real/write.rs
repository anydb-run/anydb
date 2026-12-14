//! Transactional writes: prewrite, commit, rollback and pipelined flushing.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_grpc::sched::OLTP_GROUP;
use anydb_kv_proto::{kvrpcpb, tikvpb};
use hio::try_spawn_local_in;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  TiKvClient,
  retry::{PrewriteRegionOutcome, PrewriteShared, combined_min_commit_ts},
  retry_mode::RequestRound,
  route::{KvRoute, pick_batch_rollback, pick_flush, pick_pessimistic_rollback, pick_resolve_lock},
  step_regroup,
};
use crate::{
  backend::{FlushReq, PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq},
  error::{KvError, KvResult},
  join::JoinGuard,
  lock::ResolvedLockCache,
  region::RegionMeta,
  txn::{MutationEntry, ReadMode},
};

/// Scalar fields shared by every region task of one flush.
#[derive(Clone)]
struct FlushCfg {
  primary: Vec<u8>,
  start_ts: u64,
  min_commit_ts: u64,
  generation: u64,
  lock_ttl: u64,
}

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
    let shared = Rc::new(PrewriteShared {
      action_map,
      constraint_map,
      secondary_li,
      primary,
      default_action,
      has_assertion,
      req,
    });
    let mut regrouped = 0_u32;
    loop {
      // Regroup the mutations on every round: a split between attempts would
      // otherwise replay a stale per-region batch forever.
      let group = self
        .group_mutation_packed(&shared.req.mutation_li, &physical_li)
        .await?;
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
        let mut handle_li = JoinGuard::new();
        for (_, (meta, mutation_li)) in group {
          let client = self.clone();
          let shared_ref = Rc::clone(&shared);
          let spawn_meta = Rc::clone(&meta);
          let mutation_rc = Rc::new(mutation_li);
          let spawn_mutation = Rc::clone(&mutation_rc);
          // A missing executor slot is a hard failure: silently serialising
          // this region would hide the broken fan-out and lose the latency
          // win, so the whole transaction aborts instead.
          let handle = try_spawn_local_in(OLTP_GROUP, async move {
            client
              .prewrite_region(
                &spawn_meta,
                Rc::unwrap_or_clone(spawn_mutation),
                &shared_ref,
                false,
              )
              .await
          })
          .map_err(|_| KvError::RegionError("prewrite task spawn failed"))?;
          // Drop the local reference so the task's `Rc` is the only strong
          // reference and unwraps without cloning.
          drop(mutation_rc);
          handle_li.push(handle);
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
      }
      let Some(error) = failure else {
        out.min_commit_ts = combined_min_commit_ts(&resp_min_li, shared.req.use_async_commit);
        return Ok(out);
      };
      if self.should_retry_prewrite(&out, &error, &mut regrouped) {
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
      let group = self.group_by_region(remaining).await?;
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
      let group = self.group_by_region(remaining).await?;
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
      let group = self.group_by_region(remaining).await?;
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
    let primary = self.keyspace.pack_key(&req.primary);
    let cfg = FlushCfg {
      primary,
      start_ts: req.start_ts,
      min_commit_ts: req.min_commit_ts,
      generation: req.generation,
      lock_ttl: req.lock_ttl,
    };
    let budget = req.budget;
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
      let group = self
        .group_mutation_packed(&remaining, &remaining_phys_li)
        .await?;
      if group.len() <= 1 {
        for (_, (meta, mutation_li)) in group {
          let sent_li: Vec<Vec<u8>> = mutation_li.iter().map(|m| m.key.clone()).collect();
          match self.flush_region(&meta, mutation_li, &cfg, budget).await {
            Ok(()) => {
              done_set.extend(sent_li);
            }
            Err(error) => {
              step_regroup(error, &mut regrouped)?;
              continue 'regroup;
            }
          }
        }
        return Ok(());
      }
      let mut handle_li = JoinGuard::new();
      for (_, (meta, mutation_li)) in group {
        let sent_li: Vec<Vec<u8>> = mutation_li.iter().map(|m| m.key.clone()).collect();
        let client = self.clone();
        let task_cfg = cfg.clone();
        let task_meta = Rc::clone(&meta);
        let handle = match try_spawn_local_in(OLTP_GROUP, async move {
          let result = client
            .flush_region(&task_meta, mutation_li, &task_cfg, budget)
            .await;
          (sent_li, result)
        }) {
          Ok(handle) => handle,
          Err(_) => return Err(KvError::RegionError("flush task spawn failed")),
        };
        handle_li.push(handle);
      }
      let mut failure = None;
      while let Some(joined) = handle_li.join_next().await {
        match joined {
          Ok((sent_li, Ok(()))) => {
            done_set.extend(sent_li);
          }
          Ok((_, Err(error))) => {
            failure.get_or_insert(error);
          }
          Err(_) => {
            failure.get_or_insert(KvError::RegionError("flush task failed"));
          }
        }
      }
      if let Some(error) = failure {
        step_regroup(error, &mut regrouped)?;
        continue 'regroup;
      }
      return Ok(());
    }
  }

  /// Flushes one region's mutation list, resolving a blocking lock in place.
  async fn flush_region(
    &self,
    meta: &RegionMeta,
    mutation_li: Vec<kvrpcpb::Mutation>,
    cfg: &FlushCfg,
    budget: anydb_base::TimeoutBudget,
  ) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let call = kvrpcpb::FlushRequest {
      context: None,
      mutation_li,
      primary_key: cfg.primary.clone(),
      start_ts: cfg.start_ts,
      min_commit_ts: cfg.min_commit_ts,
      generation: cfg.generation,
      lock_ttl: cfg.lock_ttl,
      assertion_level: 0,
    };
    let retry_key = call
      .mutation_li
      .first()
      .map_or(&[][..], |mutation| mutation.key.as_slice());
    let mut round = RequestRound::new(budget, self.abort());
    loop {
      let resp: kvrpcpb::FlushResponse = self
        .kv_retry(
          KvRoute::new(meta, 0, ReadMode::Leader)
            .regroup()
            .at(retry_key),
          budget,
          |ctx| {
            let mut attempt = call.clone();
            attempt.context = Some(ctx);
            tikvpb::batch_req::Cmd::Flush(attempt)
          },
          pick_flush,
          &lock_cache,
        )
        .await?;
      if let Some(error) = resp.region_error {
        return Err(self.region_error(meta, error));
      }
      match resp.error_li.into_iter().next() {
        Some(error) => match Self::key_error(error) {
          // A pipelined flush hitting a secondary lock must resolve it and
          // reissue instead of failing the whole transaction.
          KvError::KeyLocked(locked) => {
            let lock = *locked;
            self
              .resolve_locked(&lock_cache, &lock, budget, Instant::now())
              .await?;
            if !round.advance() {
              return Err(KvError::KeyLocked(Box::new(lock)));
            }
            round.pause().await?;
          }
          other => return Err(other),
        },
        None => return Ok(()),
      }
    }
  }
}
