//! Transactional writes: prewrite, commit, rollback and pipelined flushing.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{kvrpcpb, tikvpb};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  TiKvClient,
  fanout::{
    FanoutLabel, map_fanout_err, mutation_byte_cnt, remaining_mutation_li, run_key_regroup,
    should_drain_err, take_sent_li,
  },
  retry::{PrewriteRegionOutcome, PrewriteShared, WriteRegionError, combined_min_commit_ts},
  retry_mode::RequestRound,
  route::{
    KvRoute, pick_batch_rollback, pick_flush, pick_pessimistic_rollback, pick_prewrite,
    pick_resolve_lock, with_source,
  },
  step_regroup,
};
use crate::{
  backend::{FlushReq, PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq, boxed_fut},
  error::{KvError, KvResult},
  join::FanoutStep,
  lock::ResolvedLockCache,
  region::RegionMeta,
  txn::{MutOp, MutationEntry, ReadMode},
};

const PREWRITE_LABEL: FanoutLabel = FanoutLabel {
  spawn_msg: "prewrite task spawn failed",
  task_msg: "prewrite task failed",
};

const ROLLBACK_LABEL: FanoutLabel = FanoutLabel {
  spawn_msg: "rollback task spawn failed",
  task_msg: "rollback task failed",
};

const PESSIMISTIC_ROLLBACK_LABEL: FanoutLabel = FanoutLabel {
  spawn_msg: "pessimistic rollback task spawn failed",
  task_msg: "pessimistic rollback task failed",
};

const FLUSH_LABEL: FanoutLabel = FanoutLabel {
  spawn_msg: "flush task spawn failed",
  task_msg: "flush task failed",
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
  /// Prewrites a single mutation without allocating grouping maps, done sets or `Rc`.
  async fn prewrite_one(&self, req: &PrewriteReq, entry: &MutationEntry) -> KvResult<PrewriteResp> {
    let key = self.keyspace.pack_key(&entry.key);
    let primary = if req.primary == entry.key {
      key.clone()
    } else {
      self.keyspace.pack_key(&req.primary)
    };
    let pessimistic_action = entry
      .pessimistic_action
      .map_or(kvrpcpb::PessimisticAction::SkipPessimisticCheck as i32, |action| action as i32);
    let for_update_ts_constraint_li =
      entry.for_update_ts_constraint.map_or_else(Vec::new, |ts| {
        vec![kvrpcpb::ForUpdateTsConstraint {
          index: 0,
          expected_for_update_ts: ts,
        }]
      });
    let assertion_level = if entry.assertion.is_some() {
      kvrpcpb::AssertionLevel::Fast as i32
    } else {
      kvrpcpb::AssertionLevel::Off as i32
    };
    let mutation = kvrpcpb::Mutation {
      op: match entry.op {
        MutOp::Put => kvrpcpb::Op::Put as i32,
        MutOp::Delete => kvrpcpb::Op::Del as i32,
        MutOp::Lock => kvrpcpb::Op::Lock as i32,
        MutOp::SharedLock => kvrpcpb::Op::SharedLock as i32,
      },
      key: key.clone(),
      value: entry.value.clone(),
      assertion: entry.assertion.map_or(0, |assertion| assertion as i32),
    };
    let region_byte_cnt = key.len().saturating_add(entry.value.len());
    let mut regrouped = 0_u32;
    let out = PrewriteResp::default();
    'regroup: loop {
      let meta = self.region_for_async_with(&key, req.budget).await?;
      let secondary_li = if !req.secondary_li.is_empty() && meta.contains(&primary) {
        req
          .secondary_li
          .iter()
          .map(|sec| self.keyspace.pack_key(sec))
          .collect()
      } else {
        Vec::new()
      };
      let call = kvrpcpb::PrewriteRequest {
        context: None,
        mutation_li: vec![mutation.clone()],
        primary_lock: primary.clone(),
        start_version: req.start_ts,
        lock_ttl: req.lock_ttl,
        skip_constraint_check: false,
        pessimistic_action_li: vec![pessimistic_action],
        txn_size: req.txn_size,
        for_update_ts: req.for_update_ts,
        min_commit_ts: req.min_commit_ts,
        use_async_commit: req.use_async_commit,
        secondary_li,
        try_one_pc: req.try_one_pc,
        max_commit_ts: req.max_commit_ts,
        assertion_level,
        for_update_ts_constraint_li: for_update_ts_constraint_li.clone(),
      };
      let lock_cache = RefCell::new(ResolvedLockCache::new());
      let mut round = RequestRound::new(req.budget, self.abort());
      loop {
        let resp: kvrpcpb::PrewriteResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader).regroup().at(&key),
            req.budget,
            |built| {
              let mut attempt = call.clone();
              let mut context = with_source(built, req.request_source.as_deref());
              context.txn_source = req.txn_source;
              attempt.context = Some(context);
              tikvpb::batch_req::Cmd::Prewrite(attempt)
            },
            pick_prewrite,
            &lock_cache,
          )
          .await
        {
          Ok(resp) => resp,
          Err(err) => {
            let error = WriteRegionError::from_kv(err);
            if self.should_retry_prewrite(&out, &error, &mut regrouped) {
              continue 'regroup;
            }
            return Err(error.into_kv());
          }
        };
        if let Some(error) = resp.region_error {
          if error.undetermined_result.is_some() {
            if let Ok(status) = self
              .verify_primary(primary.clone(), req.start_ts, req.budget, req.now)
              .await
              && status.commit_ts != 0
            {
              return Ok(PrewriteResp {
                already_committed_ts: status.commit_ts,
                ..PrewriteResp::default()
              });
            }
            return Err(KvError::Undetermined);
          }
          let error = WriteRegionError::from_kv(self.region_error(&meta, error));
          if self.should_retry_prewrite(&out, &error, &mut regrouped) {
            continue 'regroup;
          }
          return Err(error.into_kv());
        }
        if let Some(error) = resp.error_li.into_iter().next() {
          match Self::key_error(error) {
            KvError::KeyLocked(lock) => {
              let lock = *lock;
              self
                .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
                .await?;
              if !round.advance() {
                return Err(KvError::KeyLocked(Box::new(lock)));
              }
              round.pause().await?;
              continue;
            }
            other => return Err(other),
          }
        }
        self.record_write_byte(req.request_source.as_deref(), region_byte_cnt);
        self.record_write(
          req.request_source.as_deref(),
          resp.exec_detail_v2.as_deref(),
        );
        return Ok(PrewriteResp {
          min_commit_ts: if req.use_async_commit {
            resp.min_commit_ts
          } else {
            0
          },
          one_pc_commit_ts: resp.one_pc_commit_ts,
          already_committed_ts: 0,
          region_cnt: 1,
        });
      }
    }
  }

  pub(super) async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if let [entry] = req.mutation_li.as_slice() {
      return self.prewrite_one(&req, entry).await;
    }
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
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut out = PrewriteResp::default();
    let mut resp_min_li = Vec::new();
    let mut regrouped = 0_u32;
    loop {
      // Regroup only uncommitted mutations on each round: a split between
      // attempts would otherwise replay stale batches or resend succeeded keys.
      let group_li = if done_set.is_empty() {
        self
          .group_mutation_li_with(&shared.req.mutation_li, &physical_li, shared.req.budget)
          .await?
      } else {
        let (remaining, remaining_phys_li) =
          remaining_mutation_li(shared.req.mutation_li.as_slice(), &physical_li, &done_set);
        if remaining.is_empty() {
          out.min_commit_ts = combined_min_commit_ts(&resp_min_li, shared.req.use_async_commit);
          return Ok(out);
        }
        self
          .group_mutation_li_with(&remaining, &remaining_phys_li, shared.req.budget)
          .await?
      };
      // Multi-region batches (including splits discovered after regrouping)
      // must use 2PC rather than trying 1PC on only one sub-region.
      let try_one_pc = shared.req.try_one_pc && done_set.is_empty() && group_li.len() == 1;
      let mut failure: Option<WriteRegionError> = None;
      if group_li.len() <= 1 {
        for (meta, mutation_li) in group_li {
          let sent_li: Vec<Vec<u8>> = mutation_li.iter().map(|m| m.key.clone()).collect();
          match self
            .prewrite_region(&meta, mutation_li, &shared, try_one_pc)
            .await
          {
            Ok(PrewriteRegionOutcome::Done {
              min_commit_ts,
              one_pc_commit_ts,
            }) => {
              done_set.extend(sent_li);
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
        let mut sent_li_li: Vec<Vec<Vec<u8>>> = group_li
          .iter()
          .map(|(_, mutation_li)| mutation_li.iter().map(|m| m.key.clone()).collect())
          .collect();
        let mut already_committed = false;
        self
          .fanout_ctx()
          .run(
            group_li,
            |(_, mutation_li)| mutation_byte_cnt(mutation_li),
            |_, (meta, mutation_li)| {
              let client = self.clone();
              let shared_ref = Rc::clone(&shared);
              async move {
                client
                  .prewrite_region(&meta, mutation_li, &shared_ref, false)
                  .await
              }
            },
            |idx, result| match result {
              Ok(PrewriteRegionOutcome::Done {
                min_commit_ts,
                one_pc_commit_ts,
              }) => {
                done_set.extend(take_sent_li(&mut sent_li_li, idx));
                resp_min_li.push(min_commit_ts);
                if one_pc_commit_ts != 0 {
                  out.one_pc_commit_ts = one_pc_commit_ts;
                }
                out.region_cnt += 1;
                FanoutStep::Continue
              }
              Ok(PrewriteRegionOutcome::AlreadyCommitted(commit_ts)) => {
                out.already_committed_ts = commit_ts;
                already_committed = true;
                FanoutStep::Abort
              }
              Err(error) => {
                let first_regroup = error.is_regroup();
                failure.get_or_insert(error);
                if out.one_pc_commit_ts == 0
                  && first_regroup
                  && failure.as_ref().is_some_and(WriteRegionError::is_regroup)
                  && regrouped < super::REGION_REGROUP_MAX
                {
                  FanoutStep::StopAdmit
                } else {
                  FanoutStep::Abort
                }
              }
            },
          )
          .await
          .map_err(|err| map_fanout_err(err, PREWRITE_LABEL))?;
        if already_committed {
          return Ok(out);
        }
      }
      let Some(error) = failure else {
        out.min_commit_ts = combined_min_commit_ts(&resp_min_li, shared.req.use_async_commit);
        return Ok(out);
      };
      if self.should_retry_prewrite(&out, &error, &mut regrouped) {
        continue;
      }
      return Err(error.into_kv());
    }
  }

  pub(super) async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let start_ts = req.start_ts;
    let budget = req.budget;
    run_key_regroup(self, physical_li, budget, ROLLBACK_LABEL, |meta, key_li| {
      let client = self.clone();
      async move {
        client
          .rollback_region(&meta, key_li, start_ts, budget)
          .await
      }
    })
    .await
  }

  /// Rolls back one region's key batch with `disk_full_allowed` cleanup routing.
  async fn rollback_region(
    &self,
    meta: &RegionMeta,
    key_li: Vec<Vec<u8>>,
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let call = kvrpcpb::BatchRollbackRequest {
      context: None,
      start_version: start_ts,
      key_li,
      is_txn_file: false,
    };
    let retry_key = call.key_li.first().map_or(&[][..], |key| key.as_slice());
    let resp: kvrpcpb::BatchRollbackResponse = self
      .kv_retry(
        KvRoute::new(meta, 0, ReadMode::Leader)
          .cleanup()
          .regroup()
          .at(retry_key),
        budget,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(ctx);
          tikvpb::batch_req::Cmd::BatchRollback(attempt)
        },
        pick_batch_rollback,
        &lock_cache,
      )
      .await?;
    if let Some(error) = resp.region_error {
      return Err(self.region_error(meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
    }
    Ok(())
  }

  pub(super) async fn pessimistic_rollback(&self, mut req: RollbackReq) -> KvResult<()> {
    req.key_li = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    self.pessimistic_rollback_physical(req).await
  }

  /// Rolls back pessimistic locks whose keys are already physical.
  pub(super) async fn pessimistic_rollback_physical(&self, req: RollbackReq) -> KvResult<()> {
    let start_ts = req.start_ts;
    let for_update_ts = req.for_update_ts;
    let budget = req.budget;
    run_key_regroup(
      self,
      req.key_li,
      budget,
      PESSIMISTIC_ROLLBACK_LABEL,
      |meta, key_li| {
        let client = self.clone();
        async move {
          client
            .pessimistic_rollback_region(&meta, key_li, start_ts, for_update_ts, budget)
            .await
        }
      },
    )
    .await
  }

  /// Releases pessimistic locks of one region with `disk_full_allowed` cleanup routing.
  async fn pessimistic_rollback_region(
    &self,
    meta: &RegionMeta,
    key_li: Vec<Vec<u8>>,
    start_ts: u64,
    for_update_ts: u64,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let call = kvrpcpb::PessimisticRollbackRequest {
      context: None,
      start_version: start_ts,
      for_update_ts,
      key_li,
    };
    let retry_key = call.key_li.first().map_or(&[][..], |key| key.as_slice());
    let resp: kvrpcpb::PessimisticRollbackResponse = self
      .kv_retry(
        KvRoute::new(meta, 0, ReadMode::Leader)
          .cleanup()
          .regroup()
          .at(retry_key),
        budget,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(ctx);
          tikvpb::batch_req::Cmd::PessimisticRollback(attempt)
        },
        pick_pessimistic_rollback,
        &lock_cache,
      )
      .await?;
    if let Some(error) = resp.region_error {
      return Err(self.region_error(meta, error));
    }
    if let Some(error) = resp.error_li.into_iter().next() {
      return Err(Self::key_error(error));
    }
    Ok(())
  }

  pub(super) async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    boxed_fut(|| self.resolve_lock_inner(req)).await
  }

  async fn resolve_lock_inner(&self, req: ResolveLockReq) -> KvResult<()> {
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
      let group = self.group_by_region_with(remaining, req.budget).await?;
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
    let physical_li: Vec<Vec<u8>> = req
      .mutation_li
      .iter()
      .map(|entry| self.keyspace.pack_key(&entry.key))
      .collect();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    loop {
      let group_li = if done_set.is_empty() {
        self
          .group_mutation_li_with(req.mutation_li.as_slice(), &physical_li, budget)
          .await?
      } else {
        let (remaining, remaining_phys_li) =
          remaining_mutation_li(req.mutation_li.as_slice(), &physical_li, &done_set);
        if remaining.is_empty() {
          return Ok(());
        }
        self
          .group_mutation_li_with(&remaining, &remaining_phys_li, budget)
          .await?
      };
      if group_li.len() <= 1 {
        let mut failure = None;
        for (meta, mutation_li) in group_li {
          let sent_li: Vec<Vec<u8>> = mutation_li.iter().map(|m| m.key.clone()).collect();
          match self.flush_region(&meta, mutation_li, &cfg, budget).await {
            Ok(()) => {
              done_set.extend(sent_li);
            }
            Err(error) => {
              failure = Some(error);
              break;
            }
          }
        }
        if let Some(error) = failure {
          match error {
            WriteRegionError::Regroup(err) => step_regroup(err, &mut regrouped)?,
            WriteRegionError::Fatal(err) => return Err(err),
          }
          continue;
        }
        return Ok(());
      }
      let mut sent_li_li: Vec<Vec<Vec<u8>>> = group_li
        .iter()
        .map(|(_, mutation_li)| mutation_li.iter().map(|m| m.key.clone()).collect())
        .collect();
      let mut failure = None;
      let fatal_flag = Rc::new(Cell::new(false));
      self
        .fanout_ctx()
        .run(
          group_li,
          |(_, mutation_li)| mutation_byte_cnt(mutation_li),
          |_, (meta, mutation_li)| {
            let client = self.clone();
            let task_cfg = cfg.clone();
            let flag = Rc::clone(&fatal_flag);
            async move {
              client
                .flush_region(&meta, mutation_li, &task_cfg, budget)
                .await
                .map_err(|err| match err {
                  WriteRegionError::Regroup(err) => err,
                  WriteRegionError::Fatal(err) => {
                    flag.set(true);
                    err
                  }
                })
            }
          },
          |idx, result| match result {
            Ok(()) => {
              done_set.extend(take_sent_li(&mut sent_li_li, idx));
              FanoutStep::Continue
            }
            Err(error) => {
              failure.get_or_insert(error);
              if !fatal_flag.get() && should_drain_err(&failure, regrouped) {
                FanoutStep::StopAdmit
              } else {
                FanoutStep::Abort
              }
            }
          },
        )
        .await
        .map_err(|err| map_fanout_err(err, FLUSH_LABEL))?;
      if let Some(error) = failure {
        if fatal_flag.get() {
          return Err(error);
        }
        step_regroup(error, &mut regrouped)?;
        continue;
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
    budget: TimeoutBudget,
  ) -> Result<(), WriteRegionError> {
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
        .await
        .map_err(WriteRegionError::from_kv)?;
      if let Some(error) = resp.region_error {
        if error.undetermined_result.is_some() {
          return Err(WriteRegionError::Fatal(KvError::RegionError(
            "transaction flush result is undetermined",
          )));
        }
        return Err(WriteRegionError::from_kv(self.region_error(meta, error)));
      }
      match resp.error_li.into_iter().next() {
        Some(error) => match Self::key_error(error) {
          // A pipelined flush hitting a secondary lock must resolve it and
          // reissue instead of failing the whole transaction.
          KvError::KeyLocked(locked) => {
            let lock = *locked;
            self
              .resolve_locked(&lock_cache, &lock, budget, Instant::now())
              .await
              .map_err(WriteRegionError::Fatal)?;
            if !round.advance() {
              return Err(WriteRegionError::Fatal(KvError::KeyLocked(Box::new(lock))));
            }
            round.pause().await.map_err(WriteRegionError::Fatal)?;
          }
          other => return Err(WriteRegionError::Fatal(other)),
        },
        None => return Ok(()),
      }
    }
  }
}
