//! Region retry matrix, per-region prewrite/commit attempts and attempt
//! accounting shared by the write paths.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{kvrpcpb, tikvpb};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  REGION_REGROUP_MAX, TiKvClient,
  fanout::{
    FanoutLabel, key_byte_cnt, map_fanout_err, run_key_unit_fanout, should_drain_err, take_sent_li,
  },
  retry_mode::RequestRound,
  route::{
    KvRoute, pick_check_secondary_lock, pick_check_txn_status, pick_commit, pick_prewrite,
    with_source,
  },
  step_regroup,
};
use crate::{
  backend::{
    CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp, CommitReq,
    CommitResp, KvClient, PrewriteReq, PrewriteResp, RollbackReq,
  },
  error::{KvError, KvResult, LockedKey},
  join::FanoutStep,
  lock::ResolvedLockCache,
  region::RegionMeta,
  txn::ReadMode,
  usage::RpcUsage,
};

const COMMIT_LABEL: FanoutLabel = FanoutLabel {
  spawn_msg: "commit task spawn failed",
  task_msg: "commit task failed",
};

const CHECK_SECONDARY_LABEL: FanoutLabel = FanoutLabel {
  spawn_msg: "secondary probe task spawn failed",
  task_msg: "secondary probe task failed",
};

/// Fields one per-region commit RPC needs.
///
/// A regroup round commits several regions concurrently, so the shared context
/// is cloned per task instead of cloning the whole key list through
/// [`CommitReq`].
#[derive(Clone)]
pub(super) struct CommitCtx {
  primary: Vec<u8>,
  start_ts: u64,
  commit_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
  request_source: Option<LocalHipStr<'static>>,
}

impl CommitCtx {
  /// Projects the commit-relevant fields of one request.
  fn from_req(req: &CommitReq) -> Self {
    Self {
      primary: req.primary.clone(),
      start_ts: req.start_ts,
      commit_ts: req.commit_ts,
      budget: req.budget,
      now: req.now,
      request_source: req.request_source.clone(),
    }
  }
}

/// Shared inputs of one per-region prewrite.
pub(super) struct PrewriteShared {
  /// Per-key pessimistic action overrides.
  pub(super) action_map: HashMap<Vec<u8>, i32>,
  /// Per-key `for_update_ts` constraints.
  pub(super) constraint_map: HashMap<Vec<u8>, u64>,
  /// Physical async-commit secondary keys.
  pub(super) secondary_li: Vec<Vec<u8>>,
  /// Physical primary key.
  pub(super) primary: Vec<u8>,
  /// Default pessimistic action.
  pub(super) default_action: i32,
  /// Whether any mutation carries a value assertion.
  pub(super) has_assertion: bool,
  /// Caller request.
  pub(super) req: PrewriteReq,
}

/// Failure of one per-region transactional write RPC.
///
/// Separates a reroutable region/split error from an undetermined write or
/// non-retryable failure so an unverified write is never replayed via regroup.
pub(super) enum WriteRegionError {
  /// Stale region or split that may regroup and retry.
  Regroup(KvError),
  /// Non-replayable failure or undetermined outcome.
  Fatal(KvError),
}

impl WriteRegionError {
  /// Classifies a `kv_retry` error into regroupable vs fatal.
  #[inline]
  pub(super) fn from_kv(error: KvError) -> Self {
    if matches!(error, KvError::RegionError(_)) {
      Self::Regroup(error)
    } else {
      Self::Fatal(error)
    }
  }

  /// Extracts the underlying [`KvError`].
  #[inline]
  pub(super) fn into_kv(self) -> KvError {
    match self {
      Self::Regroup(err) | Self::Fatal(err) => err,
    }
  }

  /// Whether this failure may trigger outer regrouping.
  #[inline]
  pub(super) const fn is_regroup(&self) -> bool {
    matches!(self, Self::Regroup(_))
  }
}

/// Outcome of one per-region prewrite.
pub(super) enum PrewriteRegionOutcome {
  /// The region accepted the prewrite.
  Done {
    /// Minimum commit timestamp reported by the region.
    min_commit_ts: u64,
    /// One-phase commit timestamp, or zero.
    one_pc_commit_ts: u64,
  },
  /// The transaction already committed at this timestamp.
  AlreadyCommitted(u64),
}

/// Reads the status of one allegedly undetermined write from its primary.
///
/// The primary status decides whether a lost write reply committed, is still
/// alive or rolled back; the caller never replays the write itself.
pub(super) async fn verify_primary_with<B: KvClient>(
  backend: &B,
  primary: Vec<u8>,
  lock_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
) -> KvResult<CheckTxnStatusResp> {
  let caller_start_ts = lock_ts.saturating_add(1);
  backend
    .check_txn_status(CheckTxnStatusReq {
      primary,
      lock_ts,
      caller_start_ts,
      current_ts: caller_start_ts,
      rollback_if_not_exist: false,
      resolving_pessimistic_lock: false,
      verify_is_primary: true,
      budget,
      now,
    })
    .await
}

/// First key of one region's mutation group, used to resolve a split.
fn mutation_retry_key(mutation_li: &[kvrpcpb::Mutation]) -> &[u8] {
  mutation_li
    .first()
    .map_or(&[][..], |mutation| mutation.key.as_slice())
}

/// Merges one region's secondary probe into the request-wide result.
fn merge_secondary(
  out: &mut CheckSecondaryResp,
  resp: CheckSecondaryResp,
  done_set: &mut HashSet<Vec<u8>>,
  sent_li: Vec<Vec<u8>>,
) {
  out.commit_ts = out.commit_ts.max(resp.commit_ts);
  out.lock_li.extend(resp.lock_li);
  done_set.extend(sent_li);
}

/// Combines the per-region `min_commit_ts` of one async-commit prewrite.
///
/// Async commit is global only when every region kept it: one region that
/// falls back to 2PC reports zero and must downgrade the whole transaction,
/// never be masked by the maximum of the remaining regions.
pub(super) fn combined_min_commit_ts(resp_min_li: &[u64], use_async: bool) -> u64 {
  if !use_async || resp_min_li.contains(&0) {
    return 0;
  }
  resp_min_li.iter().copied().max().unwrap_or(0)
}

/// Usage accumulated by one store-batch attempt.
///
/// A retried attempt drops the value, so only the attempt whose rows reach the
/// caller contributes to the client and batch counters.
#[derive(Clone, Copy, Default)]
#[doc(hidden)]
pub(super) struct AttemptUsage(RpcUsage);

impl AttemptUsage {
  /// Folds one task response into the attempt.
  #[inline]
  pub fn accumulate(
    &mut self,
    request_source: Option<&str>,
    detail: Option<&kvrpcpb::ExecDetailsV2>,
  ) {
    self.0.accumulate(request_source, detail);
  }

  /// Merges an accepted attempt into a running total.
  #[inline]
  pub fn accept(self, total: &mut RpcUsage) {
    total.add(self.0);
  }

  /// Counters of the accepted attempt.
  #[inline]
  pub const fn value(self) -> RpcUsage {
    self.0
  }
}

impl TiKvClient {
  /// Returns whether a failed prewrite round can regroup.
  pub(super) fn should_retry_prewrite(
    &self,
    out: &PrewriteResp,
    error: &WriteRegionError,
    regrouped: &mut u32,
  ) -> bool {
    if out.one_pc_commit_ts != 0 {
      return false;
    }
    if error.is_regroup() && *regrouped < REGION_REGROUP_MAX {
      *regrouped = regrouped.saturating_add(1);
      return true;
    }
    false
  }

  /// Prewrites one region's mutation list.
  pub(super) async fn prewrite_region(
    &self,
    meta: &RegionMeta,
    mutation_li: Vec<kvrpcpb::Mutation>,
    ctx: &PrewriteShared,
    try_one_pc: bool,
  ) -> Result<PrewriteRegionOutcome, WriteRegionError> {
    let req = &ctx.req;
    let region_byte_cnt: usize = mutation_li
      .iter()
      .map(|mutation| mutation.key.len().saturating_add(mutation.value.len()))
      .sum();
    let pessimistic_action_li: Vec<i32> = mutation_li
      .iter()
      .map(|mutation| {
        ctx
          .action_map
          .get(&mutation.key)
          .copied()
          .unwrap_or(ctx.default_action)
      })
      .collect();
    let for_update_ts_constraint_li: Vec<kvrpcpb::ForUpdateTsConstraint> = mutation_li
      .iter()
      .enumerate()
      .filter_map(|(index, mutation)| {
        ctx
          .constraint_map
          .get(&mutation.key)
          .map(|ts| kvrpcpb::ForUpdateTsConstraint {
            index: u32::try_from(index).unwrap_or(u32::MAX),
            expected_for_update_ts: *ts,
          })
      })
      .collect();
    let call = kvrpcpb::PrewriteRequest {
      context: None,
      mutation_li,
      primary_lock: ctx.primary.to_vec(),
      start_version: req.start_ts,
      lock_ttl: req.lock_ttl,
      skip_constraint_check: false,
      pessimistic_action_li,
      txn_size: req.txn_size,
      for_update_ts: req.for_update_ts,
      min_commit_ts: req.min_commit_ts,
      use_async_commit: req.use_async_commit,
      // Only the primary region stores the async-commit secondary list; sending
      // the full list (up to 512 keys) to every region inflates each request.
      secondary_li: if meta.contains(&ctx.primary) {
        ctx.secondary_li.to_vec()
      } else {
        Vec::new()
      },
      try_one_pc,
      max_commit_ts: req.max_commit_ts,
      assertion_level: if ctx.has_assertion {
        kvrpcpb::AssertionLevel::Fast as i32
      } else {
        kvrpcpb::AssertionLevel::Off as i32
      },
      for_update_ts_constraint_li,
    };
    // Resolve a split by the first key of this region's group, never by the
    // transaction primary which may live in another region.
    let retry_key = mutation_retry_key(&call.mutation_li);
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut round = RequestRound::new(ctx.req.budget, self.abort());
    loop {
      let resp: kvrpcpb::PrewriteResponse = self
        .kv_retry(
          KvRoute::new(meta, 0, ReadMode::Leader)
            .regroup()
            .at(retry_key),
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
        .map_err(WriteRegionError::from_kv)?;
      if let Some(error) = resp.region_error {
        if error.undetermined_result.is_some() {
          let status = match self
            .verify_primary(ctx.primary.to_vec(), req.start_ts, req.budget, req.now)
            .await
          {
            Ok(status) => status,
            // A primary with no lock and no commit record is uncommitted; the
            // prewrite must surface as a conflict, never a region error.
            Err(KvError::TxnNotFound | KvError::TxnLockNotFound) => {
              return Err(WriteRegionError::Fatal(KvError::Conflict));
            }
            // Primary verification failed (e.g. region error or timeout):
            // keep it fatal so the caller never regroups/replays blindly.
            Err(error) => return Err(WriteRegionError::Fatal(error)),
          };
          if status.commit_ts != 0 {
            return Ok(PrewriteRegionOutcome::AlreadyCommitted(status.commit_ts));
          }
          // Uncommitted undetermined prewrite must never trigger region regroup/replay.
          return Err(WriteRegionError::Fatal(KvError::Conflict));
        }
        return Err(WriteRegionError::from_kv(self.region_error(meta, error)));
      }
      if let Some(error) = resp.error_li.into_iter().next() {
        match Self::key_error(error) {
          KvError::KeyLocked(lock) => {
            let lock = *lock;
            self
              .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
              .await
              .map_err(WriteRegionError::Fatal)?;
            if !round.advance() {
              return Err(WriteRegionError::Fatal(KvError::KeyLocked(Box::new(lock))));
            }
            round.pause().await.map_err(WriteRegionError::Fatal)?;
            continue;
          }
          other => return Err(WriteRegionError::Fatal(other)),
        }
      }
      self.record_write_byte(req.request_source.as_deref(), region_byte_cnt);
      self.record_write(
        req.request_source.as_deref(),
        resp.exec_detail_v2.as_deref(),
      );
      return Ok(PrewriteRegionOutcome::Done {
        min_commit_ts: resp.min_commit_ts,
        one_pc_commit_ts: resp.one_pc_commit_ts,
      });
    }
  }

  /// Commits one region's key list and verifies an undetermined reply.
  pub(super) async fn commit_region(
    &self,
    meta: &RegionMeta,
    key_li: Vec<Vec<u8>>,
    req: &CommitCtx,
  ) -> Result<(), WriteRegionError> {
    let region_byte_cnt: usize = key_li.iter().map(Vec::len).sum();
    let primary = self.keyspace.pack_key(&req.primary);
    let commit_role = if key_li.contains(&primary) || meta.contains(&primary) {
      kvrpcpb::CommitRole::Primary as i32
    } else {
      kvrpcpb::CommitRole::Secondary as i32
    };
    let call = kvrpcpb::CommitRequest {
      context: None,
      start_version: req.start_ts,
      key_li,
      commit_version: req.commit_ts,
      commit_role,
      primary_key: primary.clone(),
      is_txn_file: false,
    };
    let retry_key = call.key_li.first().map_or(&[][..], |key| key.as_slice());
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let resp: kvrpcpb::CommitResponse = self
      .kv_retry(
        KvRoute::new(meta, 0, ReadMode::Leader)
          .regroup()
          .at(retry_key),
        req.budget,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(with_source(ctx, req.request_source.as_deref()));
          tikvpb::batch_req::Cmd::Commit(attempt)
        },
        pick_commit,
        &lock_cache,
      )
      .await
      .map_err(WriteRegionError::from_kv)?;
    if let Some(error) = resp.region_error {
      if error.undetermined_result.is_some() {
        let status = match self
          .verify_primary(primary, req.start_ts, req.budget, req.now)
          .await
        {
          Ok(status) => status,
          Err(KvError::TxnNotFound | KvError::TxnLockNotFound) => {
            return Err(WriteRegionError::Fatal(KvError::Conflict));
          }
          Err(error) => return Err(WriteRegionError::Fatal(error)),
        };
        if status.commit_ts != 0 {
          // The primary proves this region's write is durable; committing the
          // remaining regions stays safe.
          return Ok(());
        }
        // Uncommitted undetermined commit must not trigger outer regroup/replay.
        return Err(WriteRegionError::Fatal(KvError::Conflict));
      }
      return Err(WriteRegionError::from_kv(self.region_error(meta, error)));
    }
    if let Some(error) = resp.error {
      return Err(WriteRegionError::Fatal(Self::key_error(error)));
    }
    self.record_write_byte(req.request_source.as_deref(), region_byte_cnt);
    self.record_write(
      req.request_source.as_deref(),
      resp.exec_detail_v2.as_deref(),
    );
    Ok(())
  }

  /// Rolls back locks acquired in earlier regions and returns the original error.
  pub(super) async fn abort_lock(
    &self,
    err: KvError,
    locked_li: &[Vec<u8>],
    start_ts: u64,
    for_update_ts: u64,
  ) -> KvError {
    if !locked_li.is_empty() {
      let _ = self
        .pessimistic_rollback(RollbackReq {
          key_li: locked_li.to_vec(),
          start_ts,
          for_update_ts,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await;
    }
    err
  }

  pub(super) async fn commit(&self, mut req: CommitReq) -> KvResult<CommitResp> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let primary = self.keyspace.pack_key(&req.primary);
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut primary_committed = false;
    let mut regrouped = 0_u32;
    let mut commit_ts_retry = 0_u32;
    loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(CommitResp {
          commit_ts: req.commit_ts,
        });
      }
      // Rebuild per-region groups only for uncommitted keys so a secondary split
      // never re-commits the primary or already committed secondaries.
      let group_li = self.group_by_region_li_with(remaining, req.budget).await?;
      let mut primary_group = None;
      let mut secondary_group = Vec::new();
      for (meta, key_li) in group_li {
        if !primary_committed && primary_group.is_none() && meta.contains(&primary) {
          primary_group = Some((meta, key_li));
        } else {
          secondary_group.push((meta, key_li));
        }
      }
      let commit_ctx = CommitCtx::from_req(&req);
      // The primary region commits and confirms first before secondaries.
      if let Some((meta, key_li)) = primary_group {
        let sent_li = key_li.clone();
        if let Err(error) = self.commit_region(&meta, key_li, &commit_ctx).await {
          let error = match error {
            WriteRegionError::Regroup(err) => {
              step_regroup(err, &mut regrouped)?;
              continue;
            }
            WriteRegionError::Fatal(err) => err,
          };
          // Readers may have pushed the minimum commit timestamp past ours;
          // allocate a fresh TSO and retry the primary before surfacing.
          if matches!(error, KvError::CommitTsExpired) && commit_ts_retry < 3 {
            commit_ts_retry = commit_ts_retry.saturating_add(1);
            req.commit_ts = self.tso().await?;
            continue;
          }
          return Err(error);
        }
        primary_committed = true;
        done_set.extend(sent_li);
      }
      let fatal_flag = Rc::new(Cell::new(false));
      let failure = run_key_unit_fanout(
        self,
        secondary_group,
        &mut done_set,
        regrouped,
        COMMIT_LABEL,
        |meta, key_li| {
          let client = self.clone();
          let task_ctx = commit_ctx.clone();
          let flag = Rc::clone(&fatal_flag);
          async move {
            client
              .commit_region(&meta, key_li, &task_ctx)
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
      )
      .await?;
      match failure {
        None => {
          return Ok(CommitResp {
            commit_ts: req.commit_ts,
          });
        }
        Some(error) => {
          if fatal_flag.get() {
            return Err(error);
          }
          step_regroup(error, &mut regrouped)?;
        }
      }
    }
  }

  pub(super) async fn check_secondary_lock(
    &self,
    req: CheckSecondaryReq,
  ) -> KvResult<CheckSecondaryResp> {
    let physical_li = req.key_li.clone();
    let mut out = CheckSecondaryResp::default();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    loop {
      let remaining: Vec<Vec<u8>> = if done_set.is_empty() {
        physical_li.clone()
      } else {
        physical_li
          .iter()
          .filter(|key| !done_set.contains(*key))
          .cloned()
          .collect()
      };
      if remaining.is_empty() {
        return Ok(out);
      }
      let group_li = self.group_by_region_li_with(remaining, req.budget).await?;
      if group_li.len() <= 1 {
        let mut failure = None;
        for (meta, key_li) in group_li {
          let sent_li = key_li.clone();
          match self
            .check_secondary_region(&meta, key_li, req.start_ts, req.budget)
            .await
          {
            Ok(resp) => merge_secondary(&mut out, resp, &mut done_set, sent_li),
            Err(error) => {
              failure = Some(error);
              break;
            }
          }
        }
        if let Some(error) = failure {
          step_regroup(error, &mut regrouped)?;
          continue;
        }
        return Ok(out);
      }
      let mut sent_li_li: Vec<Vec<Vec<u8>>> =
        group_li.iter().map(|(_, key_li)| key_li.clone()).collect();
      let mut failure = None;
      let mut committed_done = false;
      self
        .fanout_ctx()
        .run(
          group_li,
          |(_, key_li)| key_byte_cnt(key_li),
          |_, (meta, key_li)| {
            let client = self.clone();
            let start_ts = req.start_ts;
            let budget = req.budget;
            async move {
              client
                .check_secondary_region(&meta, key_li, start_ts, budget)
                .await
            }
          },
          |idx, result| match result {
            Ok(resp) => {
              let committed = resp.commit_ts != 0;
              merge_secondary(
                &mut out,
                resp,
                &mut done_set,
                take_sent_li(&mut sent_li_li, idx),
              );
              if committed {
                committed_done = true;
                FanoutStep::Abort
              } else {
                FanoutStep::Continue
              }
            }
            Err(error) => {
              failure.get_or_insert(error);
              if should_drain_err(&failure, regrouped) {
                FanoutStep::StopAdmit
              } else {
                FanoutStep::Abort
              }
            }
          },
        )
        .await
        .map_err(|err| map_fanout_err(err, CHECK_SECONDARY_LABEL))?;
      if committed_done {
        return Ok(out);
      }
      if let Some(error) = failure {
        step_regroup(error, &mut regrouped)?;
        continue;
      }
      return Ok(out);
    }
  }

  /// Probes the secondary locks of one region.
  async fn check_secondary_region(
    &self,
    meta: &RegionMeta,
    key_li: Vec<Vec<u8>>,
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> KvResult<CheckSecondaryResp> {
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let call = kvrpcpb::CheckSecondaryLocksRequest {
      context: None,
      key_li,
      start_version: start_ts,
    };
    let resp: kvrpcpb::CheckSecondaryLocksResponse = self
      .kv_retry(
        KvRoute::new(meta, 0, ReadMode::Leader)
          .cleanup()
          .regroup()
          .at(call.key_li.first().map_or(&[][..], |k| k.as_slice())),
        budget,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(ctx);
          tikvpb::batch_req::Cmd::CheckSecondaryLocks(attempt)
        },
        pick_check_secondary_lock,
        &lock_cache,
      )
      .await?;
    if let Some(error) = resp.region_error {
      return Err(self.region_error(meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
    }
    Ok(CheckSecondaryResp {
      lock_li: resp.lock_li.iter().map(LockedKey::from_info).collect(),
      commit_ts: resp.commit_ts,
    })
  }

  pub(super) async fn check_txn_status(
    &self,
    req: CheckTxnStatusReq,
  ) -> KvResult<CheckTxnStatusResp> {
    let primary = req.primary.clone();
    let meta = self.region_for_async_with(&primary, req.budget).await?;
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let call = kvrpcpb::CheckTxnStatusRequest {
      context: None,
      primary_key: primary,
      lock_ts: req.lock_ts,
      caller_start_ts: req.caller_start_ts,
      current_ts: req.current_ts,
      rollback_if_not_exist: req.rollback_if_not_exist,
      force_sync_commit: false,
      resolving_pessimistic_lock: req.resolving_pessimistic_lock,
      verify_is_primary: req.verify_is_primary,
      is_txn_file: false,
    };
    let resp: kvrpcpb::CheckTxnStatusResponse = self
      .kv_retry(
        KvRoute::new(&meta, 0, ReadMode::Leader)
          .cleanup()
          .at(&call.primary_key),
        req.budget,
        |ctx| {
          let mut attempt = call.clone();
          attempt.context = Some(ctx);
          tikvpb::batch_req::Cmd::CheckTxnStatus(attempt)
        },
        pick_check_txn_status,
        &lock_cache,
      )
      .await?;
    if let Some(error) = resp.region_error {
      return Err(self.region_error(&meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
    }
    Ok(CheckTxnStatusResp {
      lock_ttl: resp.lock_ttl,
      commit_ts: resp.commit_version,
      action: resp.action,
      lock: resp.lock_info.as_ref().map(LockedKey::from_info),
    })
  }
}
