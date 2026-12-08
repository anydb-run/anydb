//! Region retry matrix, per-region prewrite/commit attempts and attempt
//! accounting shared by the write paths.

use core::future::Future;
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::{FlowError, RetryCfg, RetryClass, RetryFailure, run_with_retry};
use anydb_grpc::{GrpcError, sched::OLTP_GROUP};
use anydb_kv_proto::{errorpb, kvrpcpb, tikvpb};
use hio::try_spawn_local_in;
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  TXN_PROTOCOL_VERSION, TiKvClient,
  route::{
    KvRoute, classify_region_error, pick_check_secondary_lock, pick_check_txn_status, pick_commit,
    pick_prewrite, with_source,
  },
  step_regroup,
};
use crate::{
  backend::{
    CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp, CommitReq,
    CommitResp, KvClient, PrewriteReq, RollbackReq,
  },
  error::{KvError, KvResult, LockedKey},
  join::JoinGuard,
  lock::ResolvedLockCache,
  region::{LocalRegionCache, RegionMeta, recover_region_error},
  txn::{MutOp, MutationEntry, ReadMode},
  usage::RpcUsage,
};

/// Inputs defining how `run_region_retry_mode` bounds and routes retries.
pub(super) struct RetryTarget<'a> {
  pub(super) meta: &'a RegionMeta,
  pub(super) budget: TimeoutBudget,
  pub(super) regroup_on_split: bool,
  /// Key actually requested; a split retry must resolve by this key rather than
  /// by the stale region start key.
  pub(super) retry_key: Option<&'a [u8]>,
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
  /// Transaction protocol version advertised by this prewrite.
  pub(super) txn_protocol_version: u32,
  /// Caller request.
  pub(super) req: PrewriteReq,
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

/// Failure of one region-retried attempt.
pub(super) enum RegionAttemptError {
  /// TiKV reported a region error that may be recovered and retried.
  Region(Box<errorpb::Error>),
  /// An idempotent request failed on a transient transport error.
  Transient(KvError),
  /// A client-side failure that must surface immediately.
  Fatal(KvError),
}

/// Maps a transport failure onto Fatal or Transient.
///
/// Only idempotent reads may be replayed after the connection disappeared;
/// a write may already have reached the server.
pub(super) fn region_attempt_error(idempotent: bool, error: KvError) -> RegionAttemptError {
  let transient = idempotent
    && matches!(
      error,
      KvError::Grpc(GrpcError::Closed | GrpcError::Unavailable | GrpcError::Io(_))
    );
  if transient {
    RegionAttemptError::Transient(error)
  } else {
    RegionAttemptError::Fatal(error)
  }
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

/// Protocol version one prewrite must advertise for its mutation set.
///
/// Only TiKV 9 shared-lock mutations require the new-protocol handshake; an
/// ordinary put/delete/lock prewrite keeps the field at zero.
pub(super) fn prewrite_protocol_version(mutation_li: &[MutationEntry]) -> u32 {
  if mutation_li
    .iter()
    .any(|entry| entry.op == MutOp::SharedLock)
  {
    TXN_PROTOCOL_VERSION
  } else {
    0
  }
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
  /// Prewrites one region's mutation list.
  pub(super) async fn prewrite_region(
    &self,
    meta: &RegionMeta,
    mutation_li: Vec<kvrpcpb::Mutation>,
    ctx: &PrewriteShared,
    try_one_pc: bool,
  ) -> KvResult<PrewriteRegionOutcome> {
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
            context.txn_protocol_version = ctx.txn_protocol_version;
            attempt.context = Some(context);
            tikvpb::batch_req::Cmd::Prewrite(attempt)
          },
          pick_prewrite,
          &lock_cache,
        )
        .await?;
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
              return Err(KvError::Conflict);
            }
            Err(error) => return Err(error),
          };
          if status.commit_ts != 0 {
            return Ok(PrewriteRegionOutcome::AlreadyCommitted(status.commit_ts));
          }
          // Uncommitted undetermined prewrite must never trigger region regroup/replay.
          return Err(KvError::Conflict);
        }
        return Err(self.region_error(meta, error));
      }
      if let Some(error) = resp.error_li.into_iter().next() {
        match Self::key_error(error) {
          KvError::KeyLocked(lock) => {
            self
              .resolve_locked(&lock_cache, &lock, req.budget, Instant::now())
              .await?;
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
    req: &CommitReq,
  ) -> KvResult<()> {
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
      .await?;
    if let Some(error) = resp.region_error {
      if error.undetermined_result.is_some() {
        let status = match self
          .verify_primary(primary, req.start_ts, req.budget, req.now)
          .await
        {
          Ok(status) => status,
          Err(KvError::TxnNotFound | KvError::TxnLockNotFound) => {
            return Err(KvError::Conflict);
          }
          Err(error) => return Err(error),
        };
        if status.commit_ts != 0 {
          // The primary proves this region's write is durable; committing the
          // remaining regions stays safe.
          return Ok(());
        }
        // Uncommitted undetermined commit must not trigger outer regroup/replay.
        return Err(KvError::Conflict);
      }
      return Err(self.region_error(meta, error));
    }
    if let Some(error) = resp.error {
      return Err(Self::key_error(error));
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
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      let mut primary_group = None;
      let mut secondary_group = Vec::new();
      for (_, (meta, key_li)) in group {
        if !primary_committed && primary_group.is_none() && meta.contains(&primary) {
          primary_group = Some((meta, key_li));
        } else {
          secondary_group.push((meta, key_li));
        }
      }
      // The primary region commits and confirms first before secondaries.
      if let Some((meta, key_li)) = primary_group {
        let sent_li = key_li.clone();
        if let Err(error) = self.commit_region(&meta, key_li, &req).await {
          // Readers may have pushed the minimum commit timestamp past ours;
          // allocate a fresh TSO and retry the primary before surfacing.
          if matches!(error, KvError::CommitTsExpired) && commit_ts_retry < 3 {
            commit_ts_retry = commit_ts_retry.saturating_add(1);
            req.commit_ts = self.tso().await?;
            continue;
          }
          step_regroup(error, &mut regrouped)?;
          continue;
        }
        primary_committed = true;
        done_set.extend(sent_li);
      }
      let failure = if secondary_group.len() <= 1 {
        let mut failure = None;
        for (meta, key_li) in secondary_group {
          let sent_li = key_li.clone();
          if let Err(error) = self.commit_region(&meta, key_li, &req).await {
            failure = Some(error);
            break;
          }
          done_set.extend(sent_li);
        }
        failure
      } else {
        let mut handle_li = JoinGuard::new();
        let mut result_li = Vec::with_capacity(secondary_group.len());
        for (meta, key_li) in secondary_group {
          let client = self.clone();
          let task = req.clone();
          let sent_li = key_li.clone();
          let spawn_meta = Rc::clone(&meta);
          let spawn_key_li = key_li.clone();
          let spawn_task = task.clone();
          let spawn_sent_li = sent_li.clone();
          match try_spawn_local_in(OLTP_GROUP, async move {
            (
              spawn_sent_li,
              client
                .commit_region(&spawn_meta, spawn_key_li, &spawn_task)
                .await,
            )
          }) {
            Ok(handle) => handle_li.push(handle),
            Err(_) => {
              result_li.push((sent_li, self.commit_region(&meta, key_li, &req).await));
            }
          }
        }
        // A failed secondary surfaces immediately; the guard aborts the rest.
        while let Some(joined) = handle_li.join_next().await {
          let result = match joined {
            Ok(completed) => completed,
            Err(_) => (Vec::new(), Err(KvError::RegionError("commit task failed"))),
          };
          result_li.push(result);
        }
        let mut failure = None;
        for (sent_li, result) in result_li {
          match result {
            Ok(()) if failure.is_none() => {
              done_set.extend(sent_li);
            }
            Ok(()) => {}
            Err(error) if failure.is_none() => failure = Some(error),
            Err(_) => {}
          }
        }
        failure
      };
      match failure {
        None => {
          return Ok(CommitResp {
            commit_ts: req.commit_ts,
          });
        }
        Some(error) => step_regroup(error, &mut regrouped)?,
      }
    }
  }

  pub(super) async fn check_secondary_lock(
    &self,
    req: CheckSecondaryReq,
  ) -> KvResult<CheckSecondaryResp> {
    let physical_li = req.key_li.clone();
    let lock_cache = RefCell::new(ResolvedLockCache::new());
    let mut out = CheckSecondaryResp::default();
    let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
    let mut regrouped = 0_u32;
    'regroup: loop {
      let remaining: Vec<Vec<u8>> = physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect();
      if remaining.is_empty() {
        return Ok(out);
      }
      self.warm_key_li(&remaining).await?;
      let group = self.group_by_region(&remaining)?;
      for (_, (meta, key_li)) in group {
        let sent_li = key_li.clone();
        let call = kvrpcpb::CheckSecondaryLocksRequest {
          context: None,
          key_li,
          start_version: req.start_ts,
        };
        let resp: kvrpcpb::CheckSecondaryLocksResponse = match self
          .kv_retry(
            KvRoute::new(&meta, 0, ReadMode::Leader)
              .cleanup()
              .regroup()
              .at(sent_li.first().map_or(&[][..], |k| k.as_slice())),
            req.budget,
            |ctx| {
              let mut attempt = call.clone();
              attempt.context = Some(ctx.clone());
              tikvpb::batch_req::Cmd::CheckSecondaryLocks(attempt)
            },
            pick_check_secondary_lock,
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
        for lock in resp.lock_li {
          out.lock_li.push(LockedKey::from_info(&lock));
        }
        out.commit_ts = out.commit_ts.max(resp.commit_ts);
        done_set.extend(sent_li);
      }
      return Ok(out);
    }
  }

  pub(super) async fn check_txn_status(
    &self,
    req: CheckTxnStatusReq,
  ) -> KvResult<CheckTxnStatusResp> {
    let primary = req.primary.clone();
    let meta = self.region_for_async(&primary).await?;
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
          attempt.context = Some(ctx.clone());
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

/// Extracts the region error carried by one TiKV response.
pub(super) trait RegionErrorView {
  /// Region error of this response, when any.
  fn region_error_ref(&self) -> Option<&errorpb::Error>;
}

macro_rules! impl_region_error_view {
  ($($resp:ty),* $(,)?) => {
    $(impl RegionErrorView for $resp {
      fn region_error_ref(&self) -> Option<&errorpb::Error> {
        self.region_error.as_deref()
      }
    })*
  };
}

impl_region_error_view!(
  kvrpcpb::GetResponse,
  kvrpcpb::BatchGetResponse,
  kvrpcpb::ScanResponse,
  kvrpcpb::PrewriteResponse,
  kvrpcpb::CommitResponse,
  kvrpcpb::BatchRollbackResponse,
  kvrpcpb::PessimisticLockResponse,
  kvrpcpb::PessimisticRollbackResponse,
  kvrpcpb::CheckSecondaryLocksResponse,
  kvrpcpb::CheckTxnStatusResponse,
  kvrpcpb::ResolveLockResponse,
  kvrpcpb::TxnHeartBeatResponse,
  kvrpcpb::FlushResponse,
  kvrpcpb::BufferBatchGetResponse,
);

/// Inner retry loop optionally surfacing split/epoch errors to regroup callers.
pub(super) async fn run_region_retry_mode<T, F, Fut, Refresh, RFut>(
  cache: &RefCell<LocalRegionCache>,
  target: RetryTarget<'_>,
  mut attempt: F,
  refresh: Refresh,
) -> KvResult<T>
where
  F: FnMut(RegionMeta) -> Fut,
  Fut: Future<Output = Result<T, RegionAttemptError>>,
  Refresh: Fn(Vec<u8>) -> RFut,
  RFut: Future<Output = KvResult<RegionMeta>>,
{
  let RetryTarget {
    meta,
    budget,
    regroup_on_split,
    retry_key,
  } = target;
  let cfg = RetryCfg::default();
  let current = RefCell::new(meta.clone());
  let outcome = run_with_retry(cfg, budget, None, Instant::now, || {
    let meta_now = current.borrow().clone();
    let current_ref = &current;
    let refresh_ref = &refresh;
    let fut = attempt(meta_now.clone());
    async move {
      match fut.await {
        Ok(value) => Ok(value),
        Err(RegionAttemptError::Fatal(error)) => Err(RetryFailure::new(RetryClass::Fatal, error)),
        Err(RegionAttemptError::Transient(error)) => {
          Err(RetryFailure::new(RetryClass::TransientIo, error))
        }
        Err(RegionAttemptError::Region(error)) => {
          let is_split = error.epoch_not_match.is_some() || error.key_not_in_region.is_some();
          let class = classify_region_error(&error);
          let _ = recover_region_error(&mut cache.borrow_mut(), &meta_now, &error);
          let lookup_key = retry_key.unwrap_or(meta_now.start_key.as_slice());
          let cached = {
            let guard = cache.borrow();
            guard
              .by_id(meta_now.id)
              .filter(|meta| meta.contains(lookup_key))
              .or_else(|| guard.find(lookup_key))
          };
          let next = match cached {
            Some(next) => Some(next),
            // The error invalidated the entry without an inline replacement;
            // ask PD for fresh metadata instead of retrying a stale region.
            None => match refresh_ref(
              retry_key.map_or_else(|| meta_now.start_key.clone(), <[u8]>::to_vec),
            )
            .await
            {
              Ok(meta) => Some(Rc::new(meta)),
              Err(error) => {
                return Err(RetryFailure::new(RetryClass::Fatal, error));
              }
            },
          };
          if let Some(next) = next {
            *current_ref.borrow_mut() = (*next).clone();
          }
          if regroup_on_split && is_split {
            return Err(RetryFailure::new(
              RetryClass::Fatal,
              KvError::RegionError("region split needs regroup"),
            ));
          }
          if !class.is_retryable() {
            return Err(RetryFailure::new(
              RetryClass::Fatal,
              KvError::RegionError("region error"),
            ));
          }
          Err(RetryFailure::new(
            class,
            KvError::RegionError("tikv region error"),
          ))
        }
      }
    }
  })
  .await;
  match outcome {
    Ok(value) => Ok(value),
    Err(KvError::Flow(FlowError::Timeout(kind))) => Err(KvError::Timeout(kind)),
    Err(error) => Err(error),
  }
}
