//! Context assembly, lock resolution hooks and error mapping for [`TiKvClient`].

use core::{borrow::Borrow, hash::Hasher};
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, FlowError, TimeoutBudget};
use anydb_kv_proto::{errorpb, kvrpcpb, metapb};
use prost::{Message, bytes::Bytes};

use super::{TiKvClient, retry::verify_primary_with, route::ReadRoute};
use crate::{
  backend::{CheckTxnStatusResp, boxed_fut},
  error::{KvError, KvResult, LockedKey},
  keyspace::ContextCfg,
  lock::{ResolveCtx, ResolveOutcome, ResolvedLockCache, resolve_with_cache},
  region::{RegionMeta, RegionRecovery, recover_region_error},
};

/// Inputs shared by the full-context and preencoded-context builders.
struct ContextInput<'a> {
  meta: &'a RegionMeta,
  budget: TimeoutBudget,
  now: Instant,
  route: ReadRoute<'a>,
  lock_cache: &'a RefCell<ResolvedLockCache>,
}

impl TiKvClient {
  fn with_context_cfg<R>(
    &self,
    input: ContextInput<'_>,
    f: impl FnOnce(ContextCfg<'_>) -> KvResult<R>,
  ) -> KvResult<R> {
    let ContextInput {
      meta,
      budget,
      now,
      route,
      lock_cache,
    } = input;
    let cache = lock_cache.borrow();
    cache.set_read_ts(route.read_ts);
    let resolved_lock_li = cache.bypass_start_li(route.read_ts);
    let committed_lock_li = cache.access_start_li(route.read_ts);
    let resource_group = route
      .resource_group
      .map(str::trim)
      .filter(|name| !name.is_empty())
      .unwrap_or_else(|| self.resource_group());
    let cfg = ContextCfg {
      cluster_id: self.transport.cluster_id(),
      budget,
      now,
      read_mode: route.mode,
      txn_source: route.txn_source,
      resource_group,
      bucket_version: meta.bucket.as_ref().map_or(0, |bucket| bucket.version),
      disk_full_allowed: route.disk_full_allowed,
      is_retry_request: route.is_retry_request,
      request_source: route.request_source.unwrap_or("external"),
      resolved_lock_li,
      committed_lock_li,
      ..ContextCfg::default()
    };
    drop(cache);
    f(cfg)
  }

  fn build_context(
    &self,
    meta: &RegionMeta,
    peer: Option<metapb::Peer>,
    cfg: ContextCfg<'_>,
  ) -> KvResult<kvrpcpb::Context> {
    let mut ctx = self.keyspace.build_context(cfg)?;
    ctx.region_id = meta.id;
    ctx.region_epoch = Some(meta.epoch);
    ctx.peer = peer;
    ctx.term = meta.term;
    Ok(ctx)
  }

  /// Builds one routing context for a region.
  ///
  /// Resolved-lock hints are scoped to the active request: an uncontended read
  /// builds a context with both lists empty and never scans a core-wide cache.
  pub(super) fn context(
    &self,
    meta: &RegionMeta,
    budget: TimeoutBudget,
    now: Instant,
    route: ReadRoute<'_>,
    lock_cache: &RefCell<ResolvedLockCache>,
  ) -> KvResult<kvrpcpb::Context> {
    let peer = route.peer.or_else(|| {
      meta
        .select_peer(route.mode, self.transport.next_peer_cursor())
        .copied()
    });
    self.with_context_cfg(
      ContextInput {
        meta,
        budget,
        now,
        route,
        lock_cache,
      },
      |cfg| self.build_context(meta, peer, cfg),
    )
  }

  /// Returns cached wire bytes of the leader context, rebuilding only on a miss.
  pub(super) fn context_wire(
    &self,
    meta: &RegionMeta,
    budget: TimeoutBudget,
    now: Instant,
    route: ReadRoute<'_>,
    lock_cache: &RefCell<ResolvedLockCache>,
  ) -> KvResult<(Bytes, u64)> {
    let peer = route.peer.or_else(|| {
      meta
        .select_peer(route.mode, self.transport.next_peer_cursor())
        .copied()
    });
    self.with_context_cfg(
      ContextInput {
        meta,
        budget,
        now,
        route,
        lock_cache,
      },
      |cfg| {
        if let Some(kind) = cfg.budget.expired_kind(cfg.now) {
          return Err(KvError::Timeout(kind));
        }
        let remaining_ms = cfg.budget.remaining_ms(cfg.now).unwrap_or(0);
        let key = (cfg.resolved_lock_li.is_empty() && cfg.committed_lock_li.is_empty())
          .then(|| context_cache_key(self, meta, peer.as_ref(), &cfg));
        if let Some(key) = key
          && let Some(wire) = meta.cached_context(key)
        {
          return Ok((wire, remaining_ms));
        }
        let mut context = self.build_context(meta, peer, cfg)?;
        context.max_execution_duration_ms = 0;
        let wire = Bytes::from(context.encode_to_vec());
        if let Some(key) = key {
          meta.cache_context(key, wire.clone());
        }
        Ok((wire, remaining_ms))
      },
    )
  }

  /// Resolves one blocking lock into the active request's cache.
  pub(super) async fn resolve_locked(
    &self,
    lock_cache: &RefCell<ResolvedLockCache>,
    lock: &LockedKey,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<ResolveOutcome> {
    let caller_read_ts = lock_cache.borrow().read_ts();
    let ctx = ResolveCtx {
      cache: lock_cache,
      status: &self.status_cache,
      caller_read_ts,
      budget,
      now,
      abort: Some(self.abort()),
    };
    boxed_fut(|| resolve_with_cache(self, &ctx, lock)).await
  }

  /// Verifies an undetermined write through `CheckTxnStatus` on the primary.
  ///
  /// A lost `Prewrite`/`Commit` reply must never be replayed blindly; the
  /// primary status decides whether the transaction is still alive, committed
  /// or rolled back.
  pub(super) async fn verify_primary(
    &self,
    primary: Vec<u8>,
    lock_ts: u64,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<CheckTxnStatusResp> {
    verify_primary_with(self, primary, lock_ts, budget, now).await
  }

  /// Returns the adaptive window of one store.
  pub(super) fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.transport.window(store_id)
  }

  /// Converts one key error into the client error space.
  #[doc(hidden)]
  pub fn key_error(error: impl Borrow<kvrpcpb::KeyError>) -> KvError {
    let error = error.borrow();
    if let Some(lock) = error.locked.as_ref() {
      return KvError::KeyLocked(Box::new(LockedKey::from_info(lock)));
    }
    // A structured conflict carries the commit timestamp of the conflicting
    // writer. It wins over the compatible retryable text so the pessimistic
    // path can advance past that commit without a fresh timestamp. Only the
    // pessimistic-retry reason describes a lock attempt this client may retry.
    if let Some(conflict) = error.conflict.as_ref()
      && conflict.reason == kvrpcpb::WriteConflictReason::PessimisticRetry as i32
      && conflict.conflict_commit_ts != 0
    {
      return KvError::WriteConflict {
        conflict_ts: conflict.conflict_commit_ts,
      };
    }
    // Structured protobuf fields must win over the legacy retryable/abort
    // text: TiKV fills `retryable` alongside `txn_lock_not_found` and other
    // terminal errors, so reading the text first would hide the exact class.
    if error.deadlock.is_some() {
      return KvError::Deadlock;
    }
    if error.commit_ts_expired.is_some() {
      return KvError::CommitTsExpired;
    }
    if error.txn_not_found.is_some() {
      return KvError::TxnNotFound;
    }
    if error.txn_lock_not_found.is_some() {
      return KvError::TxnLockNotFound;
    }
    if error.primary_mismatch.is_some() {
      return KvError::PrimaryMismatch;
    }
    if error.lock_upgrade_conflict.is_some() {
      return KvError::LockUpgradeConflict;
    }
    if error.shared_lock_lost.is_some() {
      return KvError::SharedLockLost;
    }
    // A failed `NotExist` assertion is a unique constraint violation, not a
    // retryable write conflict: replaying the same write would fail again.
    if error.already_exist.is_some() {
      return KvError::AlreadyExist;
    }
    // A conflict without a usable pessimistic-retry commit timestamp keeps the
    // bounded plain retry instead of guessing from another field.
    if error.conflict.is_some()
      || error.assertion_failed.is_some()
      || error.commit_ts_too_large.is_some()
    {
      return KvError::Conflict;
    }
    if !error.retryable.is_empty() {
      return KvError::Conflict;
    }
    if !error.abort.is_empty() {
      return KvError::RegionError("tikv aborted the request");
    }
    KvError::RegionError("key error from tikv")
  }

  /// Recovers the routing cache inline and maps a region error.
  ///
  /// `NotLeader` and `EpochNotMatch` update the cache without a PD round trip;
  /// only an error without recovery data evicts the stale entry.
  pub(super) fn region_error(
    &self,
    meta: &RegionMeta,
    error: impl Borrow<errorpb::Error>,
  ) -> KvError {
    let error = error.borrow();
    // A protocol rejection is terminal: following the leader or refreshing the
    // region cache cannot make a store accept a version it does not implement.
    if let Some(incompatible) = error.incompatible_request.as_ref() {
      return KvError::incompatible(incompatible);
    }
    let recovery = match recover_region_error(&mut self.transport.cache().borrow_mut(), meta, error)
    {
      Ok(recovery) => recovery,
      Err(error) => return error,
    };
    match recovery {
      RegionRecovery::DataNotReady => KvError::DataNotReady,
      // Overload rejection keeps the route intact and is not a topology
      // failure, so outer regroup loops must not replay it as a stale region.
      RegionRecovery::Overloaded => KvError::Flow(FlowError::RetryExhausted),
      RegionRecovery::LeaderChanged => KvError::RegionError("region leader changed"),
      RegionRecovery::EpochChanged => KvError::RegionError("region epoch changed"),
      RegionRecovery::BucketChanged => KvError::RegionError("region bucket version changed"),
      RegionRecovery::Invalidated | RegionRecovery::Unrecovered => {
        KvError::RegionError("tikv region error")
      }
    }
  }
}

fn context_cache_key(
  client: &TiKvClient,
  meta: &RegionMeta,
  peer: Option<&metapb::Peer>,
  cfg: &ContextCfg<'_>,
) -> u128 {
  let mut hasher = ihash::IHasher::new();
  hasher.write_u64(cfg.cluster_id);
  hasher.write_u64(u64::from(client.keyspace_id().get()));
  hasher.write_u64(meta.id);
  hasher.write_u64(meta.epoch.conf_ver);
  hasher.write_u64(meta.epoch.version);
  hasher.write_u64(peer.map_or(0, |peer| peer.id));
  hasher.write_u64(peer.map_or(0, |peer| peer.store_id));
  hasher.write_u64(meta.term);
  hasher.write_u64(cfg.bucket_version);
  hasher.write_u64(cfg.txn_source);
  hasher.write_u64(cfg.read_mode.isolation_level() as u64);
  hasher.write_u64(u64::from(cfg.read_mode.is_follower()));
  hasher.write_u64(u64::from(cfg.read_mode.is_stale()));
  hasher.write_u64(u64::from(cfg.not_fill_cache));
  hasher.write_u64(cfg.override_priority);
  hasher.write_u64(u64::from(cfg.disk_full_allowed));
  hasher.write_u64(u64::from(cfg.is_retry_request));
  hasher.write_u64(u64::from(cfg.busy_threshold_ms));
  hasher.write(cfg.resource_group.as_bytes());
  hasher.write(cfg.request_source.as_bytes());
  hasher.finish_u128()
}
