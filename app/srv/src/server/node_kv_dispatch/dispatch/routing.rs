//! Internal shard resolution, on-demand acquisition, and mailbox forwarding for [`NodeCoreKvDispatch`].

use anydb_kv_rpc::KvRpcErr;
use anydb_spi_type::ShardId;
use hio_chan::{MAsyncTx, mpmc};
use hio_exec::try_now_ms;
use ihash::{HashMap, HashMapExt};

use super::{
  super::{auth::KvMeshCmd, shard_owner_core},
  CoreKvRes, KvReply, NodeCoreKvDispatch,
  stop::{
    COLD_REPLY_POOL_CAP, HOT_REPLY_POOL_CAP, is_shard_drained_cached,
    pooled_raw_reply_channel_with_cap, pooled_reply_channel_with_cap, recv_oneshot_cached,
    send_stop_cached,
  },
};
use crate::server::node_kv::{AcquireErr, CoreLeaseCmd};

const NOT_DRAINED_TTL_MS: u64 = 25;
const NOT_DRAINED_CAP: usize = 256;

type NotDrainedKey = (u64, Option<u64>);

/// Target core, shard, and reply pool capacity for [`NodeCoreKvDispatch::forward_chan`].
#[derive(Clone, Copy)]
pub(super) struct ForwardTarget {
  pub(super) core: usize,
  pub(super) shard: ShardId,
  pub(super) pool_cap: usize,
}

/// Bounded short-lived negative cache for shards already known to be drained locally.
pub struct NotDrainedCache {
  entry_map: HashMap<NotDrainedKey, u64>,
  cap: usize,
}

impl Default for NotDrainedCache {
  fn default() -> Self {
    Self::with_cap(NOT_DRAINED_CAP)
  }
}

impl NotDrainedCache {
  /// Creates a cache that holds at most `cap` entries.
  pub fn with_cap(cap: usize) -> Self {
    let cap = cap.max(1);
    Self {
      entry_map: HashMap::with_capacity(cap),
      cap,
    }
  }

  /// Returns whether `key` was probed recently enough to skip a drained re-check.
  pub fn is_cached(&self, key: &(u64, Option<u64>), now_ms: u64) -> bool {
    self
      .entry_map
      .get(key)
      .is_some_and(|deadline_ms| now_ms < *deadline_ms)
  }

  /// Records a successful drained probe at `now_ms`, evicting stale or oldest entries at cap.
  pub fn remember(&mut self, key: (u64, Option<u64>), now_ms: u64) {
    let deadline_ms = now_ms.saturating_add(NOT_DRAINED_TTL_MS);
    if let Some(deadline) = self.entry_map.get_mut(&key) {
      *deadline = deadline_ms;
      return;
    }
    if self.entry_map.len() >= self.cap {
      self.entry_map.retain(|_, deadline| *deadline > now_ms);
      if self.entry_map.len() >= self.cap {
        let oldest = self
          .entry_map
          .iter()
          .min_by_key(|(_, deadline)| **deadline)
          .map(|(stale, _)| *stale);
        if let Some(stale) = oldest {
          self.entry_map.remove(&stale);
        }
      }
    }
    self.entry_map.insert(key, deadline_ms);
  }

  /// Returns the number of entries currently retained by the cache.
  pub fn len(&self) -> usize {
    self.entry_map.len()
  }

  /// Returns whether the cache currently retains no entries.
  pub fn is_empty(&self) -> bool {
    self.entry_map.is_empty()
  }
}

impl NodeCoreKvDispatch {
  async fn send_stop<T: Send>(&self, tx: &MAsyncTx<mpmc::Ring<T>>, msg: T) -> bool {
    send_stop_cached(tx, msg, &self.mesh_stopped_rx, &self.stop_signal).await
  }

  async fn resolve_or_acquire_core(&self, shard: ShardId) -> CoreKvRes<usize> {
    if self.total_cores > 1 {
      let (reply_tx, reply_rx) = pooled_reply_channel_with_cap::<Option<usize>>(HOT_REPLY_POOL_CAP);
      if !self
        .send_stop(
          &self.mesh_tx,
          KvMeshCmd::LookupShard {
            shard_id: shard.0,
            reply: reply_tx,
          },
        )
        .await
      {
        return Err(KvRpcErr::NotHeld(shard));
      }
      if let Some(Ok(Some(core))) =
        recv_oneshot_cached(reply_rx, &self.mesh_stopped_rx, &self.stop_signal).await
      {
        if core != self.local_core {
          self.remote_core_cache.borrow_mut().insert(shard.0, core);
        }
        return Ok(core);
      }
    }
    let owner_core = shard_owner_core(shard.0, self.total_cores);
    let Some(ctrl_tx) = self.ctrl_tx_li.get(owner_core) else {
      return Err(KvRpcErr::NotHeld(shard));
    };
    // Only acquire on demand when authoritative topology assigns `shard` to `self_node` (IF146).
    let (owner, ep_opt) = match self.topo.shard_owner(shard).await {
      Ok(Some(pair)) => pair,
      Ok(None) => {
        log::warn!(
          "shard {} not held: no topo owner (self={})",
          shard.0,
          self.self_node
        );
        return Err(KvRpcErr::NotHeld(shard));
      }
      Err(err) => {
        log::warn!("shard {} topo lookup unavailable: {err}", shard.0);
        return Err(KvRpcErr::Unavailable(err.to_string().into()));
      }
    };
    if owner != self.self_node {
      log::warn!(
        "shard {} not held: topo owner={} self={}",
        shard.0,
        owner,
        self.self_node
      );
      return Err(KvRpcErr::NotHeld(shard));
    }
    let cache_key = (shard.0, ep_opt.map(|e| e.0));
    let now_ms = try_now_ms().ok();
    let cached_not_drained =
      now_ms.is_some_and(|now| self.not_drained_cache.borrow().is_cached(&cache_key, now));
    if !cached_not_drained {
      if is_shard_drained_cached(
        &self.mesh_tx,
        &self.mesh_stopped_rx,
        &self.stop_signal,
        shard.0,
        ep_opt,
      )
      .await
      {
        log::warn!(
          "shard {} not held: drained on core {}",
          shard.0,
          self.local_core
        );
        return Err(KvRpcErr::NotHeld(shard));
      }
      if let Some(now) = now_ms {
        self.not_drained_cache.borrow_mut().remember(cache_key, now);
      }
    }
    let (acq_tx, acq_rx) =
      pooled_raw_reply_channel_with_cap::<Result<u64, AcquireErr>>(COLD_REPLY_POOL_CAP);
    if !self
      .send_stop(
        ctrl_tx,
        CoreLeaseCmd::AcquireOnDemand {
          shard_id: shard.0,
          reply: acq_tx,
        },
      )
      .await
    {
      log::warn!("shard {} acquire ctrl closed on core {owner_core}", shard.0);
      return Err(KvRpcErr::Unavailable(
        format!("shard {} acquire ctrl closed", shard.0).into(),
      ));
    }
    match recv_oneshot_cached(acq_rx, &self.mesh_stopped_rx, &self.stop_signal).await {
      Some(Ok(_)) => {
        if owner_core != self.local_core {
          self
            .remote_core_cache
            .borrow_mut()
            .insert(shard.0, owner_core);
        }
        Ok(owner_core)
      }
      Some(Err(err)) => {
        log::warn!(
          "shard {} acquire failed on core {owner_core} (self={}): {err}",
          shard.0,
          self.self_node
        );
        Err(err.into_kv_rpc_err(shard))
      }
      None => {
        log::warn!("shard {} acquire interrupted on core {owner_core}", shard.0);
        Err(KvRpcErr::Unavailable(
          format!("shard {} acquire interrupted", shard.0).into(),
        ))
      }
    }
  }

  pub(super) async fn target_core(&self, shard: ShardId) -> CoreKvRes<usize> {
    if self.mgr.lease(shard).is_some() {
      return Ok(self.local_core);
    }
    if self.total_cores > 1
      && let Some(cached) = self.remote_core_cache.borrow().get(&shard.0).copied()
      && cached != self.local_core
    {
      return Ok(cached);
    }
    self.resolve_or_acquire_core(shard).await
  }

  pub(super) async fn forward_chan<C: Send, R: Send + 'static>(
    &self,
    tx_li: &[MAsyncTx<mpmc::Ring<C>>],
    target: ForwardTarget,
    make: impl FnOnce(KvReply<R>) -> C,
    missing_reply: KvRpcErr,
  ) -> CoreKvRes<R> {
    let res = if let Some(tx) = tx_li.get(target.core) {
      let (rtx, rrx) = pooled_reply_channel_with_cap::<R>(target.pool_cap);
      if self.send_stop(tx, make(rtx)).await {
        recv_oneshot_cached(rrx, &self.mesh_stopped_rx, &self.stop_signal)
          .await
          .unwrap_or(Err(missing_reply))
      } else {
        Err(KvRpcErr::NotHeld(target.shard))
      }
    } else {
      Err(KvRpcErr::NotHeld(target.shard))
    };
    if matches!(res, Err(KvRpcErr::NotHeld(_))) {
      self.remote_core_cache.borrow_mut().remove(&target.shard.0);
    }
    res
  }

  pub(super) fn notify_commit_wake(&self) {
    if let Some(wake) = &self.commit_wake {
      wake.notify_one();
    }
  }

  /// Requests a fenced reopen on the owning core when a shard-local error proves that
  /// the engine can no longer clear its uncertain commit floor by an exact retry.
  pub(super) fn maybe_request_fenced_reopen<T>(
    &self,
    shard: ShardId,
    core: usize,
    res: &CoreKvRes<T>,
  ) {
    let Err(KvRpcErr::KeyLocked | KvRpcErr::Timeout | KvRpcErr::Undetermined) = res else {
      return;
    };
    // Only the owning core holds the shard locally; a forwarding core cannot inspect the
    // engine state and relies on the owning lease loop guard instead.
    if core == self.local_core && !self.mgr.shard_needs_fenced_reopen(shard) {
      return;
    }
    let Some(ctrl_tx) = self.ctrl_tx_li.get(core) else {
      log::warn!(
        "shard {} fenced reopen has no ctrl channel on core {core}",
        shard.0
      );
      return;
    };
    if ctrl_tx
      .try_send(CoreLeaseCmd::ReopenFenced { shard_id: shard.0 })
      .is_err()
    {
      log::debug!(
        "shard {} fenced reopen request dropped on core {core}",
        shard.0
      );
    }
  }

  pub(super) async fn on_local_not_held(&self, shard: ShardId) {
    self.remote_core_cache.borrow_mut().remove(&shard.0);
    if self.mgr.lease(shard).is_none() {
      let _ = self
        .send_stop(
          &self.mesh_tx,
          KvMeshCmd::RemoveShardIfCore {
            shard_id: shard.0,
            core_idx: self.local_core,
          },
        )
        .await;
    }
  }
}
