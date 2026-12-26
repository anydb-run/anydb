//! Bounded deduplicated repair signaling and heal-plan inspection for `PoolCluster` (`SY1_43`).

use core::{
  future::poll_fn,
  mem::replace,
  task::{Poll, Waker},
};
use std::collections::VecDeque;

use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::PoolId;
use ihash::{HashSet, HashSetExt};

use crate::{
  catalog::{EntryKind, make_chunk_shard_key},
  cluster::PoolCluster,
  error::PoolResult,
  health::DriveHealth,
  types::{EcChunkHealSpec, EcObjHealPlan, PoolCodec, PoolState},
};

/// Default capacity of the bounded in-memory pending repair queue.
pub const DEFAULT_REPAIR_QUEUE_CAP: usize = 1024;

pub(crate) struct RepairQueue {
  cap: usize,
  queue: VecDeque<ObjKey>,
  dedup: HashSet<Box<str>>,
  recovery_sweep: bool,
  waiter: Option<Waker>,
}

impl Default for RepairQueue {
  fn default() -> Self {
    Self::new(DEFAULT_REPAIR_QUEUE_CAP)
  }
}

impl RepairQueue {
  pub(crate) fn new(cap: usize) -> Self {
    let cap = cap.max(1);
    Self {
      cap,
      queue: VecDeque::new(),
      dedup: HashSet::new(),
      recovery_sweep: false,
      waiter: None,
    }
  }

  pub(crate) fn push(&mut self, key: &ObjKey) -> bool {
    let raw: Box<str> = key.as_str().into();
    if self.dedup.contains(&raw) || self.queue.len() >= self.cap {
      return false;
    }
    self.dedup.insert(raw);
    self.queue.push_back(key.clone());
    if let Some(w) = self.waiter.take() {
      w.wake();
    }
    true
  }

  pub(crate) fn drain(&mut self, limit: usize) -> Vec<ObjKey> {
    let take = limit.min(self.queue.len());
    let mut out = Vec::with_capacity(take);
    for _ in 0..take {
      if let Some(key) = self.queue.pop_front() {
        self.dedup.remove(key.as_str());
        out.push(key);
      }
    }
    out
  }

  pub(crate) fn notify_sweep(&mut self) {
    self.recovery_sweep = true;
    if let Some(w) = self.waiter.take() {
      w.wake();
    }
  }

  pub(crate) const fn take_sweep(&mut self) -> bool {
    replace(&mut self.recovery_sweep, false)
  }

  pub(crate) fn is_signaled(&self) -> bool {
    !self.queue.is_empty() || self.recovery_sweep
  }

  pub(crate) fn set_waker(&mut self, waker: &Waker) {
    if self
      .waiter
      .as_ref()
      .is_none_or(|prev| !prev.will_wake(waker))
    {
      self.waiter = Some(waker.clone());
    }
  }
}

impl<B, M> PoolCluster<B, M> {
  /// Enqueues `key` for background EC shard verification/repair, ignoring duplicates or full queue.
  pub fn enqueue_repair_key(&self, key: &ObjKey) -> bool {
    self.state.borrow_mut().repair_queue.push(key)
  }

  /// Drains up to `limit` deduplicated object keys awaiting background EC repair.
  #[must_use]
  pub fn drain_repair_keys(&self, limit: usize) -> Vec<ObjKey> {
    self.state.borrow_mut().repair_queue.drain(limit)
  }

  /// Returns the number of queued object keys waiting for background repair.
  #[must_use]
  pub fn pending_repair_cnt(&self) -> usize {
    self.state.borrow().repair_queue.queue.len()
  }

  /// Requests an incremental background sweep (typically after a degraded drive recovers).
  pub fn notify_recovery_sweep(&self) {
    self.state.borrow_mut().repair_queue.notify_sweep();
  }

  /// Consumes the pending drive-recovery sweep notification flag.
  #[must_use]
  pub fn take_recovery_sweep(&self) -> bool {
    self.state.borrow_mut().repair_queue.take_sweep()
  }

  /// Returns all registered pool identifiers in catalog attachment order.
  #[must_use]
  pub fn pool_id_li(&self) -> Vec<PoolId> {
    self
      .state
      .borrow()
      .pool_li
      .iter()
      .map(|p| p.pool_id)
      .collect()
  }

  /// Suspends without polling until a repair key is queued or a drive recovery sweep is signaled.
  pub async fn wait_repair_or_sweep(&self) {
    poll_fn(|cx| {
      let mut st = self.state.borrow_mut();
      if st.repair_queue.is_signaled() {
        Poll::Ready(())
      } else {
        st.repair_queue.set_waker(cx.waker());
        Poll::Pending
      }
    })
    .await;
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Resolves a committed non-inline EC object's chunk and shard layout for background healing.
  ///
  /// Returns `Ok(None)` when `key` is missing, tombstoned, inline, decommissioned, or non-EC.
  pub async fn inspect_ec_heal_plan(&self, key: &ObjKey) -> PoolResult<Option<EcObjHealPlan<B>>> {
    let Some(entry) = self.load_latest_entry(key).await? else {
      return Ok(None);
    };
    if entry.kind != EntryKind::Live || entry.inline_data.is_some() {
      return Ok(None);
    }
    let loc = entry.loc;
    let (profile, drive_li, all_online, all_healthy) = {
      let st = self.state.borrow();
      let Some(&pool_idx) = st.pool_idx_map.get(&loc.pool_id) else {
        return Ok(None);
      };
      let pool = &st.pool_li[pool_idx];
      if pool.state == PoolState::Decommissioned {
        return Ok(None);
      }
      let PoolCodec::Ec(ec) = &pool.codec else {
        return Ok(None);
      };
      let Some(&set_idx) = pool.set_idx_map.get(&loc.set_id) else {
        return Ok(None);
      };
      let set = &pool.set_li[set_idx];
      let mut all_online = true;
      let mut all_healthy = true;
      let mut drives = Vec::with_capacity(set.drive_li.len());
      for drv in &set.drive_li {
        all_online &= drv.online;
        let open = st
          .health_map
          .get(drv.endpoint.as_ref())
          .is_some_and(|h| h.health() == DriveHealth::CircuitOpen);
        all_healthy &= drv.online && !open;
        drives.push(drv.store.clone());
      }
      (ec.profile(), drives, all_online, all_healthy)
    };
    let total = profile.total_cnt();
    if drive_li.len() != total {
      return Ok(None);
    }
    let stored_lens: Vec<usize> = if entry.chunks.is_empty() {
      vec![loc.orig_len as usize]
    } else {
      entry.chunks.iter().map(|c| c.stored_len as usize).collect()
    };
    let mut chunks = Vec::with_capacity(stored_lens.len());
    for (chunk_idx, stored_len) in stored_lens.into_iter().enumerate() {
      let mut shard_key_li = Vec::with_capacity(total);
      for shard_idx in 0..total {
        shard_key_li.push(make_chunk_shard_key(
          loc.pool_id,
          loc.set_id,
          loc.version,
          chunk_idx,
          key,
          shard_idx,
        )?);
      }
      chunks.push(EcChunkHealSpec {
        chunk_idx,
        stored_len,
        shard_key_li,
      });
    }
    Ok(Some(EcObjHealPlan {
      version: loc.version,
      profile,
      drive_li,
      all_online,
      all_healthy,
      chunks,
    }))
  }
}
