//! Per-core shared shutdown watcher eliminating per-RPC `MAsyncRx<mpmc::Null>` polls.

use core::{
  any::{Any, TypeId},
  cell::{Cell, RefCell},
  num::NonZeroUsize,
};
use std::rc::Rc;

use anydb_kv_rpc::KvRpcErr;
use anydb_spi_type::Epoch;
use hio_chan::{
  MAsyncRx, MAsyncTx, TryRecvErr, TrySendErr, mpmc,
  oneshot::{self, OneshotPool, OneshotRx, OneshotTx},
};
use hio_exec::{
  Either, JoinHandle, RECLAIM_INTERVAL_NS, select, try_cached_now_ns, try_now_ns,
  try_register_reclaim, try_spawn_local,
};
use hio_sync::Notify;
use hio_trait::ReclaimHook;
use ihash::{HashMap, HashMapExt};

use super::super::auth::KvMeshCmd;

pub(crate) const HOT_REPLY_POOL_CAP: usize = 256;
pub(crate) const COLD_REPLY_POOL_CAP: usize = 16;
const HOT_REPLY_IDLE_KEEP: usize = 16;
const COLD_REPLY_IDLE_KEEP: usize = 4;
const REPLY_POOL_DRAIN_NS: u64 = 60 * 1_000_000_000;

/// Single-use cross-core KV command reply sender backed by a pooled oneshot channel.
pub struct KvReply<T: Send>(Cell<Option<OneshotTx<Result<T, KvRpcErr>>>>);

impl<T: Send> KvReply<T> {
  /// Sends the command result once, preserving the `try_send` interface for mailbox handlers.
  #[inline]
  pub fn try_send(&self, val: Result<T, KvRpcErr>) -> Result<(), TrySendErr<Result<T, KvRpcErr>>> {
    let Some(tx) = self.0.take() else {
      return Err(TrySendErr::Closed(val));
    };
    tx.send(val).map_err(|err| TrySendErr::Closed(err.0))
  }
}

/// Single-use cross-core control reply sender backed by a pooled raw oneshot channel.
pub struct PooledReply<T: Send>(Cell<Option<OneshotTx<T>>>);

impl<T: Send> PooledReply<T> {
  /// Sends the raw reply once, preserving the `try_send` interface for control handlers.
  #[inline]
  pub fn try_send(&self, val: T) -> Result<(), TrySendErr<T>> {
    let Some(tx) = self.0.take() else {
      return Err(TrySendErr::Closed(val));
    };
    tx.send(val).map_err(|err| TrySendErr::Closed(err.0))
  }
}

struct ReplyPoolEntry {
  pool: Box<dyn Any>,
  cap: usize,
  last_used_ns: u64,
  cached_len: fn(&dyn Any) -> usize,
  trim_to: fn(&dyn Any, usize) -> usize,
}

#[derive(Default)]
struct ReplyPoolState {
  map: HashMap<TypeId, ReplyPoolEntry>,
  reclaim_armed: bool,
}

thread_local! {
  static REPLY_POOLS: RefCell<Option<ReplyPoolState>> = const { RefCell::new(None) };
}

fn cached_len_of<P: Send + 'static>(pool: &dyn Any) -> usize {
  pool
    .downcast_ref::<OneshotPool<P>>()
    .map_or(0, OneshotPool::cached_len)
}

fn trim_to_of<P: Send + 'static>(pool: &dyn Any, keep: usize) -> usize {
  pool
    .downcast_ref::<OneshotPool<P>>()
    .map_or(0, |pool| pool.trim_to(keep))
}

#[inline]
fn current_now_ns() -> u64 {
  try_cached_now_ns()
    .or_else(|| try_now_ns().ok())
    .unwrap_or(0)
}

fn reclaim_reply_pools(now_ns: u64) {
  REPLY_POOLS.with(|cell| {
    let mut guard = cell.borrow_mut();
    let Some(state) = guard.as_mut() else {
      return;
    };
    let mut removed = false;
    state.map.retain(|_, entry| {
      let idle_ns = now_ns.saturating_sub(entry.last_used_ns);
      if idle_ns >= REPLY_POOL_DRAIN_NS {
        (entry.trim_to)(&*entry.pool, 0);
        if (entry.cached_len)(&*entry.pool) == 0 {
          removed = true;
          return false;
        }
      } else if idle_ns >= RECLAIM_INTERVAL_NS {
        let keep = if entry.cap >= HOT_REPLY_POOL_CAP {
          HOT_REPLY_IDLE_KEEP
        } else {
          COLD_REPLY_IDLE_KEEP
        };
        (entry.trim_to)(&*entry.pool, keep);
      }
      true
    });
    if removed {
      state.map.shrink_to_fit();
    }
  });
}

#[inline]
fn reply_pools_has_reclaim() -> bool {
  REPLY_POOLS.with(|cell| {
    cell
      .borrow()
      .as_ref()
      .is_some_and(|state| !state.map.is_empty())
  })
}

struct ReplyPoolReclaim;

impl Drop for ReplyPoolReclaim {
  fn drop(&mut self) {
    let _ = REPLY_POOLS.try_with(|cell| {
      if let Ok(mut guard) = cell.try_borrow_mut()
        && let Some(state) = guard.as_mut()
      {
        state.reclaim_armed = false;
      }
    });
  }
}

impl ReclaimHook for ReplyPoolReclaim {
  fn on_reclaim(&self, now_ns: u64) {
    reclaim_reply_pools(now_ns);
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    reply_pools_has_reclaim()
  }
}

fn pooled_oneshot_channel<P: Send + 'static>(pool_cap: usize) -> (OneshotTx<P>, OneshotRx<P>) {
  let Some(cap) = NonZeroUsize::new(pool_cap) else {
    return oneshot::channel();
  };
  let key = TypeId::of::<P>();
  let now_ns = current_now_ns();
  let (pair, need_arm) = REPLY_POOLS.with(|cell| {
    let mut guard = cell.borrow_mut();
    let state = guard.get_or_insert_with(ReplyPoolState::default);
    let pair = if let Some(entry) = state.map.get_mut(&key)
      && let Some(pool) = entry.pool.downcast_ref::<OneshotPool<P>>()
    {
      entry.last_used_ns = now_ns;
      entry.cap = entry.cap.max(cap.get());
      pool.channel()
    } else {
      let pool = OneshotPool::<P>::new(cap);
      let pair = pool.channel();
      state.map.insert(
        key,
        ReplyPoolEntry {
          pool: Box::new(pool),
          cap: cap.get(),
          last_used_ns: now_ns,
          cached_len: cached_len_of::<P>,
          trim_to: trim_to_of::<P>,
        },
      );
      pair
    };
    (pair, !state.reclaim_armed)
  });
  if need_arm && try_register_reclaim(Rc::new(ReplyPoolReclaim)).is_ok() {
    REPLY_POOLS.with(|cell| {
      if let Some(state) = cell.borrow_mut().as_mut() {
        state.reclaim_armed = true;
      }
    });
  }
  pair
}

pub(crate) fn pooled_reply_channel_with_cap<T: Send + 'static>(
  pool_cap: usize,
) -> (KvReply<T>, OneshotRx<Result<T, KvRpcErr>>) {
  let (tx, rx) = pooled_oneshot_channel::<Result<T, KvRpcErr>>(pool_cap);
  (KvReply(Cell::new(Some(tx))), rx)
}

pub(crate) fn pooled_raw_reply_channel_with_cap<T: Send + 'static>(
  pool_cap: usize,
) -> (PooledReply<T>, OneshotRx<T>) {
  let (tx, rx) = pooled_oneshot_channel::<T>(pool_cap);
  (PooledReply(Cell::new(Some(tx))), rx)
}

pub(in crate::server) struct MeshStopSignal {
  rx: MAsyncRx<mpmc::Null>,
  stopped: Cell<bool>,
  notify: Notify,
  watcher: RefCell<Option<JoinHandle<()>>>,
}

impl Drop for MeshStopSignal {
  fn drop(&mut self) {
    if let Some(handle) = self.watcher.borrow_mut().take() {
      handle.abort();
    }
  }
}

impl MeshStopSignal {
  pub(in crate::server) fn new(rx: MAsyncRx<mpmc::Null>) -> Rc<Self> {
    Rc::new(Self {
      rx,
      stopped: Cell::new(false),
      notify: Notify::new(),
      watcher: RefCell::new(None),
    })
  }

  fn is_stopped(&self) -> bool {
    if self.stopped.get() {
      return true;
    }
    if self.rx.is_closed() {
      self.stopped.set(true);
      return true;
    }
    false
  }

  fn ensure_watcher(this: &Rc<Self>) -> bool {
    if this.watcher.borrow().is_some() {
      return true;
    }
    let sig = Rc::downgrade(this);
    let rx = this.rx.clone();
    let Ok(handle) = try_spawn_local(async move {
      let _ = rx.recv().await;
      if let Some(sig) = sig.upgrade() {
        sig.stopped.set(true);
        sig.notify.notify_waiter_li();
      }
    }) else {
      return false;
    };
    *this.watcher.borrow_mut() = Some(handle);
    true
  }

  async fn wait(this: &Rc<Self>) {
    if this.is_stopped() {
      return;
    }
    if !Self::ensure_watcher(this) {
      let _ = this.rx.recv().await;
      this.stopped.set(true);
      return;
    }
    while !this.is_stopped() {
      this.notify.notified().await;
    }
  }
}

pub(in crate::server) async fn is_shard_drained(
  mesh_tx: &MAsyncTx<mpmc::Ring<KvMeshCmd>>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
  shard_id: u64,
  current_epoch: Option<Epoch>,
) -> bool {
  let (reply, rx) = pooled_reply_channel_with_cap::<bool>(HOT_REPLY_POOL_CAP);
  if !send_stop_aware(
    mesh_tx,
    KvMeshCmd::IsDrained {
      shard_id,
      current_epoch: current_epoch.map(|e| e.0),
      reply,
    },
    stopped_rx,
  )
  .await
  {
    return true;
  }
  recv_oneshot_stop_aware(rx, stopped_rx)
    .await
    .and_then(|res| res.ok())
    .unwrap_or(true)
}

pub(super) async fn send_stop_aware<T: Send>(
  tx: &MAsyncTx<mpmc::Ring<T>>,
  msg: T,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> bool {
  if stopped_rx.is_closed() {
    return false;
  }
  let msg = match tx.try_send(msg) {
    Ok(()) => return true,
    Err(TrySendErr::Closed(_)) => return false,
    Err(TrySendErr::Full(msg)) => msg,
  };
  matches!(
    select(stopped_rx.recv(), tx.send(msg)).await,
    Either::Right(Ok(()))
  )
}

async fn recv_oneshot_stop_aware<T: Send>(
  mut rx: OneshotRx<T>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> Option<T> {
  if stopped_rx.is_closed() {
    return None;
  }
  match rx.try_recv() {
    Ok(val) => return Some(val),
    Err(TryRecvErr::Closed) => return None,
    Err(TryRecvErr::Empty) => {}
  }
  match select(stopped_rx.recv(), rx).await {
    Either::Left(_) => None,
    Either::Right(res) => res.ok(),
  }
}

pub(super) async fn send_stop_cached<T: Send>(
  tx: &MAsyncTx<mpmc::Ring<T>>,
  msg: T,
  stopped_rx: &MAsyncRx<mpmc::Null>,
  stop_signal: &Rc<MeshStopSignal>,
) -> bool {
  if stopped_rx.is_closed() {
    return false;
  }
  let msg = match tx.try_send(msg) {
    Ok(()) => return true,
    Err(TrySendErr::Closed(_)) => return false,
    Err(TrySendErr::Full(msg)) => msg,
  };
  matches!(
    select(MeshStopSignal::wait(stop_signal), tx.send(msg)).await,
    Either::Right(Ok(()))
  )
}

pub(super) async fn recv_oneshot_cached<T: Send>(
  mut rx: OneshotRx<T>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
  stop_signal: &Rc<MeshStopSignal>,
) -> Option<T> {
  if stopped_rx.is_closed() {
    return None;
  }
  match rx.try_recv() {
    Ok(val) => return Some(val),
    Err(TryRecvErr::Closed) => return None,
    Err(TryRecvErr::Empty) => {}
  }
  match select(MeshStopSignal::wait(stop_signal), rx).await {
    Either::Left(()) => None,
    Either::Right(res) => res.ok(),
  }
}

pub(super) async fn is_shard_drained_cached(
  mesh_tx: &MAsyncTx<mpmc::Ring<KvMeshCmd>>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
  stop_signal: &Rc<MeshStopSignal>,
  shard_id: u64,
  current_epoch: Option<Epoch>,
) -> bool {
  let (reply, rx) = pooled_reply_channel_with_cap::<bool>(HOT_REPLY_POOL_CAP);
  if !send_stop_cached(
    mesh_tx,
    KvMeshCmd::IsDrained {
      shard_id,
      current_epoch: current_epoch.map(|e| e.0),
      reply,
    },
    stopped_rx,
    stop_signal,
  )
  .await
  {
    return true;
  }
  recv_oneshot_cached(rx, stopped_rx, stop_signal)
    .await
    .and_then(|res| res.ok())
    .unwrap_or(true)
}

#[cfg(test)]
mod tests {
  use hio_exec::CoreContext;

  use super::*;

  #[derive(Debug)]
  struct HotTag;

  #[derive(Debug)]
  struct ColdTag;

  #[test]
  fn reply_pools_short_idle_trim_and_60s_drain_to_tickless() {
    REPLY_POOLS.with(|cell| {
      *cell.borrow_mut() = None;
    });
    let ctx = CoreContext::with_now_ns(RECLAIM_INTERVAL_NS);
    let _guard = ctx.enter();

    let hot_pairs: Vec<_> = (0..24)
      .map(|_| pooled_oneshot_channel::<HotTag>(HOT_REPLY_POOL_CAP))
      .collect();
    for (tx, rx) in hot_pairs {
      tx.send(HotTag).expect("send hot");
      let _ = rx.recv().expect("recv hot");
    }

    let cold_pairs: Vec<_> = (0..8)
      .map(|_| pooled_oneshot_channel::<ColdTag>(COLD_REPLY_POOL_CAP))
      .collect();
    for (tx, rx) in cold_pairs {
      tx.send(ColdTag).expect("send cold");
      let _ = rx.recv().expect("recv cold");
    }

    assert!(reply_pools_has_reclaim());

    ctx.advance_time(2 * RECLAIM_INTERVAL_NS);
    REPLY_POOLS.with(|cell| {
      let guard = cell.borrow();
      let state = guard.as_ref().expect("state");
      let hot = state.map.get(&TypeId::of::<HotTag>()).expect("hot entry");
      assert_eq!((hot.cached_len)(&*hot.pool), HOT_REPLY_IDLE_KEEP);
      let cold = state.map.get(&TypeId::of::<ColdTag>()).expect("cold entry");
      assert_eq!((cold.cached_len)(&*cold.pool), COLD_REPLY_IDLE_KEEP);
    });
    assert!(reply_pools_has_reclaim());

    ctx.advance_time(RECLAIM_INTERVAL_NS + REPLY_POOL_DRAIN_NS);
    REPLY_POOLS.with(|cell| {
      let guard = cell.borrow();
      let state = guard.as_ref().expect("state");
      assert!(state.map.is_empty());
      assert_eq!(state.map.capacity(), 0);
    });
    assert!(!reply_pools_has_reclaim());
  }
}
