//! Remote KV RPC client, 2PC coordinator transaction, and bounded concurrent fanout (`P02`).

use core::future::Future;
#[cfg(feature = "role-kv")]
use core::time::Duration;
#[cfg(feature = "role-kv")]
use std::time::Instant;
use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  mem,
  rc::Rc,
};

use anydb_kv_rpc::{ClusterTxnCoord, KvLocalStore, KvRpcClient, KvRpcErr, map_rpc_to_kv_err};
use anydb_spi_kv::{KvErr, KvResult, ShardFence, WriteItem};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::{PlatDriver, try_spawn_local};
#[cfg(feature = "role-kv")]
use hio_chan::{MAsyncTx, mpmc};
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, SysWallClock};
#[cfg(feature = "role-kv")]
use ihash::{HashMap, HashMapExt};

#[cfg(feature = "role-kv")]
use super::node_topo::NodeShardCtrlCmd;

mod scan;
mod txn;
mod unlock_bg;

pub(super) use scan::push_ordered_into_batch;
pub use txn::RemoteKvTxn;
use unlock_bg::PendingUnlockQueue;

const MAX_KEY_LEN: usize = 4096;
pub(super) const MAX_SHARD_CONCURRENCY: usize = 16;

struct CancelFlagGuard {
  flag: Rc<Cell<bool>>,
  armed: bool,
}

impl CancelFlagGuard {
  fn new(flag: Rc<Cell<bool>>) -> Self {
    Self { flag, armed: true }
  }

  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl Drop for CancelFlagGuard {
  fn drop(&mut self) {
    if self.armed {
      self.flag.set(true);
    }
  }
}

type IndexedQueue<T> = Rc<RefCell<VecDeque<(usize, T)>>>;
type IndexedResultVec<R> = Rc<RefCell<Vec<Option<R>>>>;

/// Runs `items` with at most `max_conc` concurrent local tasks on the `hio` reactor without `O(S^2)` polling.
pub(super) async fn run_bounded<T, R, F, Fut>(items: Vec<T>, max_conc: usize, worker: F) -> Vec<R>
where
  T: 'static,
  R: 'static,
  F: Fn(T) -> Fut + 'static,
  Fut: Future<Output = R> + 'static,
{
  let total = items.len();
  if total == 0 {
    return Vec::new();
  }
  if total == 1 {
    let Some(first) = items.into_iter().next() else {
      return Vec::new();
    };
    return vec![worker(first).await];
  }

  let worker_cnt = total.min(max_conc.max(1));
  let queue: IndexedQueue<T> = Rc::new(RefCell::new(items.into_iter().enumerate().collect()));
  let results: IndexedResultVec<R> = Rc::new(RefCell::new((0..total).map(|_| None).collect()));
  let worker_fn = Rc::new(worker);
  let cancelled = Rc::new(Cell::new(false));
  let mut guard = CancelFlagGuard::new(Rc::clone(&cancelled));

  let mut handles = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let q = Rc::clone(&queue);
    let out = Rc::clone(&results);
    let f = Rc::clone(&worker_fn);
    let stop = Rc::clone(&cancelled);
    match try_spawn_local(async move {
      loop {
        if stop.get() {
          break;
        }
        let next = q.borrow_mut().pop_front();
        let Some((idx, item)) = next else {
          break;
        };
        let res = f(item).await;
        out.borrow_mut()[idx] = Some(res);
      }
    }) {
      Ok(handle) => handles.push(handle),
      Err(_) => break,
    }
  }

  if handles.is_empty() {
    loop {
      let next = queue.borrow_mut().pop_front();
      let Some((idx, item)) = next else {
        break;
      };
      let res = worker_fn(item).await;
      results.borrow_mut()[idx] = Some(res);
    }
  } else {
    for handle in handles {
      let _ = handle.await;
    }
  }
  guard.disarm();
  let slots = mem::take(&mut *results.borrow_mut());
  slots.into_iter().flatten().collect()
}

pub(super) fn map_rpc_err_with_fences(err: KvRpcErr, fence_li: &[ShardFence]) -> KvErr {
  let actual = match &err {
    KvRpcErr::StaleEpoch { shard, .. } => fence_li
      .iter()
      .find(|f| f.shard == *shard)
      .map_or(Epoch::new(0), |f| f.epoch),
    _ => Epoch::new(0),
  };
  map_rpc_to_kv_err(err, actual)
}

/// Shared remote KV client and 2PC coordinator for query-only / stateless cores.
pub struct RemoteKvStore<S: KvLocalStore + 'static = super::kv_adapter::NodeLocalKv> {
  pub(super) client: Rc<KvRpcClient<PlatDriver, S>>,
  pub(super) coord: Rc<ClusterTxnCoord<PlatDriver, S, SysWallClock>>,
  pub(super) clock: Rc<HlcClock<SysWallClock>>,
  pub(super) now_ms: Rc<Cell<u64>>,
  pending_unlock_q: Rc<RefCell<PendingUnlockQueue>>,
  #[cfg(feature = "role-kv")]
  shard_ctrl_tx: Option<MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
  #[cfg(feature = "role-kv")]
  acquire_nudge_until: Rc<RefCell<HashMap<u64, Instant>>>,
}

impl<S: KvLocalStore + 'static> Clone for RemoteKvStore<S> {
  fn clone(&self) -> Self {
    Self {
      client: Rc::clone(&self.client),
      coord: Rc::clone(&self.coord),
      clock: Rc::clone(&self.clock),
      now_ms: Rc::clone(&self.now_ms),
      pending_unlock_q: Rc::clone(&self.pending_unlock_q),
      #[cfg(feature = "role-kv")]
      shard_ctrl_tx: self.shard_ctrl_tx.clone(),
      #[cfg(feature = "role-kv")]
      acquire_nudge_until: Rc::clone(&self.acquire_nudge_until),
    }
  }
}

impl<S: KvLocalStore + 'static> RemoteKvStore<S> {
  /// Constructs a remote KV store backed by `client` and its `ClusterRouter`.
  pub fn new(client: Rc<KvRpcClient<PlatDriver, S>>) -> KvResult<Self> {
    let clock = Rc::new(
      HlcClock::new(SysWallClock, DEFAULT_MAX_DRIFT_MS)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?,
    );
    let init_now = hio_exec::try_now_ms()
      .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
    let now_ms = Rc::new(Cell::new(init_now));
    let coord = Rc::new(ClusterTxnCoord::new(
      Rc::clone(&client),
      Rc::clone(&clock),
      Rc::clone(&now_ms),
    ));
    Ok(Self {
      client,
      coord,
      clock,
      now_ms,
      pending_unlock_q: Rc::new(RefCell::new(PendingUnlockQueue::default())),
      #[cfg(feature = "role-kv")]
      shard_ctrl_tx: None,
      #[cfg(feature = "role-kv")]
      acquire_nudge_until: Rc::new(RefCell::new(HashMap::new())),
    })
  }

  /// Attaches the node-local shard control sender so missing local shard fences can trigger
  /// immediate on-demand lease acquisition instead of waiting behind background takeover queues.
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub(super) fn with_shard_ctrl_tx(mut self, tx: MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>) -> Self {
    self.shard_ctrl_tx = Some(tx);
    self
  }

  #[cfg(feature = "role-kv")]
  fn nudge_local_acquire(&self, shard: ShardId) {
    const LOCAL_ACQUIRE_NUDGE_COOLDOWN: Duration = Duration::from_millis(200);
    let Some(tx) = &self.shard_ctrl_tx else {
      return;
    };
    let now = Instant::now();
    let mut guard = self.acquire_nudge_until.borrow_mut();
    if guard.get(&shard.0).is_some_and(|&until| until > now) {
      return;
    }
    guard.retain(|_, until| *until > now);
    guard.insert(shard.0, now + LOCAL_ACQUIRE_NUDGE_COOLDOWN);
    drop(guard);
    let (reply, _rx) = mpmc::one_async();
    let _ = tx.try_send(NodeShardCtrlCmd::Acquire {
      shard_id: shard.0,
      reply,
    });
  }

  /// Returns the count of pending background lock releases on this core (`IF152`).
  #[must_use]
  pub fn pending_unlock_cnt(&self) -> usize {
    self.pending_unlock_q.borrow().len()
  }

  /// Returns the count of lock entries dropped due to background unlock queue overflow.
  #[must_use]
  pub fn dropped_unlock_cnt(&self) -> u64 {
    self.pending_unlock_q.borrow().dropped_overflow_cnt()
  }

  pub(super) fn refresh_now(&self) -> KvResult<u64> {
    let now = hio_exec::try_now_ms()
      .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
    self.now_ms.set(now);
    Ok(now)
  }

  /// Allocates and starts a new optimistic/pessimistic transaction on this store.
  pub(in crate::server) fn begin_txn(
    &self,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) -> KvResult<RemoteKvTxn<S>> {
    let start_ts = self
      .clock
      .now()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let txn_id = self.coord.alloc_txn_id();
    Ok(RemoteKvTxn::new(
      self.clone(),
      commit_wake,
      txn_id,
      start_ts,
    ))
  }
}

/// Rejects already-expired deadlines cleanly on the remote path.
pub(super) fn check_remote_deadline<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  deadline: Option<DeadlineMs>,
) -> KvResult<()> {
  let now = remote.refresh_now()?;
  match deadline {
    Some(dl) if dl.get() == 0 || now >= dl.get() => Err(KvErr::LockTimeout),
    _ => Ok(()),
  }
}

fn verify_target_fence(
  fence: ShardFence,
  owner: NodeId,
  shard_epoch: Option<Epoch>,
) -> KvResult<()> {
  if fence.owner != owner {
    return Err(KvErr::NotOwner {
      expected: owner,
      actual: fence.owner,
    });
  }
  let Some(expected) = shard_epoch else {
    return Err(KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: fence.epoch,
    });
  };
  if fence.epoch != expected {
    return Err(KvErr::StaleEpoch {
      expected,
      actual: fence.epoch,
    });
  }
  Ok(())
}

/// Validates caller shard fences against the client's current routing epoch and shard owner.
pub(super) fn check_remote_fences<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  fence_li: &[ShardFence],
  item_li: &[WriteItem],
) -> KvResult<()> {
  let now_ms = remote.refresh_now()?;
  if fence_li.is_empty() {
    let target = item_li
      .first()
      .and_then(|item| remote.client.route_key(&item.key, now_ms).ok());
    if let Some(t) = target.as_ref()
      && t.shard_epoch.is_none()
    {
      remote.client.nudge_topo_refresh(t.shard);
    }
    let expected = target
      .and_then(|t| t.shard_epoch)
      .unwrap_or_else(|| Epoch::new(0));
    return Err(KvErr::StaleEpoch {
      expected,
      actual: Epoch::new(0),
    });
  }
  let mut fence_map: BTreeMap<ShardId, ShardFence> = BTreeMap::new();
  for &fence in fence_li {
    if let Some(prev) = fence_map.insert(fence.shard, fence)
      && prev != fence
    {
      return Err(KvErr::StaleEpoch {
        expected: prev.epoch,
        actual: fence.epoch,
      });
    }
  }
  if item_li.is_empty() {
    for &fence in fence_map.values() {
      let target = remote
        .client
        .route_shard(fence.shard, now_ms)
        .map_err(|e| KvErr::Internal(e.to_string().into()))?;
      if target.shard_epoch.is_none() {
        remote.client.nudge_topo_refresh(target.shard);
      }
      verify_target_fence(fence, target.owner, target.shard_epoch)?;
    }
    return Ok(());
  }
  for item in item_li {
    let target = remote
      .client
      .route_key(&item.key, now_ms)
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    if target.shard_epoch.is_none() {
      remote.client.nudge_topo_refresh(target.shard);
    }
    let Some(&fence) = fence_map.get(&target.shard) else {
      return Err(KvErr::StaleEpoch {
        expected: target.shard_epoch.unwrap_or_else(|| Epoch::new(0)),
        actual: Epoch::new(0),
      });
    };
    verify_target_fence(fence, target.owner, target.shard_epoch)?;
  }
  Ok(())
}

/// Derives route lookup shard fence from a remote client (`IF17`).
pub(super) fn remote_shard_fence<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  key: &[u8],
) -> KvResult<ShardFence> {
  if key.len() > MAX_KEY_LEN {
    return Err(KvErr::KeyTooLarge);
  }
  let now_ms = remote.refresh_now()?;
  let target = remote
    .client
    .route_key(key, now_ms)
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  if !target.is_local && !remote.client.has_live_peer(target.owner) {
    remote.client.nudge_topo_refresh(target.shard);
    return Err(KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: Epoch::new(0),
    });
  }
  let Some(epoch) = target.shard_epoch else {
    remote.client.nudge_topo_refresh(target.shard);
    #[cfg(feature = "role-kv")]
    if target.is_local {
      remote.nudge_local_acquire(target.shard);
    }
    return Err(KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: Epoch::new(0),
    });
  };
  Ok(ShardFence::new(target.shard, target.owner, epoch))
}
