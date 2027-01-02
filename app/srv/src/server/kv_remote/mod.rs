//! Remote KV RPC client, 2PC coordinator transaction, and bounded concurrent fanout (`P02`).

use core::future::Future;
#[cfg(feature = "role-kv")]
use core::time::Duration;
use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem,
  rc::Rc,
};

use anydb_kv_rpc::{ClusterTxnCoord, KvCoverageMember, KvLocalStore, KvRpcClient};
use anydb_spi_kv::{KvErr, KvResult};
#[cfg(feature = "role-kv")]
use anydb_spi_type::ShardId;
use hio::PlatDriver;
#[cfg(feature = "role-kv")]
use hio_chan::{MAsyncTx, mpmc};
#[cfg(feature = "role-kv")]
use hio_ctrl::KeyedCooldown;
use hio_exec::try_spawn_local;
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, SysWallClock};

#[cfg(feature = "role-kv")]
use super::node_topo::NodeShardCtrlCmd;

mod fence;
mod handle;
mod reader;
mod scan;
mod txn;
mod unlock_bg;

pub(super) use fence::{
  check_remote_deadline, check_remote_fences, map_rpc_err_with_fences, remote_shard_fence,
};
pub(in crate::server) use handle::{KvClientHandle, KvCoordHandle};
pub(super) use reader::{LATEST, ReaderLeaseSlot, finish_one_shot};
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
pub async fn run_bounded<T, R, F, Fut>(
  items: Vec<T>,
  max_conc: usize,
  worker: F,
) -> KvResult<Vec<R>>
where
  T: 'static,
  R: 'static,
  F: Fn(T) -> Fut + 'static,
  Fut: Future<Output = KvResult<R>> + 'static,
{
  let total = items.len();
  if total == 0 {
    return Ok(Vec::new());
  }
  if total == 1 {
    let Some(first) = items.into_iter().next() else {
      return Ok(Vec::new());
    };
    return worker(first).await.map(|val| vec![val]);
  }

  let worker_cnt = total.min(max_conc.max(1));
  let queue: IndexedQueue<T> = Rc::new(RefCell::new(items.into_iter().enumerate().collect()));
  let results: IndexedResultVec<R> = Rc::new(RefCell::new((0..total).map(|_| None).collect()));
  let worker_fn = Rc::new(worker);
  let cancelled = Rc::new(Cell::new(false));
  let first_err: Rc<RefCell<Option<KvErr>>> = Rc::new(RefCell::new(None));
  let mut guard = CancelFlagGuard::new(Rc::clone(&cancelled));

  let mut handles = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let q = Rc::clone(&queue);
    let out = Rc::clone(&results);
    let f = Rc::clone(&worker_fn);
    let stop = Rc::clone(&cancelled);
    let err_slot = Rc::clone(&first_err);
    match try_spawn_local(async move {
      let mut worker_guard = CancelFlagGuard::new(Rc::clone(&stop));
      loop {
        if stop.get() {
          break;
        }
        let next = q.borrow_mut().pop_front();
        let Some((idx, item)) = next else {
          break;
        };
        match f(item).await {
          Ok(val) => out.borrow_mut()[idx] = Some(val),
          Err(err) => {
            // Retain only the first failure so an unstarted sibling cannot mask the root cause.
            let mut slot = err_slot.borrow_mut();
            if slot.is_none() {
              *slot = Some(err);
            }
            stop.set(true);
            break;
          }
        }
      }
      worker_guard.disarm();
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
      let val = worker_fn(item).await?;
      results.borrow_mut()[idx] = Some(val);
    }
    guard.disarm();
  } else {
    let mut first_join_err = None;
    for handle in handles {
      if let Err(err) = handle.await
        && first_join_err.is_none()
      {
        first_join_err = Some(err);
      }
    }
    guard.disarm();
    if let Some(err) = first_join_err {
      return Err(KvErr::Internal(
        format!("bounded worker task failed: {err}").into(),
      ));
    }
    if let Some(err) = first_err.borrow_mut().take() {
      return Err(err);
    }
  }
  let slots = mem::take(&mut *results.borrow_mut());
  let mut out = Vec::with_capacity(total);
  for (idx, slot) in slots.into_iter().enumerate() {
    let Some(val) = slot else {
      return Err(KvErr::Internal(
        format!("bounded worker missing slot {idx} of {total}").into(),
      ));
    };
    out.push(val);
  }
  if out.len() != total {
    return Err(KvErr::Internal(
      format!("bounded worker result len {} != {total}", out.len()).into(),
    ));
  }
  Ok(out)
}

/// Shared remote KV client and 2PC coordinator for query-only / stateless cores.
pub struct RemoteKvStore<S: KvLocalStore + 'static = super::kv_adapter::NodeLocalKv> {
  pub(in crate::server) client: Rc<KvClientHandle<S>>,
  pub(in crate::server) coord: Rc<KvCoordHandle<S>>,
  pub(in crate::server) clock: Rc<HlcClock<SysWallClock>>,
  pub(in crate::server) now_ms: Rc<Cell<u64>>,
  coverage_member: KvCoverageMember,
  pending_unlock_q: Rc<RefCell<PendingUnlockQueue>>,
  #[cfg(feature = "role-kv")]
  shard_ctrl_tx: Option<MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
  #[cfg(feature = "role-kv")]
  acquire_nudge_until: Rc<RefCell<KeyedCooldown<u64>>>,
}

impl<S: KvLocalStore + 'static> Clone for RemoteKvStore<S> {
  fn clone(&self) -> Self {
    Self {
      client: Rc::clone(&self.client),
      coord: Rc::clone(&self.coord),
      clock: Rc::clone(&self.clock),
      now_ms: Rc::clone(&self.now_ms),
      coverage_member: self.coverage_member,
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
    Self::from_handle(Rc::new(KvClientHandle::Plain(client)))
  }

  /// Constructs a remote KV store backed by a mixed plaintext/mTLS [`PeerRpcConn`] client.
  #[cfg(feature = "quic-mtls")]
  pub fn new_peer(
    client: Rc<KvRpcClient<PlatDriver, S, PeerRpcConn<PlatDriver>>>,
  ) -> KvResult<Self> {
    Self::from_handle(Rc::new(KvClientHandle::Peer(client)))
  }

  fn from_handle(client: Rc<KvClientHandle<S>>) -> KvResult<Self> {
    let clock = Rc::new(
      HlcClock::new(SysWallClock, DEFAULT_MAX_DRIFT_MS)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?,
    );
    let init_now = hio_exec::try_now_ms()
      .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
    let now_ms = Rc::new(Cell::new(init_now));
    let member = KvCoverageMember {
      node_id: client.self_node().0,
      core_id: 0,
      keyspace_id: 0,
    };
    let coord = Self::build_coord(&client, &clock, &now_ms, member);
    Ok(Self {
      client,
      coord,
      clock,
      now_ms,
      coverage_member: member,
      pending_unlock_q: Rc::new(RefCell::new(PendingUnlockQueue::default())),
      #[cfg(feature = "role-kv")]
      shard_ctrl_tx: None,
      #[cfg(feature = "role-kv")]
      acquire_nudge_until: Rc::new(RefCell::new(KeyedCooldown::new())),
    })
  }

  fn build_coord(
    client: &Rc<KvClientHandle<S>>,
    clock: &Rc<HlcClock<SysWallClock>>,
    now_ms: &Rc<Cell<u64>>,
    member: KvCoverageMember,
  ) -> Rc<KvCoordHandle<S>> {
    // Leased reads are always enabled so historical snapshots fail closed unless rostered.
    match &**client {
      KvClientHandle::Plain(c) => Rc::new(KvCoordHandle::Plain(Rc::new(
        ClusterTxnCoord::new(Rc::clone(c), Rc::clone(clock), Rc::clone(now_ms))
          .with_coverage_member(member),
      ))),
      #[cfg(feature = "quic-mtls")]
      KvClientHandle::Peer(c) => Rc::new(KvCoordHandle::Peer(Rc::new(
        ClusterTxnCoord::new(Rc::clone(c), Rc::clone(clock), Rc::clone(now_ms))
          .with_coverage_member(member),
      ))),
    }
  }

  /// Enrolls this store in fail-closed reader-lease mode under the given coverage member identity.
  #[must_use]
  pub fn with_coverage_member(mut self, member: KvCoverageMember) -> Self {
    self.coverage_member = member;
    self.coord = Self::build_coord(&self.client, &self.clock, &self.now_ms, member);
    self
  }

  /// Returns the coverage member identity enrolled on this store.
  #[cfg(feature = "role-kv")]
  #[must_use]
  pub(in crate::server) const fn coverage_member(&self) -> KvCoverageMember {
    self.coverage_member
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
    if let Ok(now_ns) = hio_exec::try_now_ns() {
      let mut guard = self.acquire_nudge_until.borrow_mut();
      if guard.is_active(&shard.0, now_ns) {
        return;
      }
      guard.arm(shard.0, LOCAL_ACQUIRE_NUDGE_COOLDOWN, (), now_ns);
    }
    let (reply, _rx) = mpmc::one_async();
    let _ = tx.try_send(NodeShardCtrlCmd::AcquireOnDemand {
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

  pub(in crate::server) fn refresh_now(&self) -> KvResult<u64> {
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
