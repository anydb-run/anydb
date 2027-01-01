//! Remote KV RPC client, 2PC coordinator transaction, and bounded concurrent fanout (`P02`).

use core::{future::Future, time::Duration};
use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, VecDeque},
  mem,
  rc::Rc,
};

use anydb_cluster_route::{RouteResult, RouteTarget};
#[cfg(feature = "role-kv")]
use anydb_kv_rpc::KvTxnCleanupResp;
use anydb_kv_rpc::{
  ClusterTxnCoord, KvCoverageMember, KvLocalStore, KvMemberSafeReportReq, KvMemberSafeReportResp,
  KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvTxnLockReq, KvTxnLockResp,
  KvTxnUnlockPessReq, ReaderLeaseSnapshot, ScanCursor, TxnCommitCtx, map_rpc_to_kv_err,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvErr, KvPair, KvResult, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::PlatDriver;
#[cfg(feature = "role-kv")]
use hio_chan::{MAsyncTx, mpmc};
#[cfg(feature = "role-kv")]
use hio_ctrl::KeyedCooldown;
use hio_exec::try_spawn_local;
use hio_rpc::CallBudget;
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs, SysWallClock};

#[cfg(feature = "role-kv")]
use super::node_topo::NodeShardCtrlCmd;

mod reader;
mod scan;
mod txn;
mod unlock_bg;

use reader::ResumedReader;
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

macro_rules! dispatch_handle {
  ($self:expr, |$c:ident| $body:expr) => {
    match $self {
      Self::Plain($c) => $body,
      #[cfg(feature = "quic-mtls")]
      Self::Peer($c) => $body,
    }
  };
}

/// Transport-erased client handle supporting plaintext and mixed mTLS peer pools.
pub(super) enum KvClientHandle<S: KvLocalStore + 'static> {
  Plain(Rc<KvRpcClient<PlatDriver, S>>),
  #[cfg(feature = "quic-mtls")]
  Peer(Rc<KvRpcClient<PlatDriver, S, PeerRpcConn<PlatDriver>>>),
}

impl<S: KvLocalStore + 'static> KvClientHandle<S> {
  pub(in crate::server) fn local_store(&self) -> &S {
    match self {
      Self::Plain(c) => c.local_store(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.local_store(),
    }
  }

  pub(in crate::server) fn record_local_hit(&self) {
    match self {
      Self::Plain(c) => c.record_local_hit(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.record_local_hit(),
    }
  }

  pub(in crate::server) fn invalidate_shard_route(&self, shard: ShardId) {
    match self {
      Self::Plain(c) => c.invalidate_shard_route(shard),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.invalidate_shard_route(shard),
    }
  }

  pub(in crate::server) fn self_node(&self) -> NodeId {
    match self {
      Self::Plain(c) => c.self_node(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.self_node(),
    }
  }

  pub(super) fn call_budget(&self, deadline: Option<DeadlineMs>) -> Result<CallBudget, KvRpcErr> {
    match self {
      Self::Plain(c) => c.call_budget(deadline),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.call_budget(deadline),
    }
  }

  pub(super) fn shard_count(&self) -> u32 {
    match self {
      Self::Plain(c) => c.shard_count(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.shard_count(),
    }
  }

  pub(super) fn route_shard(&self, shard: ShardId, now_ms: u64) -> RouteResult<RouteTarget> {
    match self {
      Self::Plain(c) => c.route_shard(shard, now_ms),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.route_shard(shard, now_ms),
    }
  }

  pub(in crate::server) fn route_key(&self, key: &[u8], now_ms: u64) -> RouteResult<RouteTarget> {
    match self {
      Self::Plain(c) => c.route_key(key, now_ms),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.route_key(key, now_ms),
    }
  }

  pub(in crate::server) fn scan_targets(
    &self,
    start: &[u8],
    end: &[u8],
    now_ms: u64,
  ) -> RouteResult<Vec<RouteTarget>> {
    match self {
      Self::Plain(c) => c.scan_targets(start, end, now_ms),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.scan_targets(start, end, now_ms),
    }
  }

  pub(in crate::server) fn nudge_topo_refresh(&self, shard: ShardId) {
    match self {
      Self::Plain(c) => c.nudge_topo_refresh(shard),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.nudge_topo_refresh(shard),
    }
  }

  pub(super) fn has_live_peer(&self, node: NodeId) -> bool {
    match self {
      Self::Plain(c) => c.has_live_peer(node),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.has_live_peer(node),
    }
  }

  pub(super) fn has_open_peer(&self, node: NodeId) -> bool {
    match self {
      Self::Plain(c) => c.has_open_peer(node),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.has_open_peer(node),
    }
  }

  pub(super) fn timeout(&self) -> Duration {
    match self {
      Self::Plain(c) => c.timeout(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.timeout(),
    }
  }

  pub(super) async fn poll_cdc_shard_with_budget(
    &self,
    target: RouteTarget,
    req: KvPollCdcReq,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.poll_cdc_shard_with_budget(target, req, budget, now_ms)
        .await
    })
  }

  pub(super) async fn txn_lock_with_budget(
    &self,
    route_key: &[u8],
    req: KvTxnLockReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.txn_lock_with_budget(route_key, req, now_ms, budget).await
    })
  }

  pub(super) async fn txn_unlock_pess_with_budget(
    &self,
    route_key: &[u8],
    req: KvTxnUnlockPessReq,
    now_ms: u64,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.txn_unlock_pess_with_budget(route_key, req, now_ms, budget)
        .await
    })
  }

  pub(super) async fn reader_report_safe_with_budget(
    &self,
    target: RouteTarget,
    req: KvMemberSafeReportReq,
    budget: CallBudget,
  ) -> Result<KvMemberSafeReportResp, KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.reader_report_safe_with_budget(target, req, budget).await
    })
  }
}

/// Transport-erased scan cursor wrapper for latest-timestamp remote scans.
pub(super) enum KvScanCursor<'a, S: KvLocalStore + 'static> {
  Plain(ScanCursor<'a, PlatDriver, S, SysWallClock>),
  #[cfg(feature = "quic-mtls")]
  Peer(ScanCursor<'a, PlatDriver, S, SysWallClock, PeerRpcConn<PlatDriver>>),
}

impl<S: KvLocalStore + 'static> KvScanCursor<'_, S> {
  pub(super) async fn next_page(&mut self) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    match self {
      Self::Plain(cursor) => cursor.next_page().await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(cursor) => cursor.next_page().await,
    }
  }
}

/// Transport-erased 2PC transaction coordinator handle.
pub(super) enum KvCoordHandle<S: KvLocalStore + 'static> {
  Plain(Rc<ClusterTxnCoord<PlatDriver, S, SysWallClock>>),
  #[cfg(feature = "quic-mtls")]
  Peer(Rc<ClusterTxnCoord<PlatDriver, S, SysWallClock, PeerRpcConn<PlatDriver>>>),
}

impl<S: KvLocalStore + 'static> KvCoordHandle<S> {
  pub(in crate::server) fn alloc_reader_id(&self) -> u64 {
    match self {
      Self::Plain(c) => c.alloc_reader_id(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.alloc_reader_id(),
    }
  }

  pub(in crate::server) async fn batch_get_unpinned_fast(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    match self {
      Self::Plain(c) => c.batch_get_unpinned_fast(key_li, read_ts, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.batch_get_unpinned_fast(key_li, read_ts, deadline).await,
    }
  }

  pub(super) fn alloc_txn_id(&self) -> u64 {
    match self {
      Self::Plain(c) => c.alloc_txn_id(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.alloc_txn_id(),
    }
  }

  pub(super) async fn commit_items(&self, ctx: TxnCommitCtx) -> Result<CommitRes, KvRpcErr> {
    match self {
      Self::Plain(c) => c.commit_items(ctx).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.commit_items(ctx).await,
    }
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn flush_pending_confirmations(
    &self,
    budget: CallBudget,
  ) -> Result<(), KvRpcErr> {
    dispatch_handle!(self, |c| c.flush_pending_confirmations(budget).await)
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn cleanup_txns_on_shard(
    &self,
    shard: ShardId,
    safe_ts: HlcTs,
    absorbed_seq: Option<u64>,
    batch_limit: u32,
    budget: CallBudget,
  ) -> Result<KvTxnCleanupResp, KvRpcErr> {
    dispatch_handle!(self, |c| {
      c.cleanup_txns_on_shard(shard, safe_ts, absorbed_seq, batch_limit, budget)
        .await
    })
  }

  pub(super) fn scan_keys_cursor(
    &self,
    range: KeyRange,
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvScanCursor<'_, S>, KvRpcErr> {
    match self {
      Self::Plain(c) => c
        .scan_keys_cursor(range, read_ts, deadline)
        .map(KvScanCursor::Plain),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c
        .scan_keys_cursor(range, read_ts, deadline)
        .map(KvScanCursor::Peer),
    }
  }

  pub(super) async fn get_versioned_at(
    &self,
    key: &[u8],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<VersionedVal>, KvRpcErr> {
    match self {
      Self::Plain(c) => c.get_versioned_at(key, read_ts, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.get_versioned_at(key, read_ts, deadline).await,
    }
  }

  pub(super) async fn batch_get_at(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    match self {
      Self::Plain(c) => c.batch_get_at(key_li, read_ts, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.batch_get_at(key_li, read_ts, deadline).await,
    }
  }

  pub(super) async fn scan_page(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    match self {
      Self::Plain(c) => c.scan_page(range, read_ts, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.scan_page(range, read_ts, deadline).await,
    }
  }

  fn open_reader_resumed(
    &self,
    snapshot: ReaderLeaseSnapshot,
  ) -> Result<ResumedReader<'_, S>, KvRpcErr> {
    match self {
      Self::Plain(c) => c.open_reader_resumed(snapshot).map(ResumedReader::Plain),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.open_reader_resumed(snapshot).map(ResumedReader::Peer),
    }
  }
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
  if !target.is_local && !remote.client.has_open_peer(target.owner) {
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
