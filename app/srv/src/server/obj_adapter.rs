//! Unified per-core `!Send` `ObjStore` adapter across local disk, EC pool, and peer RPC (`P02` + `IF131`).

use core::future::Future;
#[cfg(feature = "role-obj")]
use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
#[cfg(feature = "role-obj")]
use std::collections::VecDeque;
use std::rc::Rc;

#[cfg(feature = "role-obj")]
use anydb_obj_disk::DiskObjStore;
#[cfg(feature = "role-obj")]
use anydb_obj_pool::{DriveSpec, PoolCluster};
#[cfg(feature = "role-obj")]
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_obj_server::PeerObjClient;
#[cfg(feature = "role-obj")]
use anydb_spi_obj::{ChecksumHasher, ObjErr};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
#[cfg(feature = "role-obj")]
use hio::spawn_local;
use hio::PlatDriver;
#[cfg(feature = "role-obj")]
use hio_exec::{timeout, try_now_ns};

#[cfg(feature = "role-obj")]
const REMOTE_DRIVE_TIMEOUT: Duration = Duration::from_secs(2);

#[cfg(feature = "role-obj")]
struct GateWaiter {
  id: u64,
  waker: Waker,
}

#[cfg(feature = "role-obj")]
#[derive(Default)]
struct MutGateState {
  locked: Cell<bool>,
  next_id: Cell<u64>,
  waiters: RefCell<VecDeque<GateWaiter>>,
}

#[cfg(feature = "role-obj")]
impl MutGateState {
  fn wake_front_if_unlocked(&self) {
    if self.locked.get() {
      return;
    }
    let next_waker = self.waiters.borrow().front().map(|w| w.waker.clone());
    if let Some(waker) = next_waker {
      waker.wake();
    }
  }
}

/// Per-core `!Send` cancellation-safe FIFO async gate serializing local disk mutations.
#[cfg(feature = "role-obj")]
#[derive(Clone, Default)]
pub struct MutGate {
  state: Rc<MutGateState>,
}

#[cfg(feature = "role-obj")]
impl MutGate {
  /// Creates an unlocked [`MutGate`].
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Acquires exclusive mutation access in strict FIFO order without barging.
  pub fn acquire(&self) -> MutGateAcquire {
    MutGateAcquire {
      state: Rc::clone(&self.state),
      wait_id: None,
      acquired: false,
    }
  }

  /// Returns `true` while a [`MutGateGuard`] currently holds the gate.
  #[must_use]
  pub fn is_locked(&self) -> bool {
    self.state.locked.get()
  }

  /// Returns the number of queued waiters currently pending on this gate.
  #[must_use]
  pub fn waiter_cnt(&self) -> usize {
    self.state.waiters.borrow().len()
  }
}

/// Future returned by [`MutGate::acquire`] resolving to [`MutGateGuard`].
#[cfg(feature = "role-obj")]
pub struct MutGateAcquire {
  state: Rc<MutGateState>,
  wait_id: Option<u64>,
  acquired: bool,
}

#[cfg(feature = "role-obj")]
impl Future for MutGateAcquire {
  type Output = MutGateGuard;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    assert!(!self.acquired, "MutGateAcquire polled after completion");
    if let Some(id) = self.wait_id {
      let is_front = !self.state.locked.get()
        && self
          .state
          .waiters
          .borrow()
          .front()
          .is_some_and(|w| w.id == id);
      if is_front {
        let _ = self.state.waiters.borrow_mut().pop_front();
        self.wait_id = None;
        self.state.locked.set(true);
        self.acquired = true;
        return Poll::Ready(MutGateGuard {
          state: Rc::clone(&self.state),
        });
      }
      let mut waiters = self.state.waiters.borrow_mut();
      if let Some(waiter) = waiters.iter_mut().find(|w| w.id == id)
        && !waiter.waker.will_wake(cx.waker())
      {
        waiter.waker = cx.waker().clone();
      }
      return Poll::Pending;
    }

    if !self.state.locked.get() && self.state.waiters.borrow().is_empty() {
      self.state.locked.set(true);
      self.acquired = true;
      return Poll::Ready(MutGateGuard {
        state: Rc::clone(&self.state),
      });
    }

    let id = self.state.next_id.get();
    self.state.next_id.set(id.wrapping_add(1));
    self.wait_id = Some(id);
    self.state.waiters.borrow_mut().push_back(GateWaiter {
      id,
      waker: cx.waker().clone(),
    });
    Poll::Pending
  }
}

#[cfg(feature = "role-obj")]
impl Drop for MutGateAcquire {
  fn drop(&mut self) {
    let Some(id) = self.wait_id.take() else {
      return;
    };
    let was_front = {
      let mut waiters = self.state.waiters.borrow_mut();
      if let Some(pos) = waiters.iter().position(|w| w.id == id) {
        let _ = waiters.remove(pos);
        pos == 0
      } else {
        false
      }
    };
    if was_front {
      self.state.wake_front_if_unlocked();
    }
  }
}

/// RAII guard releasing [`MutGate`] ownership and waking the front waiter on drop.
#[cfg(feature = "role-obj")]
pub struct MutGateGuard {
  state: Rc<MutGateState>,
}

#[cfg(feature = "role-obj")]
impl Drop for MutGateGuard {
  fn drop(&mut self) {
    self.state.locked.set(false);
    self.state.wake_front_if_unlocked();
  }
}

/// Shared `!Send` wrapper around one per-core [`DiskObjStore`].
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub struct LocalDiskObj {
  disk: Rc<DiskObjStore>,
  gate: MutGate,
}

#[cfg(feature = "role-obj")]
type ShieldedSlot<T> = Rc<RefCell<(Option<ObjResult<T>>, Option<Waker>)>>;

#[cfg(feature = "role-obj")]
impl LocalDiskObj {
  /// Wraps a per-core `DiskObjStore` with cancellation-safe mutation serialization.
  #[must_use]
  pub fn new(disk: DiskObjStore) -> Self {
    Self {
      disk: Rc::new(disk),
      gate: MutGate::new(),
    }
  }

  /// Returns the bound volume UUID of the underlying disk store.
  #[must_use]
  pub fn vol_uuid(&self) -> [u8; 16] {
    self.disk.vol_uuid()
  }

  async fn run_shielded_mut<T: 'static, F, Fut>(&self, op: F) -> ObjResult<T>
  where
    F: FnOnce(Rc<DiskObjStore>) -> Fut + 'static,
    Fut: Future<Output = ObjResult<T>> + 'static,
  {
    let guard = self.gate.acquire().await;
    let disk = Rc::clone(&self.disk);
    let slot: ShieldedSlot<T> = Rc::new(RefCell::new((None, None)));
    let tx_slot = Rc::clone(&slot);
    // Shield DiskObjStore mutations from caller cancellation so in-flight disk writes
    // and WAL updates never overlap on `active_seg_off` across subsequent calls.
    let _handle = spawn_local(async move {
      let _guard = guard;
      let res = op(disk).await;
      let mut st = tx_slot.borrow_mut();
      st.0 = Some(res);
      if let Some(waker) = st.1.take() {
        waker.wake();
      }
    });
    poll_fn(|cx| {
      let mut st = slot.borrow_mut();
      if let Some(res) = st.0.take() {
        return Poll::Ready(res);
      }
      st.1 = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
  }
}

#[cfg(feature = "role-obj")]
impl ObjStore for LocalDiskObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let key = key.clone();
    let owned = data.to_vec();
    self
      .run_shielded_mut(move |disk| async move { disk.put(&key, &owned, cond).await })
      .await
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.disk.get(key).await
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.disk.range_read(key, range).await
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.disk.head(key).await
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    let key = key.clone();
    self
      .run_shielded_mut(move |disk| async move { disk.delete(&key).await })
      .await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.disk.list_page(req).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let scope = scope.to_owned();
    self
      .run_shielded_mut(move |disk| async move { disk.fence_epoch(&scope, epoch).await })
      .await
  }
}

#[cfg(feature = "role-obj")]
impl ObjStreamStore for LocalDiskObj {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let _guard = self.gate.acquire().await;
    self.disk.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.disk.get_stream(req, on_chunk).await
  }
}

#[cfg(feature = "role-obj")]
type BoxObjFut<'a, T> = Pin<Box<dyn Future<Output = ObjResult<T>> + 'a>>;

#[cfg(feature = "role-obj")]
fn remote_drive_call<'a, T, F>(fut: F) -> BoxObjFut<'a, T>
where
  F: Future<Output = ObjResult<T>> + 'a,
{
  Box::pin(async move {
    let res = if try_now_ns().is_ok() {
      match timeout(REMOTE_DRIVE_TIMEOUT, fut).await {
        Ok(res) => res,
        Err(_) => {
          log::warn!("remote drive rpc timed out after {REMOTE_DRIVE_TIMEOUT:?}");
          return Err(ObjErr::Backend("remote drive rpc timeout".into()));
        }
      }
    } else {
      fut.await
    };
    if let Err(ref err) = res
      && !matches!(
        err,
        ObjErr::NotFound | ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }
      )
    {
      log::warn!("remote drive rpc failed: {err}");
    }
    res
  })
}

/// Non-recursive drive backend placed inside [`PoolCluster`] (`IF131`).
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub enum NodeObjDrive {
  /// Local NVMe `DiskObjStore`.
  Local(LocalDiskObj),
  /// Remote peer `PeerObjClient` addressed by `(endpoint, drive_id)`.
  Remote(Rc<PeerObjClient<PlatDriver>>),
}

#[cfg(feature = "role-obj")]
impl ObjStore for NodeObjDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(s) => s.put(key, data, cond).await,
      Self::Remote(c) => remote_drive_call(c.put(key, data, cond)).await,
    }
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      Self::Local(s) => s.get(key).await,
      Self::Remote(c) => remote_drive_call(c.get(key)).await,
    }
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      Self::Local(s) => s.range_read(key, range).await,
      Self::Remote(c) => remote_drive_call(c.range_read(key, range)).await,
    }
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(s) => s.head(key).await,
      Self::Remote(c) => remote_drive_call(c.head(key)).await,
    }
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    match self {
      Self::Local(s) => s.delete(key).await,
      Self::Remote(c) => remote_drive_call(c.delete(key)).await,
    }
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      Self::Local(s) => s.list_page(req).await,
      Self::Remote(c) => remote_drive_call(c.list_page(req)).await,
    }
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      Self::Local(s) => s.fence_epoch(scope, epoch).await,
      Self::Remote(c) => remote_drive_call(c.fence_epoch(scope, epoch)).await,
    }
  }
}

/// Metadata catalog backend backing [`PoolCluster`] (`IF195`).
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub enum NodePoolMetaStore {
  /// Single-host primary disk metadata catalog.
  Single(LocalDiskObj),
  /// Multi-host quorum-replicated metadata catalog across cross-host drives.
  Replicated(Rc<WalRepStore<NodeObjDrive>>),
}

#[cfg(feature = "role-obj")]
impl NodePoolMetaStore {
  /// Builds a cross-host majority `WalRepStore` metadata catalog from sorted per-host drives.
  pub fn replicated_from_hosts(
    host_drive_li: &[Vec<DriveSpec<NodeObjDrive>>],
    writer_id: u64,
  ) -> ObjResult<Self> {
    if writer_id == 0 {
      return Err(ObjErr::InvalidArg("meta writer_id must be non-zero".into()));
    }
    let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
    if total_drives < 3 {
      return Err(ObjErr::InvalidArg(
        format!("multi-host EC pool requires >= 3 drives for metadata quorum, got {total_drives}")
          .into(),
      ));
    }
    let mut selected: Vec<&DriveSpec<NodeObjDrive>> = Vec::with_capacity(host_drive_li.len() + 1);
    for host in host_drive_li {
      if let Some(primary) = host.first() {
        selected.push(primary);
      }
    }
    // Supplement deterministic secondary drives when host count is even (e.g. 2 hosts -> h0#d1).
    if selected.len().is_multiple_of(2) {
      let max_per_host = host_drive_li.iter().map(Vec::len).max().unwrap_or(0);
      'outer: for drive_idx in 1..max_per_host {
        for host in host_drive_li {
          if let Some(sec) = host.get(drive_idx) {
            selected.push(sec);
            if selected.len() >= 3 && !selected.len().is_multiple_of(2) {
              break 'outer;
            }
          }
        }
      }
      if selected.len().is_multiple_of(2) {
        selected.pop();
      }
    }
    let replicas: Vec<ReplicaNode<NodeObjDrive>> = selected
      .into_iter()
      .map(|spec| ReplicaNode::new(spec.endpoint.as_ref(), spec.store.clone()))
      .collect();
    let wal = WalRepStore::with_writer_id(replicas, writer_id)?;
    Ok(Self::Replicated(Rc::new(wal)))
  }
}

#[cfg(feature = "role-obj")]
impl ObjStore for NodePoolMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self {
      Self::Single(s) => s.put(key, data, cond).await,
      Self::Replicated(w) => w.put(key, data, cond).await,
    }
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      Self::Single(s) => s.get(key).await,
      Self::Replicated(w) => w.get(key).await,
    }
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      Self::Single(s) => s.range_read(key, range).await,
      Self::Replicated(w) => w.range_read(key, range).await,
    }
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      Self::Single(s) => s.head(key).await,
      Self::Replicated(w) => w.head(key).await,
    }
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    match self {
      Self::Single(s) => s.delete(key).await,
      Self::Replicated(w) => w.delete(key).await,
    }
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      Self::Single(s) => s.list_page(req).await,
      Self::Replicated(w) => w.list_page(req).await,
    }
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      Self::Single(s) => s.fence_epoch(scope, epoch).await,
      Self::Replicated(w) => w.fence_epoch(scope, epoch).await,
    }
  }
}

#[cfg(feature = "role-obj")]
async fn pool_put_stream<F, Fut>(
  pool: &PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  init: StreamPutInit,
  mut next_chunk: F,
) -> ObjResult<ObjMeta>
where
  F: FnMut() -> Fut,
  Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
{
  init.validate()?;
  let mut buf = Vec::new();
  let mut hasher = ChecksumHasher::new(init.checksum_alg);
  while let Some(chunk) = next_chunk().await? {
    if chunk.len() > init.chunk_byte {
      return Err(ObjErr::InvalidArg(
        format!(
          "chunk length {} exceeds chunk_byte {}",
          chunk.len(),
          init.chunk_byte
        )
        .into(),
      ));
    }
    hasher.update(&chunk);
    buf.extend_from_slice(&chunk);
  }
  let digest = hasher.finalize();
  pool
    .put_ec_verified(&init.key, &buf, init.cond, digest)
    .await
    .map_err(ObjErr::from)
}

#[cfg(feature = "role-obj")]
async fn pool_get_stream<F, Fut>(
  pool: &PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  req: StreamGetReq,
  mut on_chunk: F,
) -> ObjResult<u64>
where
  F: FnMut(Vec<u8>) -> Fut,
  Fut: Future<Output = ObjResult<()>>,
{
  req.validate()?;
  let bytes = match req.range {
    Some(range) => pool.range_read(&req.key, range).await?,
    None => pool.get(&req.key).await?.data,
  };
  let mut total = 0_u64;
  for chunk in bytes.chunks(req.chunk_byte) {
    total = total.saturating_add(chunk.len() as u64);
    on_chunk(chunk.to_vec()).await?;
  }
  Ok(total)
}

/// Non-recursive server-side business target (`Local` or `Pool`) exposed via `POOL_DRIVE_ID` (`IF131`).
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub enum LocalObjTarget {
  /// Local NVMe `DiskObjStore`.
  Local(LocalDiskObj),
  /// Erasure-coded `PoolCluster`.
  Pool(PoolCluster<NodeObjDrive, NodePoolMetaStore>),
}

#[cfg(feature = "role-obj")]
impl ObjStore for LocalObjTarget {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(store) => store.put(key, data, cond).await,
      Self::Pool(pool) => pool.put(key, data, cond).await,
    }
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      Self::Local(store) => store.get(key).await,
      Self::Pool(pool) => pool.get(key).await,
    }
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      Self::Local(store) => store.range_read(key, range).await,
      Self::Pool(pool) => pool.range_read(key, range).await,
    }
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(store) => store.head(key).await,
      Self::Pool(pool) => pool.head(key).await,
    }
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    match self {
      Self::Local(store) => store.delete(key).await,
      Self::Pool(pool) => pool.delete(key).await,
    }
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      Self::Local(store) => store.list_page(req).await,
      Self::Pool(pool) => pool.list_page(req).await,
    }
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      Self::Local(store) => store.fence_epoch(scope, epoch).await,
      Self::Pool(pool) => anydb_spi_obj::ObjStore::fence_epoch(pool, scope, epoch).await,
    }
  }
}

#[cfg(feature = "role-obj")]
impl ObjStreamStore for LocalObjTarget {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    match self {
      Self::Local(store) => store.put_stream(init, next_chunk).await,
      Self::Pool(pool) => pool_put_stream(pool, init, next_chunk).await,
    }
  }
  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    match self {
      Self::Local(store) => store.get_stream(req, on_chunk).await,
      Self::Pool(pool) => pool_get_stream(pool, req, on_chunk).await,
    }
  }
}

/// Static `!Send` per-core object backend switching between local disk, EC pool, and peer RPC.
#[derive(Clone)]
pub enum NodeObjStore {
  /// Local NVMe `DiskObjStore`.
  #[cfg(feature = "role-obj")]
  Local(LocalDiskObj),
  /// Erasure-coded `PoolCluster` over local and/or remote interleaved drives (`IF131`).
  #[cfg(feature = "role-obj")]
  Pool(PoolCluster<NodeObjDrive, NodePoolMetaStore>),
  /// Remote peer `PeerObjClient` (zero local disks opened).
  Remote(Rc<PeerObjClient<PlatDriver>>),
}

impl ObjStore for NodeObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.put(key, data, cond).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.put(key, data, cond).await,
      Self::Remote(client) => client.put(key, data, cond).await,
    }
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.get(key).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.get(key).await,
      Self::Remote(client) => client.get(key).await,
    }
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.range_read(key, range).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.range_read(key, range).await,
      Self::Remote(client) => client.range_read(key, range).await,
    }
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.head(key).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.head(key).await,
      Self::Remote(client) => client.head(key).await,
    }
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.delete(key).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.delete(key).await,
      Self::Remote(client) => client.delete(key).await,
    }
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.list_page(req).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.list_page(req).await,
      Self::Remote(client) => client.list_page(req).await,
    }
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.fence_epoch(scope, epoch).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => anydb_spi_obj::ObjStore::fence_epoch(pool, scope, epoch).await,
      Self::Remote(client) => client.fence_epoch(scope, epoch).await,
    }
  }
}

impl ObjStreamStore for NodeObjStore {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.put_stream(init, next_chunk).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool_put_stream(pool, init, next_chunk).await,
      Self::Remote(client) => client.put_stream(init, next_chunk).await,
    }
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.get_stream(req, on_chunk).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool_get_stream(pool, req, on_chunk).await,
      Self::Remote(client) => client.get_stream(req, on_chunk).await,
    }
  }
}
