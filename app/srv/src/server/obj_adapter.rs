//! Unified per-core `!Send` `ObjStore` adapter across local disk, EC pool, and peer RPC (`P02` + `IF131`).

use core::future::Future;
#[cfg(feature = "role-obj")]
use core::{pin::Pin, time::Duration};
use std::rc::Rc;

#[cfg(feature = "role-obj")]
use anydb_obj_disk::DiskObjStore;
#[cfg(feature = "role-obj")]
use anydb_obj_pool::{DriveSpec, PoolCluster};
use anydb_obj_server::PeerObjClient;
#[cfg(feature = "role-obj")]
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
#[cfg(feature = "role-obj")]
use anydb_spi_obj::{ChecksumHasher, ObjErr};
use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjReadSession,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
#[cfg(feature = "role-obj")]
use hio::spawn_local;
#[cfg(feature = "role-obj")]
use hio_chan::mpmc;
#[cfg(feature = "role-obj")]
use hio_exec::{timeout, try_now_ns};
#[cfg(feature = "role-obj")]
use hio_sync::Mutex;

#[cfg(feature = "role-obj")]
const REMOTE_DRIVE_TIMEOUT: Duration = Duration::from_secs(8);

/// Shared `!Send` wrapper around one per-core [`DiskObjStore`].
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub struct LocalDiskObj {
  disk: Rc<DiskObjStore>,
  gate: Rc<Mutex<()>>,
}

#[cfg(feature = "role-obj")]
impl LocalDiskObj {
  /// Wraps a per-core `DiskObjStore` with cancellation-safe mutation serialization.
  #[must_use]
  pub fn new(disk: DiskObjStore) -> Self {
    Self {
      disk: Rc::new(disk),
      gate: Rc::new(Mutex::new(())),
    }
  }

  /// Returns the bound volume UUID of the underlying disk store.
  #[must_use]
  pub fn vol_uuid(&self) -> [u8; 16] {
    self.disk.vol_uuid()
  }

  async fn run_shielded_mut<T: Send + 'static, F, Fut>(&self, op: F) -> ObjResult<T>
  where
    F: FnOnce(Rc<DiskObjStore>) -> Fut + 'static,
    Fut: Future<Output = ObjResult<T>> + 'static,
  {
    let gate = Rc::clone(&self.gate);
    let disk = Rc::clone(&self.disk);
    let (tx, rx) = mpmc::one_async::<ObjResult<T>>();
    // Shield DiskObjStore mutations from caller cancellation so in-flight disk writes
    // and WAL updates never overlap on `active_seg_off` across subsequent calls.
    let _handle = spawn_local(async move {
      if tx.is_closed() {
        return;
      }
      let _guard = gate.lock().await;
      if tx.is_closed() {
        return;
      }
      let res = op(disk).await;
      let _ = tx.try_send(res);
    });
    rx.recv()
      .await
      .unwrap_or_else(|_| Err(ObjErr::Backend("local disk mutation task dropped".into())))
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
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let key = key.clone();
    self
      .run_shielded_mut(move |disk| async move { disk.delete(&key, cond).await })
      .await
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self.disk.open_read_session(key).await
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self.disk.range_read_with_session(session, range).await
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
    let _guard = self.gate.lock().await;
    self.disk.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.disk.get_stream(req, on_chunk).await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    self.disk.probe_direct_transfer(key, range).await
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
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      Self::Local(s) => s.delete(key, cond).await,
      Self::Remote(c) => remote_drive_call(c.delete(key, cond)).await,
    }
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    match self {
      Self::Local(s) => s.open_read_session(key).await,
      Self::Remote(c) => remote_drive_call(c.open_read_session(key)).await,
    }
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self {
      Self::Local(s) => s.range_read_with_session(session, range).await,
      Self::Remote(c) => remote_drive_call(c.range_read_with_session(session, range)).await,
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

#[cfg(feature = "role-obj")]
impl ObjStreamStore for NodeObjDrive {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    match self {
      Self::Local(s) => s.put_stream(init, next_chunk).await,
      Self::Remote(c) => c.put_stream(init, next_chunk).await,
    }
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    match self {
      Self::Local(s) => s.get_stream(req, on_chunk).await,
      Self::Remote(c) => c.get_stream(req, on_chunk).await,
    }
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    match self {
      Self::Local(s) => s.probe_direct_transfer(key, range).await,
      Self::Remote(c) => c.probe_direct_transfer(key, range).await,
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
    let wal = WalRepStore::with_writer_id(replicas, writer_id)?
      .with_resolve_budget(Duration::from_millis(1_500));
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
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      Self::Single(s) => s.delete(key, cond).await,
      Self::Replicated(w) => w.delete(key, cond).await,
    }
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    match self {
      Self::Single(s) => s.open_read_session(key).await,
      Self::Replicated(w) => w.open_read_session(key).await,
    }
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self {
      Self::Single(s) => s.range_read_with_session(session, range).await,
      Self::Replicated(w) => w.range_read_with_session(session, range).await,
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
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      Self::Local(store) => store.delete(key, cond).await,
      Self::Pool(pool) => pool.delete(key, cond).await,
    }
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    match self {
      Self::Local(store) => store.open_read_session(key).await,
      Self::Pool(pool) => pool.open_read_session(key).await,
    }
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self {
      Self::Local(store) => store.range_read_with_session(session, range).await,
      Self::Pool(pool) => pool.range_read_with_session(session, range).await,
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
  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    match self {
      Self::Local(store) => store.probe_direct_transfer(key, range).await,
      Self::Pool(pool) => pool.probe_direct_transfer_drive(key, range).await,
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
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.delete(key, cond).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.delete(key, cond).await,
      Self::Remote(client) => client.delete(key, cond).await,
    }
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.open_read_session(key).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.open_read_session(key).await,
      Self::Remote(client) => client.open_read_session(key).await,
    }
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.range_read_with_session(session, range).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.range_read_with_session(session, range).await,
      Self::Remote(client) => client.range_read_with_session(session, range).await,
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

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store) => store.probe_direct_transfer(key, range).await,
      #[cfg(feature = "role-obj")]
      Self::Pool(pool) => pool.probe_direct_transfer_drive(key, range).await,
      Self::Remote(client) => client.probe_direct_transfer(key, range).await,
    }
  }
}
