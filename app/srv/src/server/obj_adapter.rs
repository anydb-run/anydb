//! Unified per-core `!Send` `ObjStore` adapter across local disk, EC pool, and peer RPC (`P02` + `IF131`).

use core::future::Future;
use std::rc::Rc;

#[cfg(feature = "role-obj")]
use anydb_obj_disk::DiskObjStore;
#[cfg(feature = "role-obj")]
use anydb_obj_pool::PoolCluster;
use anydb_obj_server::PeerObjClient;
#[cfg(feature = "role-obj")]
use anydb_spi_obj::{ChecksumHasher, ObjErr};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

/// Shared `!Send` wrapper around one per-core [`DiskObjStore`].
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub struct LocalDiskObj(pub Rc<DiskObjStore>);

#[cfg(feature = "role-obj")]
impl ObjStore for LocalDiskObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

#[cfg(feature = "role-obj")]
impl ObjStreamStore for LocalDiskObj {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.0.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.0.get_stream(req, on_chunk).await
  }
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
      Self::Remote(c) => c.put(key, data, cond).await,
    }
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      Self::Local(s) => s.get(key).await,
      Self::Remote(c) => c.get(key).await,
    }
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      Self::Local(s) => s.range_read(key, range).await,
      Self::Remote(c) => c.range_read(key, range).await,
    }
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(s) => s.head(key).await,
      Self::Remote(c) => c.head(key).await,
    }
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    match self {
      Self::Local(s) => s.delete(key).await,
      Self::Remote(c) => c.delete(key).await,
    }
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      Self::Local(s) => s.list_page(req).await,
      Self::Remote(c) => c.list_page(req).await,
    }
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      Self::Local(s) => s.fence_epoch(scope, epoch).await,
      Self::Remote(c) => c.fence_epoch(scope, epoch).await,
    }
  }
}

#[cfg(feature = "role-obj")]
async fn pool_put_stream<F, Fut>(
  pool: &PoolCluster<NodeObjDrive, LocalDiskObj>,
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
  pool: &PoolCluster<NodeObjDrive, LocalDiskObj>,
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
  Pool(PoolCluster<NodeObjDrive, LocalDiskObj>),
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
  Pool(PoolCluster<NodeObjDrive, LocalDiskObj>),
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
