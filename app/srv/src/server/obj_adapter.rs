//! Unified per-core `!Send` `ObjStore` adapter across local disk, EC pool, and peer RPC (`P02` + `IF131`).

use core::future::Future;

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use std::rc::Rc;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use anydb_obj_server::PeerObjClient;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use hio::PlatDriver;

#[cfg(feature = "role-obj")]
use anydb_obj_disk::DiskObjStore;
#[cfg(feature = "role-obj")]
use anydb_obj_pool::PoolCluster;
#[cfg(feature = "role-obj")]
use anydb_spi_obj::{Checksum, ChecksumHasher};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;

/// Empty local fallback used when a remote-only node does not compile `anydb_obj_disk`.
#[derive(Clone, Default)]
pub struct NoLocalObj;

impl ObjStore for NoLocalObj {
  async fn put(&self, _key: &ObjKey, _data: &[u8], _cond: PutCond) -> ObjResult<ObjMeta> {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }

  async fn get(&self, _key: &ObjKey) -> ObjResult<ObjData> {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }

  async fn range_read(&self, _key: &ObjKey, _range: RangeSpec) -> ObjResult<Vec<u8>> {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }

  async fn head(&self, _key: &ObjKey) -> ObjResult<ObjMeta> {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }

  async fn delete(&self, _key: &ObjKey) -> ObjResult<bool> {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }

  async fn list_page(&self, _req: &ListPageReq) -> ObjResult<ListPage> {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }

  async fn fence_epoch(&self, _scope: &str, _epoch: Epoch) -> ObjResult<Epoch> {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }
}

impl ObjStreamStore for NoLocalObj {
  async fn put_stream<F, Fut>(&self, _init: StreamPutInit, _next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }

  async fn get_stream<F, Fut>(&self, _req: StreamGetReq, _on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    Err(ObjErr::Backend("local object storage is disabled on this node".into()))
  }
}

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
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let mut buf = Vec::new();
    let mut hasher = ChecksumHasher::new(init.checksum_alg);
    while let Some(chunk) = next_chunk().await? {
      if chunk.len() > init.chunk_byte {
        return Err(ObjErr::PayloadTooLarge { limit: init.chunk_byte, actual: chunk.len() });
      }
      hasher.update(&chunk);
      buf.extend_from_slice(&chunk);
    }
    let _digest: Checksum = hasher.finalize();
    self.0.put(&init.key, &buf, init.cond).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let bytes = match req.range {
      Some(range) => self.0.range_read(&req.key, range).await?,
      None => self.0.get(&req.key).await?.data,
    };
    let chunk_byte = req.chunk_byte.max(1);
    let mut total = 0_u64;
    for chunk in bytes.chunks(chunk_byte) {
      total = total.saturating_add(chunk.len() as u64);
      on_chunk(chunk.to_vec()).await?;
    }
    Ok(total)
  }
}

/// Non-recursive drive backend placed inside [`PoolCluster`] (`IF131`).
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub enum NodeObjDrive {
  /// Local NVMe `DiskObjStore`.
  Local(LocalDiskObj),
  /// Remote peer `PeerObjClient` addressed by `(endpoint, drive_id)`.
  Remote(Rc<PeerObjClient<PlatDriver, NoLocalObj>>),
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

/// Static `!Send` per-core object backend switching between local disk, EC pool, and peer RPC.
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
#[derive(Clone)]
pub enum NodeObjStore {
  /// Local NVMe `DiskObjStore`.
  #[cfg(feature = "role-obj")]
  Local(LocalDiskObj),
  /// Erasure-coded `PoolCluster` over local and/or remote interleaved drives (`IF131`).
  #[cfg(feature = "role-obj")]
  Pool(PoolCluster<NodeObjDrive, LocalDiskObj>),
  /// Remote peer `PeerObjClient` (zero local disks opened).
  Remote(Rc<PeerObjClient<PlatDriver, NoLocalObj>>),
}

/// Fallback object store type when neither local nor remote object backends are compiled in.
#[cfg(not(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
)))]
pub type NodeObjStore = NoLocalObj;

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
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

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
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
      Self::Pool(pool) => {
        let mut next_chunk = next_chunk;
        init.validate()?;
        let mut buf = Vec::new();
        let mut hasher = ChecksumHasher::new(init.checksum_alg);
        while let Some(chunk) = next_chunk().await? {
          if chunk.len() > init.chunk_byte {
            return Err(ObjErr::PayloadTooLarge { limit: init.chunk_byte, actual: chunk.len() });
          }
          hasher.update(&chunk);
          buf.extend_from_slice(&chunk);
        }
        let _digest: Checksum = hasher.finalize();
        pool.put(&init.key, &buf, init.cond).await
      }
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
      Self::Pool(pool) => {
        let mut on_chunk = on_chunk;
        let bytes = match req.range {
          Some(range) => pool.range_read(&req.key, range).await?,
          None => pool.get(&req.key).await?.data,
        };
        let chunk_byte = req.chunk_byte.max(1);
        let mut total = 0_u64;
        for chunk in bytes.chunks(chunk_byte) {
          total = total.saturating_add(chunk.len() as u64);
          on_chunk(chunk.to_vec()).await?;
        }
        Ok(total)
      }
      Self::Remote(client) => client.get_stream(req, on_chunk).await,
    }
  }
}
