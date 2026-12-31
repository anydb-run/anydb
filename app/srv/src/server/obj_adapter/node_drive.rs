//! Non-recursive drive backend placed inside [`PoolCluster`] (`IF131`).

use core::{future::Future, time::Duration};
use std::rc::Rc;

use anydb_obj_server::PeerObjClient;
#[cfg(feature = "quic-mtls")]
use anydb_obj_server::RemoteOnly;
use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq,
  StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_exec::{timeout, try_now_ns};
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;

use super::local_disk::LocalDiskObj;

const REMOTE_DRIVE_TIMEOUT: Duration = Duration::from_secs(8);

async fn remote_drive_call<T, F: Future<Output = ObjResult<T>>>(fut: F) -> ObjResult<T> {
  try_now_ns()
    .map_err(|_| ObjErr::Backend("remote drive rpc requires active hio runtime clock".into()))?;
  let res = match timeout(REMOTE_DRIVE_TIMEOUT, fut).await {
    Ok(res) => res,
    Err(_) => {
      log::warn!("remote drive rpc timed out after {REMOTE_DRIVE_TIMEOUT:?}");
      return Err(ObjErr::RpcTransient("remote drive rpc timeout"));
    }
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
}

/// Non-recursive drive backend placed inside [`PoolCluster`] (`IF131`).
#[derive(Clone)]
pub enum NodeObjDrive {
  /// Local NVMe `DiskObjStore`.
  Local(LocalDiskObj),
  /// Remote peer `PeerObjClient` bound to a physical volume UUID.
  Remote(Rc<PeerObjClient<PlatDriver>>),
  /// Remote peer `PeerObjClient` over mixed plaintext/mTLS `PeerRpcConn`.
  #[cfg(feature = "quic-mtls")]
  RemotePeer(Rc<PeerObjClient<PlatDriver, RemoteOnly, PeerRpcConn<PlatDriver>>>),
}

impl ObjStore for NodeObjDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(s) => s.put(key, data, cond).await,
      Self::Remote(c) => remote_drive_call(c.put(key, data, cond)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.put(key, data, cond)).await,
    }
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      Self::Local(s) => s.get(key).await,
      Self::Remote(c) => remote_drive_call(c.get(key)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.get(key)).await,
    }
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      Self::Local(s) => s.range_read(key, range).await,
      Self::Remote(c) => remote_drive_call(c.range_read(key, range)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.range_read(key, range)).await,
    }
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(s) => s.head(key).await,
      Self::Remote(c) => remote_drive_call(c.head(key)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.head(key)).await,
    }
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      Self::Local(s) => s.delete(key, cond).await,
      Self::Remote(c) => remote_drive_call(c.delete(key, cond)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.delete(key, cond)).await,
    }
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    match self {
      Self::Local(s) => s.open_read_session(key).await,
      Self::Remote(c) => remote_drive_call(c.open_read_session(key)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.open_read_session(key)).await,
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
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.range_read_with_session(session, range)).await,
    }
  }
  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    match self {
      Self::Local(s) => s.read_page(req).await,
      Self::Remote(c) => remote_drive_call(c.read_page(req)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.read_page(req)).await,
    }
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      Self::Local(s) => s.list_page(req).await,
      Self::Remote(c) => remote_drive_call(c.list_page(req)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.list_page(req)).await,
    }
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      Self::Local(s) => s.fence_epoch(scope, epoch).await,
      Self::Remote(c) => remote_drive_call(c.fence_epoch(scope, epoch)).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.fence_epoch(scope, epoch)).await,
    }
  }
  fn max_stream_obj_bytes(&self) -> Option<u64> {
    match self {
      Self::Local(s) => s.max_stream_obj_bytes(),
      Self::Remote(c) => c.max_stream_obj_bytes(),
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => c.max_stream_obj_bytes(),
    }
  }
}

impl ObjStreamStore for NodeObjDrive {
  type PinnedFile = <LocalDiskObj as ObjStreamStore>::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    match self {
      Self::Local(s) => s.put_stream(init, next_chunk).await,
      Self::Remote(c) => c.put_stream(init, next_chunk).await,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => c.put_stream(init, next_chunk).await,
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
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => c.get_stream(req, on_chunk).await,
    }
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    match self {
      Self::Local(s) => s.probe_direct_transfer(key, range).await,
      Self::Remote(c) => remote_drive_call(c.probe_direct_transfer(key, range))
        .await
        .map(|probe| probe.retype_stream::<Self::PinnedFile>()),
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(c) => remote_drive_call(c.probe_direct_transfer(key, range))
        .await
        .map(|probe| probe.retype_stream::<Self::PinnedFile>()),
    }
  }
}
