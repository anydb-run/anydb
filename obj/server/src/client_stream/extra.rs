//! Trait-surface stream bridging split from the bounded stream helpers.

use std::future::Future;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, DirectBypassReason, DirectTransferProbe, ObjKey, ObjMeta, ObjResult,
  ObjStreamStore, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use hio_rpc::RpcConn;
use hio_trait::UdpDriver;

use super::{PeerObjClient, RemoteOnly, remote_get_stream, remote_put_stream};

impl ObjStreamStore for RemoteOnly {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, _init: StreamPutInit, _next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    match *self {}
  }

  async fn get_stream<F, Fut>(&self, _req: StreamGetReq, _on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    match *self {}
  }
}

impl<D: UdpDriver + 'static, S: ObjStreamStore, C: RpcConn + 'static> ObjStreamStore
  for PeerObjClient<D, S, C>
{
  type PinnedFile = S::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.put_stream(init, next_chunk).await
      }
      Err(remote) => {
        remote_put_stream(
          remote,
          &self.remote_rpc_cnt,
          &self.peak_inflight,
          init,
          next_chunk,
        )
        .await
      }
    }
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.get_stream(req, on_chunk).await
      }
      Err(remote) => remote_get_stream(remote, &self.remote_rpc_cnt, req, on_chunk).await,
    }
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.probe_direct_transfer(key, range).await
      }
      Err(_) => Ok(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::Unsupported,
        len: range.map_or(0, |r| u64::from(r.len)),
        checksum: Checksum::new(ChecksumAlg::Crc32c, 0),
      }),
    }
  }
}
