//! Per-core `!Send` object storage traits.

use core::future::Future;

use hio_trait::{IoBuf, IoBufMut};

use crate::{
  error::ObjResult,
  types::{
    Epoch, ListPage, ListPageReq, ObjKey, ObjMeta, ObjPoolStat, PutMode, RangeSpec, StreamGetReq,
    StreamPutInit,
  },
};

/// Single-threaded asynchronous object storage contract.
///
/// Implementations stay `!Send` so they live on one `hio` reactor without
/// cross-thread locks or `Arc`.
pub trait ObjStore {
  /// Stores `data` under `key` enforcing `mode`.
  fn put(
    &self,
    key: &ObjKey,
    data: &[u8],
    mode: PutMode,
  ) -> impl Future<Output = ObjResult<ObjMeta>>;

  /// Reads the complete payload of `key`.
  fn get(&self, key: &ObjKey) -> impl Future<Output = ObjResult<Vec<u8>>>;

  /// Reads an exact byte slice from `key` without whole-object amplification.
  fn range_read(&self, key: &ObjKey, range: RangeSpec) -> impl Future<Output = ObjResult<Vec<u8>>>;

  /// Reads metadata for `key` without fetching payload bytes.
  fn head(&self, key: &ObjKey) -> impl Future<Output = ObjResult<ObjMeta>>;

  /// Deletes `key`, returning `true` when an entry was removed.
  fn delete(&self, key: &ObjKey) -> impl Future<Output = ObjResult<bool>>;

  /// Returns one lexicographically ordered page matching `req` strictly after `req.start_after`.
  fn list_page(&self, req: &ListPageReq) -> impl Future<Output = ObjResult<ListPage>>;

  /// Advances the fencing epoch of `scope` strictly monotonically.
  ///
  /// Returns `ObjErr::StaleEpoch` when `epoch` is not greater than the current
  /// fenced epoch for `scope`.
  fn fence_epoch(&self, scope: &str, epoch: Epoch) -> impl Future<Output = ObjResult<Epoch>>;
}

/// Optional zero-copy buffer-lending extension for `O_DIRECT` object storage paths.
pub trait ObjAlignedStore: ObjStore {
  /// Reads an exact byte range into a caller-owned aligned buffer without extra copies.
  fn range_read_into<B: IoBufMut>(
    &self,
    key: &ObjKey,
    range: RangeSpec,
    buf: B,
  ) -> impl Future<Output = (ObjResult<usize>, B)>;

  /// Stores payload bytes from a caller-owned buffer, returning ownership upon completion.
  fn put_buf<B: IoBuf>(
    &self,
    key: &ObjKey,
    buf: B,
    mode: PutMode,
  ) -> impl Future<Output = (ObjResult<ObjMeta>, B)>;
}

/// Optional pool geometry and capacity telemetry contract for online hot expansion.
pub trait ObjPoolStatSpi {
  /// Snapshots geometry, drive health, and capacity statistics for every storage pool.
  fn pool_stat_li(&self) -> impl Future<Output = ObjResult<Vec<ObjPoolStat>>>;
}

/// Bounded-window chunked streaming contract supporting backpressure and cancellation.
pub trait ObjStreamStore {
  /// Streams chunks from `next_chunk` and atomically publishes `init.key` upon `Ok(None)`.
  ///
  /// Returning `Err(...)` (including `ObjErr::Cancelled`) aborts without committing.
  fn put_stream<F, Fut>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> impl Future<Output = ObjResult<ObjMeta>>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>;

  /// Streams payload chunks for `req` into `on_chunk`, returning total bytes delivered.
  fn get_stream<F, Fut>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> impl Future<Output = ObjResult<u64>>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>;
}
