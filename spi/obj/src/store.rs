//! Per-core `!Send` object storage traits.

use core::future::Future;

use anydb_spi_type::Epoch;

use crate::{
  checksum::{Checksum, ChecksumAlg},
  direct::{DirectBypassReason, DirectTransferProbe, ObjReadSession, PinnedDirectFile},
  error::{ObjResult, VolResult},
  types::{
    DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, PutCond, RangeSpec, StreamGetReq,
    StreamPutInit, VolKind,
  },
};

/// Single-threaded asynchronous object storage contract.
///
/// Implementations stay `!Send` so they live on one `hio` reactor without
/// cross-thread locks or `Arc`.
pub trait ObjStore {
  /// Stores `data` under `key` enforcing `cond`.
  fn put(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
  ) -> impl Future<Output = ObjResult<ObjMeta>>;

  /// Atomically reads payload and metadata for `key` from the same generation.
  fn get(&self, key: &ObjKey) -> impl Future<Output = ObjResult<ObjData>>;

  /// Reads an exact byte slice from `key` without whole-object amplification.
  fn range_read(&self, key: &ObjKey, range: RangeSpec) -> impl Future<Output = ObjResult<Vec<u8>>>;

  /// Reads metadata for `key` without fetching payload bytes.
  fn head(&self, key: &ObjKey) -> impl Future<Output = ObjResult<ObjMeta>>;

  /// Atomically verifies `cond` (`fence` epoch and version match) and deletes `key`,
  /// returning `true` when removed or `false` when absent or version-mismatched.
  fn delete(&self, key: &ObjKey, cond: DeleteCond) -> impl Future<Output = ObjResult<bool>>;

  /// Opens a reusable read session for `key` so repeated range reads share resolved placement state.
  fn open_read_session(&self, key: &ObjKey) -> impl Future<Output = ObjResult<ObjReadSession>> {
    let key = key.clone();
    async move { Ok(ObjReadSession::fallback(key)) }
  }

  /// Reads `range` using a previously opened `session`, reusing cached placement state when present.
  fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> impl Future<Output = ObjResult<Vec<u8>>> {
    async move { self.range_read(session.key(), range).await }
  }

  /// Returns one lexicographically ordered page matching `req` strictly after `req.start_after`.
  fn list_page(&self, req: &ListPageReq) -> impl Future<Output = ObjResult<ListPage>>;

  /// Advances the fencing epoch of `scope` strictly monotonically.
  ///
  /// Returns `ObjErr::StaleEpoch` when `epoch` is not greater than the current
  /// fenced epoch for `scope`.
  fn fence_epoch(&self, scope: &str, epoch: Epoch) -> impl Future<Output = ObjResult<Epoch>>;
}

/// Single-threaded asynchronous block or directory-segment volume contract.
///
/// Implementations stay `!Send` without cross-thread locks and enforce alignment
/// and bounds checks consistently across `RawBlock`, `DirSeg`, and `Mem` backends.
pub trait VolStore {
  /// Reads `buf.len()` bytes at `offset`, returning the exact byte count read.
  fn read_at(&self, offset: u64, buf: &mut [u8]) -> impl Future<Output = VolResult<usize>>;

  /// Writes `data` at `offset`, returning the exact byte count written.
  fn write_at(&self, offset: u64, data: &[u8]) -> impl Future<Output = VolResult<usize>>;

  /// Flushes all pending writes to durable storage.
  fn flush(&self) -> impl Future<Output = VolResult<()>>;

  /// Discards `[offset, offset + len)` (for example `BLKDISCARD` after tail shrink).
  fn discard(&self, offset: u64, len: u64) -> impl Future<Output = VolResult<()>>;

  /// Returns the currently known usable capacity in bytes.
  fn capacity_byte(&self) -> u64;

  /// Re-probes volume capacity (for example after online `lvextend`/`growpart`).
  fn refresh_capacity(&self) -> impl Future<Output = VolResult<u64>>;

  /// Returns the required byte alignment for offsets and transfer lengths.
  fn align_byte(&self) -> u32;

  /// Returns the backing storage volume kind.
  fn vol_kind(&self) -> VolKind;

  /// Resolves a contiguous byte span `[offset, offset + len)` to a pinned open segment handle
  /// and byte offset within that file, returning `Ok(None)` for non-file or multi-segment spans.
  fn resolve_pinned_file_span(
    &self,
    offset: u64,
    len: u64,
  ) -> impl Future<Output = VolResult<Option<(PinnedDirectFile, u64)>>> {
    let _ = (offset, len);
    async move { Ok(None) }
  }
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

  /// Probes whether `(key, range)` can bypass userspace streaming via a pinned segment handle.
  fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> impl Future<Output = ObjResult<DirectTransferProbe>> {
    let _ = (key, range);
    async move {
      Ok(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::Unsupported,
        len: 0,
        checksum: Checksum::new(ChecksumAlg::Crc32c, 0),
      })
    }
  }
}
