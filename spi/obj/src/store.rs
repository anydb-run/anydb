//! Per-core `!Send` object storage traits.

use core::future::Future;

use anydb_spi_type::Epoch;

use crate::{
  checksum::{Checksum, ChecksumAlg},
  direct::{DirectBypassReason, DirectTransferProbe, ObjReadSession, PinnedFileSpan, PinnedSource},
  error::{ObjErr, ObjResult, VolResult},
  page::{ReadPage, ReadPageReq},
  types::{
    DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjStorageStats,
    PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec, StreamGetReq,
    StreamPutInit, VolKind,
  },
};

/// Single-threaded asynchronous object storage contract.
///
/// Implementations stay `!Send` so they live on one `hio` reactor without
/// cross-thread locks or `Arc`.
pub trait ObjStore {
  /// Stores `data` under `key` enforcing `cond`.
  ///
  /// Dropping the returned future may leave a durable mutation with an undetermined
  /// outcome; callers must not treat a cancelled write as definitely unapplied.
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

  /// Reads bounded catalog data in one batch. Backends without batch support must
  /// reject the operation instead of returning a partial page or issuing per-key reads.
  fn read_page(&self, _req: ReadPageReq<'_>) -> impl Future<Output = ObjResult<ReadPage>> {
    async { Err(ObjErr::Protocol("catalog batch reads unsupported".into())) }
  }

  /// Confirms the absence of live keys after an exclusive cursor directly from the
  /// authoritative catalog. Never derive this proof from a cached listing.
  fn prefix_empty(
    &self,
    prefix: &str,
    start_after: Option<&ListCursor>,
  ) -> impl Future<Output = ObjResult<bool>> {
    async move {
      let mut scan = ListPageReq::prefix(prefix, 1);
      scan.start_after = start_after.cloned();
      let page = self.read_page(ReadPageReq::Scan(&scan)).await?;
      Ok(page.item_li.is_empty() && page.next_cursor.is_none())
    }
  }

  /// Advances the fencing epoch of `scope` strictly monotonically.
  ///
  /// Returns `ObjErr::StaleEpoch` when `epoch` is not greater than the current
  /// fenced epoch for `scope`.
  fn fence_epoch(&self, scope: &str, epoch: Epoch) -> impl Future<Output = ObjResult<Epoch>>;

  /// Returns a canonical non-zero 16-byte cluster or volume identity for cache isolation if known.
  fn cluster_identity(&self) -> Option<[u8; 16]> {
    None
  }

  /// Returns the safe maximum single-object payload byte limit for streaming writes if bounded
  /// by backend segment/frame geometry, or `None` when the backend shards or has no fixed ceiling.
  fn max_stream_obj_bytes(&self) -> Option<u64> {
    None
  }

  /// Packs `items` into an aligned immutable `BlobPack` volume at `pack_key` and
  /// returns committed volume metadata with exact per-needle locators.
  fn put_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> impl Future<Output = ObjResult<PackSealResult>> {
    let _ = (pack_key, pack_id, items, cond);
    async { Err(ObjErr::Protocol("packed batch writes unsupported".into())) }
  }

  /// Reads and verifies one needle payload using its cached [`PackedNeedleRef`].
  fn get_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> impl Future<Output = ObjResult<Vec<u8>>> {
    let _ = (pack_key, needle);
    async { Err(ObjErr::Protocol("packed needle reads unsupported".into())) }
  }

  /// Reads `[range.off, range.off + range.len)` from a packed needle after verifying
  /// the full needle checksum and identity.
  fn range_read_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> impl Future<Output = ObjResult<Vec<u8>>> {
    let _ = (pack_key, needle, range);
    async {
      Err(ObjErr::Protocol(
        "packed needle range reads unsupported".into(),
      ))
    }
  }

  /// Rewrites `live_blob_ids` from `old_pack_key` into `new_pack_key`, retires
  /// `old_pack_key`, and returns updated needle locators (or `None` when empty).
  fn compact_packed_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> impl Future<Output = ObjResult<Option<PackSealResult>>> {
    let _ = (old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond);
    async { Err(ObjErr::Protocol("packed compaction unsupported".into())) }
  }

  /// Applies an incremental signed byte delta to pack volume and live needle statistics.
  fn record_pack_stat_delta(&self, _total_delta: i64, _live_delta: i64) {}

  /// Applies an incremental signed byte delta to deduplicated blob reference statistics.
  fn record_blob_ref_delta(&self, _logical_delta: i64, _unique_delta: i64) {}

  /// Flushes any buffered stat deltas to the backing store.
  fn flush_stat_deltas(&self) -> impl Future<Output = ()> {
    async {}
  }

  /// Deletes a retired empty pack volume whose needles were already reported dead via
  /// [`Self::record_pack_stat_delta`].
  fn delete_empty_pack(
    &self,
    key: &ObjKey,
    cond: DeleteCond,
  ) -> impl Future<Output = ObjResult<bool>> {
    self.delete(key, cond)
  }

  /// Returns summary pack and deduplication telemetry tracked by this store.
  fn storage_stats(&self) -> ObjStorageStats {
    ObjStorageStats::default()
  }
}

/// Single-threaded asynchronous block or directory-segment volume contract.
///
/// Implementations stay `!Send` without cross-thread locks and enforce alignment
/// and bounds checks consistently across `RawBlock`, `DirSeg`, and `Mem` backends.
pub trait VolStore {
  /// Pinned direct-transfer source type produced by [`Self::resolve_pinned_file_span`].
  type PinnedFile: PinnedSource;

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
  ) -> impl Future<Output = VolResult<Option<PinnedFileSpan<Self::PinnedFile>>>> {
    let _ = (offset, len);
    async move { Ok(None) }
  }
}

/// Bounded-window chunked streaming contract supporting backpressure and cancellation.
pub trait ObjStreamStore {
  /// Pinned direct-transfer source type returned by [`Self::probe_direct_transfer`].
  type PinnedFile: PinnedSource;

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
  ) -> impl Future<Output = ObjResult<DirectTransferProbe<Self::PinnedFile>>> {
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
