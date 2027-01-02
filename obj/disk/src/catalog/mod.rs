//! Persistent tiered immutable LSM object catalog built on `prefix_block`, `eliasfano`, and `zerocopy`.

mod block_cache;
mod compact;
mod cursor;
pub(crate) mod format;
mod index;
mod lsm;
mod page_cache;
mod seg_log;
mod wal;

use anydb_spi_obj::{Checksum, CodecKind, ObjKey, ObjMeta, StreamClass};
use anydb_spi_type::Epoch;
pub(crate) use block_cache::core_block_cache_usage;
pub(crate) use compact::{
  ChunkedCompactJob, L1_TARGET_BYTES, TempFilesGuard, compact_segments_chunked, plan_compaction,
};
pub use cursor::CatalogCursor;
pub(crate) use cursor::list_page_with_cursor;
use icode::{Decode, Encode};
pub use index::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, CATALOG_WAL_FILE,
  CatalogIndex, CheckpointMeta,
};
pub(crate) use lsm::{
  ApplyCompactionReq, CATALOG_MAN_FILE, CatalogLsm, FlushReq, LsmSegment, clean_catalog_leftovers,
};
pub use page_cache::CatalogPageCacheStats;
pub(crate) use page_cache::{
  PageCacheKey, PageCacheKeyRef, alloc_store_cache_id, core_page_cache_stats, insert_page_cache,
  invalidate_store_pages, lookup_page_cache,
};
pub(crate) use seg_log::{
  SegTableRef, append_seg_log, remove_obsolete_seg_files, remove_seg_gen_files,
  should_roll_seg_log, validate_ref as validate_seg_ref, write_seg_snapshot,
};
pub(crate) use wal::{
  WalTailReader, WalWriter, encode_wal_frame, read_wal_tail_streaming, run_checkpoint_hook,
};
#[cfg(feature = "test-support")]
pub use wal::{WitnessFile, WitnessFs, WitnessIoFuture, swap_witness_fs};

/// Unassigned volume identifier (`0` reserved; active packed segment volumes use `seg_id + 1`).
pub const STANDALONE_VOL_ID: u64 = 0;

/// Ordered catalog value pointing to an object frame inside a packed segment volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogEntry {
  /// Backing segment volume ID (`seg_id + 1`).
  pub vol_id: u64,
  /// Frame byte offset inside the backing segment volume.
  pub offset: u64,
  /// Unpadded payload length in bytes.
  pub size_byte: u64,
  /// Stored payload length in bytes on disk after optional compression.
  pub stored_len: u32,
  /// UTF-8 key byte length stored inside the segment frame.
  pub key_len: u16,
  /// Monotonic object generation/version counter.
  pub obj_gen: u64,
  /// Deterministic content hash / version tag.
  pub etag: u64,
  /// Algorithm-tagged checksum over the full payload.
  pub checksum: Checksum,
  /// Fencing epoch that published this entry.
  pub epoch: Epoch,
  /// Unified commit WAL log sequence number.
  pub lsn: u64,
  /// Deterministic 128-bit content digest over the uncompressed object payload.
  pub content_digest: [u8; 16],
  /// Compression codec recorded for this object.
  pub codec: CodecKind,
  /// High-entropy hint passed through on write.
  pub high_entropy_hint: bool,
  /// Lifecycle stream classification assigned on write.
  pub stream_class: StreamClass,
}

impl CatalogEntry {
  /// Converts this catalog entry and validated key into [`ObjMeta`].
  #[inline]
  pub fn into_meta(self, key: ObjKey) -> ObjMeta {
    ObjMeta {
      key,
      size_byte: self.size_byte,
      etag: self.etag,
      checksum: self.checksum,
      epoch: self.epoch,
      version: self.obj_gen,
      codec: self.codec,
      high_entropy_hint: self.high_entropy_hint,
      stream_class: self.stream_class,
    }
  }
}

/// Access counters proving bounded tree traversal without directory enumeration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CatalogScanStats {
  /// Number of on-disk B+ tree nodes (internal + leaf blocks) read.
  pub tree_nodes_visited: usize,
  /// Number of candidate key entries evaluated during iteration.
  pub candidates_visited: usize,
  /// Number of OS directory enumerations performed (always `0`).
  pub dir_enumerations: usize,
}

/// Summary metrics emitted after writing a catalog checkpoint.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CatalogCheckpointStats {
  /// Number of live indexed keys in the checkpoint.
  pub entry_cnt: u64,
  /// Number of leaf blocks written.
  pub leaf_cnt: u32,
  /// Total tree height (`0` when empty, `1` for single-leaf tree, etc.).
  pub tree_height: u16,
  /// Highest unified WAL LSN included in this checkpoint.
  pub checkpoint_lsn: u64,
}

/// In-memory overlay mutation applied on top of the latest checkpointed [`CatalogIndex`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeltaOp {
  Put(CatalogEntry),
  Tombstone { lsn: u64, epoch: Epoch },
}

/// Lifecycle state of one physical segment tracked in `catalog.man`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Encode, Decode)]
#[repr(u8)]
pub(crate) enum SegLifecycleState {
  /// Unallocated or reclaimed segment slot available for reuse.
  #[default]
  Free = 0,
  /// Currently open segment accepting new frame appends.
  Active = 1,
  /// Sealed immutable segment holding live and/or obsolete frames.
  Sealed = 2,
  /// Sealed segment undergoing live-frame evacuation before reclamation.
  Evacuating = 3,
  /// Fully evacuated segment awaiting discard and generation bump.
  Draining = 4,
}

/// Per-segment lifecycle and live-accounting entry persisted in `catalog.man`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Encode, Decode)]
pub(crate) struct SegMetaEntry {
  /// Physical segment identifier.
  pub(crate) seg_id: u32,
  /// Monotonic segment incarnation generation.
  pub(crate) seg_gen: u64,
  /// Current lifecycle state of this segment.
  pub(crate) state: SegLifecycleState,
  /// Total live frame/payload bytes remaining in this segment.
  pub(crate) live_bytes: u64,
  /// Total live object entries remaining in this segment.
  pub(crate) live_count: u64,
}

/// Durable append window of the active segment persisted in `catalog.man`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Encode, Decode)]
pub(crate) struct ActiveSegBoundary {
  /// Active physical segment identifier.
  pub(crate) seg_id: u32,
  /// Incarnation generation of the active segment.
  pub(crate) seg_gen: u64,
  /// Starting byte offset of this active append window.
  pub(crate) start_off: u64,
  /// Highest durably committed byte offset inside the active segment.
  pub(crate) commit_off: u64,
}

/// Mutation payload recorded inside a unified [`CommitRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub(crate) enum CommitOp {
  /// Atomically publishes or overwrites an object directory entry.
  Publish {
    key: String,
    vol_id: u64,
    offset: u64,
    size_byte: u64,
    stored_len: u32,
    obj_gen: u64,
    etag: u64,
    content_digest: [u8; 16],
    checksum_val: u32,
    epoch: u64,
    meta_flags: u8,
  },
  /// Marks an object key deleted.
  Tombstone { key: String, epoch: u64 },
  /// Advances a fencing scope monotonically.
  EpochFence { scope: String, epoch: u64 },
  /// Publishes a superblock sequence bump across concurrent store handles.
  SuperblockSync { seq: u64 },
  /// Records opening a segment slot at `seg_gen` and `start_off`.
  SegOpened {
    seg_id: u32,
    seg_gen: u64,
    start_off: u64,
  },
  /// Records sealing an active segment at `end_off`.
  SegSealed {
    seg_id: u32,
    seg_gen: u64,
    end_off: u64,
  },
  /// Relocates a live object frame from an evacuating segment into a destination segment.
  SegRelocated {
    key: String,
    old_seg_id: u32,
    old_seg_gen: u64,
    old_off: u64,
    new_seg_id: u32,
    new_seg_gen: u64,
    new_off: u64,
    size_byte: u64,
    stored_len: u32,
    obj_gen: u64,
    etag: u64,
    content_digest: [u8; 16],
    checksum_val: u32,
    epoch: u64,
    meta_flags: u8,
  },
  /// Marks an evacuated segment reclaimed with bumped generation `new_gen`.
  SegReclaimed { seg_id: u32, new_gen: u64 },
}

/// Unified commit WAL record sharing `lsn` and optional `EpochFence` guard.
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub(crate) struct CommitRecord {
  pub(crate) lsn: u64,
  pub(crate) fence: Option<(String, u64)>,
  pub(crate) op: CommitOp,
}

/// Computes the strict exclusive lexicographical upper bound for `prefix`.
///
/// Returns `None` when `prefix` is empty or consists solely of `0xFF` bytes.
pub fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
  let pos = prefix.iter().rposition(|&b| b < u8::MAX)?;
  let mut bound = prefix[..=pos].to_vec();
  bound[pos] += 1;
  Some(bound)
}
