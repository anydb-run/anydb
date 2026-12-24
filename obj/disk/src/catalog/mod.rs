//! Persistent ordered object catalog built on `prefix_block`, `eliasfano`, and `icode`.

mod cursor;
mod index;
mod wal;

use anydb_spi_obj::{Checksum, CodecKind, ObjKey, ObjMeta, StreamClass};
use anydb_spi_type::Epoch;
use icode::{Decode, Encode};

pub use cursor::CatalogCursor;
pub(crate) use cursor::list_page_with_cursor;
pub use index::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CATALOG_LOCK_FILE, CATALOG_WAL_FILE,
  CatalogIndex, CheckpointMeta,
};
pub(crate) use wal::{append_wal_record, read_wal_tail, truncate_wal};

/// Volume identifier reserved for standalone offset-0 `.aobj` files.
///
/// Positive volume IDs (`vol_id > 0`) are reserved for immutable packed volumes (`O10`).
pub const STANDALONE_VOL_ID: u64 = 0;

/// Ordered catalog value pointing to either a standalone `.aobj` file or a packed volume slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogEntry {
  /// Backing volume ID (`0` = standalone `.aobj` file).
  pub vol_id: u64,
  /// Payload byte offset inside the backing volume (`0` for standalone files).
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
    key_len: u16,
    obj_gen: u64,
    etag: u64,
    checksum_alg: u8,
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
}

/// Unified commit WAL record sharing `lsn` and optional `EpochFence` guard.
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub(crate) struct CommitRecord {
  pub(crate) lsn: u64,
  pub(crate) fence_scope: Option<String>,
  pub(crate) fence_epoch: u64,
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
