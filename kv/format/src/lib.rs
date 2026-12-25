//! Fine-grained SST block, chunked `xor_filter`, flat `eliasfano` index, WAL, and Manifest format.

mod block;
mod codec;
mod error;
mod filter;
mod index;
mod manifest;
mod sst;
mod wal;

pub use block::{
  BLOCK_HEADER_LEN, BlockBuilder, BlockEntry, DEFAULT_BLOCK_SIZE, DEFAULT_MAX_BLOCK_RAW_LEN,
  DataBlock, DataBlockCursor, DataBlockScanState, EntryKind, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE,
  peek_block_codec,
};
pub use codec::{
  COMPRESS_MIN_BYTES, CompressionKind, Crc32cHasher, DEFAULT_MAX_RAW_LEN, MIN_SAVING_BPS, crc32c,
  decode_payload, encode_payload, meets_saving_threshold,
};
pub use error::{FormatErr, FormatResult};
pub use filter::{
  FILTER_CHUNK_KEYS, FILTER_HEADER_LEN, FILTER_MAGIC, FilterKeyDomain, FilterKind, FilterPolicy,
  KeySplitFn, MAX_FILTER_CHUNK_KEYS, SMALL_FILTER_KEY_LIMIT, SstFilter, SstFilterBuilder,
  SstFilterRef, full_key_split, mvcc_user_key_split,
};
pub use index::{
  BlockHandle, DEFAULT_INDEX_INLINE_THRESHOLD, DEFAULT_INDEX_PARTITION_BYTES,
  DEFAULT_MAX_INDEX_BYTES, DEFAULT_MAX_INDEX_ENTRIES, EncodedIndex, INDEX_HEADER_LEN, INDEX_MAGIC,
  IndexEntry, SstIndex, SstIndexCursor, SstIndexRef, shortest_separator,
};
pub use manifest::{
  DEFAULT_MAX_MANIFEST_BYTES, DEFAULT_MAX_MANIFEST_KEY_BYTES, DEFAULT_MAX_MANIFEST_SSTS,
  MANIFEST_HEADER_LEN, MANIFEST_MAGIC, Manifest, ManifestLimits, SstMeta, VERSION_EDIT_HEADER_LEN,
  VERSION_EDIT_MAGIC, VersionEdit, apply_version_edit, apply_version_edit_indexed, decode_manifest,
  decode_manifest_with_limits, decode_version_edit, decode_version_edit_with_limits,
  encode_manifest, encode_version_edit, try_encode_manifest, validate_edit_against_indexed,
};
pub use sst::{
  BuiltSst, CHECKSUM_TYPE_CRC32C, FOOTER_LEN, FORMAT_VER, SST_MAGIC, SST_TAIL_PREFETCH_BYTES,
  SstBuilder, SstFooter, SstStreamBuilder, SstTail, slice_in_window,
};
pub use wal::{
  DEFAULT_WAL_MAX_FRAME_BYTES, DEFAULT_WAL_MAX_TOTAL_BYTES, WAL_COMPRESS_THRESHOLD, WAL_FLAG_BATCH,
  WAL_FLAG_COMPRESSED, WAL_FLAG_ENCRYPTED, WAL_FLAG_GEO_ORIGIN_TAG, WAL_HEADER_LEN, WAL_MAGIC,
  WAL_OP_DELETE, WAL_OP_PUT, WalDecodeLimits, WalOp, WalRecord, WalRecovery, decode_wal_stream,
  decode_wal_stream_with_limits, encode_wal_batch, encode_wal_batch_ref, encode_wal_batch_ref_into,
  encode_wal_frame, encode_wal_frame_ref, encode_wal_frame_ref_into, encode_wal_frame_with,
  encode_wal_frame_with_into, peek_wal_frame_codec,
};
