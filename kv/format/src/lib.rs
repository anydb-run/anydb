//! Fine-grained SST block, chunked `xor_filter`, `prefix_block` index, WAL, and Manifest format.

mod block;
mod codec;
mod error;
mod filter;
mod index;
mod manifest;
mod manifest_load;
mod paths;
mod sst;
mod wal;

pub use block::{
  BLOCK_HEADER_LEN, BlockBuilder, BlockEntry, DEFAULT_BLOCK_SIZE, DEFAULT_MAX_BLOCK_RAW_LEN,
  DataBlock, DataBlockCursor, DataBlockScanState, EntryKind, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE,
  peek_block_codec,
};
pub use codec::{
  COMPRESS_MIN_BYTES, CompressionKind, Crc32cHasher, DEFAULT_MAX_RAW_LEN, FormatCodec,
  MIN_SAVING_BPS, crc32c, decode_payload, encode_payload, meets_saving_threshold,
};
pub use error::{FormatErr, FormatResult};
pub use filter::{
  FILTER_CHUNK_KEYS, FILTER_HEADER_LEN, FILTER_MAGIC, FilterKeyDomain, FilterKind, FilterPolicy,
  KeySplitFn, MAX_FILTER_CHUNK_KEYS, SMALL_FILTER_KEY_LIMIT, SstFilter, SstFilterBuilder,
  SstFilterRef, full_key_split, mvcc_user_key_split, parse_filter_header_key_domain,
};
pub use index::{
  BlockHandle, DEFAULT_INDEX_INLINE_THRESHOLD, DEFAULT_INDEX_PARTITION_BYTES,
  DEFAULT_MAX_INDEX_BYTES, DEFAULT_MAX_INDEX_ENTRIES, EncodedIndex, INDEX_HEADER_LEN, INDEX_MAGIC,
  IndexEntry, SstIndex, SstIndexCursor, SstIndexRef, shortest_separator,
  shortest_separator_for_domain,
};
pub use manifest::{
  DEFAULT_MAX_MANIFEST_BYTES, DEFAULT_MAX_MANIFEST_CHECKPOINTS, DEFAULT_MAX_MANIFEST_KEY_BYTES,
  DEFAULT_MAX_MANIFEST_SSTS, MANIFEST_HEADER_LEN, MANIFEST_MAGIC, Manifest, ManifestCheckpoint,
  ManifestLimits, SstMeta, VERSION_EDIT_HEADER_LEN, VERSION_EDIT_MAGIC, VersionEdit,
  apply_checkpoint_delta, apply_version_edit, apply_version_edit_indexed,
  apply_version_edit_with_domain, decode_manifest, decode_manifest_with_limits,
  decode_manifest_with_limits_with_domain, decode_version_edit, decode_version_edit_with_limits,
  decode_version_edit_with_limits_with_domain, encode_manifest, encode_version_edit,
  encode_version_edit_with_domain, try_encode_manifest, try_encode_manifest_with_domain,
  validate_edit_against_indexed,
};
pub use manifest_load::{
  LoadedManifestState, MAX_MANIFEST_LOAD_ATTEMPTS, ManifestLoadErr, join_bounded,
  load_manifest_with_edits, load_manifest_with_edits_with_domain,
};
pub use paths::{
  manifest_edit_key, manifest_edit_prefix, parse_manifest_edit_seq, parse_sst_key_id,
  parse_wal_seq, scope_shard_id, shard_manifest_key, shard_segment, shard_sst_key, sst_obj_key,
  sst_prefix, sst_prefix_for_scope, wal_key, wal_prefix, wal_tail_key, wal_tail_prefix,
};
pub use sst::{
  BuiltSst, CHECKSUM_TYPE_CRC32C, FOOTER_LEN, FORMAT_VER, SST_MAGIC, SST_TAIL_PREFETCH_BYTES,
  SstBuilder, SstFooter, SstStreamBuilder, SstTail, slice_in_window,
};
pub use wal::{
  DEFAULT_WAL_MAX_FRAME_BYTES, DEFAULT_WAL_MAX_TOTAL_BYTES, WAL_COMPRESS_THRESHOLD, WAL_FLAG_BATCH,
  WAL_HEADER_LEN, WAL_MAGIC, WAL_OP_DELETE, WAL_OP_PUT, WalDecodeLimits, WalOp, WalRecord,
  WalRecovery, decode_wal_stream, decode_wal_stream_with_limits, encode_wal_batch,
  encode_wal_batch_ref, encode_wal_batch_ref_into, encode_wal_frame, encode_wal_frame_ref,
  encode_wal_frame_ref_into, encode_wal_frame_with, encode_wal_frame_with_into,
  peek_wal_frame_codec,
};
