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
  DataBlock, EntryKind, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE, peek_block_codec,
};
pub use codec::{
  COMPRESS_MIN_BYTES, CompressionKind, Crc32cHasher, DEFAULT_MAX_RAW_LEN, MIN_SAVING_BPS, crc32c,
  decode_payload, encode_payload, meets_saving_threshold,
};
pub use error::{FormatErr, FormatResult};
pub use filter::{
  FILTER_CHUNK_KEYS, FILTER_HEADER_LEN, FILTER_MAGIC, FilterKind, FilterPolicy,
  MAX_FILTER_CHUNK_KEYS, SMALL_FILTER_KEY_LIMIT, SstFilter, SstFilterBuilder, SstFilterRef,
};
pub use index::{
  BlockHandle, DEFAULT_MAX_INDEX_BYTES, DEFAULT_MAX_INDEX_ENTRIES, INDEX_HEADER_LEN, INDEX_MAGIC,
  IndexEntry, IndexEntryRef, SstIndex, SstIndexRef,
};
pub use manifest::{
  DEFAULT_MAX_MANIFEST_BYTES, DEFAULT_MAX_MANIFEST_KEY_BYTES, DEFAULT_MAX_MANIFEST_SSTS,
  MANIFEST_HEADER_LEN, MANIFEST_MAGIC, Manifest, ManifestLimits, SstMeta, decode_manifest,
  decode_manifest_with_limits, encode_manifest, try_encode_manifest,
};
pub use sst::{
  BuiltSst, FOOTER_LEN, FORMAT_VER, SST_MAGIC, SstBuilder, SstFooter, SstStreamBuilder, SstTail,
};
pub use wal::{
  DEFAULT_WAL_MAX_FRAME_BYTES, DEFAULT_WAL_MAX_TOTAL_BYTES, WAL_COMPRESS_THRESHOLD, WAL_FLAG_BATCH,
  WAL_HEADER_LEN, WAL_MAGIC, WAL_OP_DELETE, WAL_OP_PUT, WalDecodeLimits, WalOp, WalRecord,
  WalRecovery, decode_wal_stream, decode_wal_stream_with_limits, encode_wal_batch,
  encode_wal_batch_ref, encode_wal_frame, encode_wal_frame_ref, encode_wal_frame_with,
  peek_wal_frame_codec,
};
