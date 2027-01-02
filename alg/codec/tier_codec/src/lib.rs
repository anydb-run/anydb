//! Tiered safe compression codec with FearlessSIMD entropy probing, decompression bomb limits,
//! and cooperative executor yielding.
//!
//! Designed for single-core `!Send` storage engines: [`LocalTierCodec`] reuses
//! `lz4_flex::block::CompressTable` and pure-Rust `mzstd` encoder/decoder
//! instances across calls with zero C FFI and zero cross-thread locks.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod any_frame;
mod backend;
mod codec;
mod entropy;
mod error;
mod frame;
mod policy;
mod text_block;

pub use any_frame::{pack_anyframe, unpack_anyframe, unpack_anyframe_exact};
pub use backend::{DecodeDict, PreparedDict};
pub use codec::{EncodeOpts, EncodedFrame, EncodedRef, EncodedSlice, LocalTierCodec};
pub use entropy::{
  ENTROPY_PROBE_MIN_BYTES, ENTROPY_SAMPLE_BYTES, EntropyReport, has_incompressible_magic,
  probe_entropy,
};
pub use error::CodecError;
pub use frame::{
  CODEC_TAG_MASK, FRAME_FLAG_HAS_DICT_ID, pack_crc_frame, unpack_crc_frame, with_local_tier_codec,
};
pub use policy::{
  CodecKind, CodecPolicy, DEFAULT_MAX_FRAME_RAW_BYTES, DEFAULT_MAX_WINDOW_LOG,
  DEFAULT_SAVINGS_SHIFT, DEFAULT_SCRATCH_RETAIN_BYTES, DEFAULT_TIME_BUDGET_US, DefaultCodecPolicy,
  MIN_COMPRESS_INPUT_BYTES, TierProfile,
};
pub use text_block::{
  ColumnBlockCodec, ColumnKind, TextColumnBlock, pack_text_column_frame, unpack_text_column_frame,
};
