//! Sans-IO immutable small-file pack volume format using `ptr_mph` and `eliasfano`.
//!
//! Aggregates small and medium blobs into aligned append-only volumes with a
//! compact footer index and strict dual CRC32C verification so object storage
//! avoids per-file POSIX inode exhaustion while supporting single-IO range reads.

#![no_std]

extern crate alloc;

mod builder;
mod compact;
mod error;
mod format;
mod stream;
pub mod v2;
mod view;

pub use builder::PackBuilder;
pub use compact::{CompactionPicker, CompactionPolicy, PackStat};
pub use error::Error;
pub use format::{
  MAGIC, MAX_ALIGN_SHIFT, MIN_ALIGN_SHIFT, NEEDLE_HDR_LEN, NeedleSpan, PackTrailer, TRAILER_LEN,
  VERSION,
};
pub use stream::{
  NeedlePlacement, PackFooter, PackIndexBuilder, encode_needle_header, padded_needle_len,
};
pub use v2::{
  MAX_DIGEST_ALG, NEEDLE_FLAG_COMPRESSED, NEEDLE_FLAG_ENCRYPTED, NEEDLE_HDR_V2_LEN, NeedleAlgFlags,
  NeedleHdrV2, NeedleSpanV2, PACK_FLAG_COMPRESSED_NEEDLES, PACK_FLAG_CONTENT_DIGEST,
  PACK_FLAG_ENCRYPTED_NEEDLES, PACK_FLAG_HAS_ENVELOPE, PACK_INCOMPAT_ENVELOPE_REQUIRED,
  PACK_INCOMPAT_KNOWN_MASK, PACK_INCOMPAT_NEEDLE_ALG, PackBuilderV2, PackIndexRefV2, PackTrailerV2,
  PackV2Opts, PackViewV2, TRAILER_V2_LEN, VERSION_V2, decode_needle_record_v2,
  decode_needle_record_v2_checked, encode_needle_header_v2, padded_needle_len_v2,
};
pub use view::{PackIndexRef, PackIter, PackView, decode_needle_record};
