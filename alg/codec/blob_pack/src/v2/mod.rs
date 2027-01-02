//! `BLPK v2` small-object pack format with 24-byte algorithm-aware needle headers,
//! 128-bit package content digests, and optional pack-level envelope tails.

mod builder;
mod format;
mod view;

pub use builder::{PackBuilderV2, PackV2Opts};
pub use format::{
  MAX_DIGEST_ALG, NEEDLE_FLAG_COMPRESSED, NEEDLE_FLAG_ENCRYPTED, NEEDLE_HDR_V2_LEN, NeedleAlgFlags,
  NeedleHdrV2, NeedleSpanV2, PACK_FLAG_COMPRESSED_NEEDLES, PACK_FLAG_CONTENT_DIGEST,
  PACK_FLAG_ENCRYPTED_NEEDLES, PACK_FLAG_HAS_ENVELOPE, PACK_INCOMPAT_ENVELOPE_REQUIRED,
  PACK_INCOMPAT_KNOWN_MASK, PACK_INCOMPAT_NEEDLE_ALG, PackTrailerV2, TRAILER_V2_LEN, VERSION_V2,
  encode_needle_header_v2, padded_needle_len_v2,
};
pub use view::{
  PackIndexRefV2, PackViewV2, decode_needle_record_v2, decode_needle_record_v2_checked,
};
