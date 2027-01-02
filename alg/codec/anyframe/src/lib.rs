//! Unified 24-byte little-endian self-describing persistence envelope (`AnyFrame v1`).

#![no_std]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[cfg(feature = "alloc")]
extern crate alloc;

mod error;
mod hdr;

pub use error::Error;
#[cfg(feature = "alloc")]
pub use hdr::encode_frame;
pub use hdr::{
  ANYFRAME_HDR_LEN, AnyFrameHdr, AnyFrameRef, ChecksumAlg, CompAlg, EncAlg, FrameSpec,
  INCOMPAT_CANONICAL_STRICT, INCOMPAT_COMPRESSED, INCOMPAT_DETACHED_PAYLOAD, INCOMPAT_ENCRYPTED,
  INCOMPAT_HAS_EXT_HDR, INCOMPAT_HAS_TLV_TAIL, INCOMPAT_KNOWN_MASK, combine_payload_crc,
  decode_frame, decode_header, decode_prefix, encode_frame_into,
};
