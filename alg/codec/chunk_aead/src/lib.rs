//! Zero-allocation chunked AEAD container, exact-capacity stream coalescer,
//! packed multipart index, and HKDF DEK envelope wrapping primitives.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod aead;
mod coalescer;
mod envelope;
mod error;
mod mp;
mod secret;

pub use aead::{
  AeadAlg, AeadKey, CHUNK_HDR_LEN, CHUNK_MAGIC, CHUNK_NONCE_LEN, CHUNK_OVERHEAD, CHUNK_TAG_LEN,
  ChunkHeader, DEFAULT_CHUNK_PLAIN_LEN, MAX_CHUNK_PLAIN_LEN, RangeSpan, SliceReq, open_chunk_into,
  open_chunked_all, open_chunked_slice, seal_chunk_into, seal_chunked_into,
};
pub use coalescer::{
  ChunkCfg, ChunkCoalescer, CoalescerStats, DEFAULT_OUT_COALESCE_LEN, MAX_OUT_COALESCE_LEN,
};
pub use envelope::{
  Dek, ENV_FORMAT_VER, ENV_HDR_PREFIX_LEN, EnvelopeHeader, KeyWrapper, LocalKeyWrapper,
  WRAP_DEK_LEN, WRAP_SALT_LEN,
};
pub use error::Error;
pub use mp::{
  IDX_MAGIC, MP_ENTRY_LEN, MP_MAGIC, MP_MIN_HDR_LEN, MP_TRAILER_LEN, MpTrailer, PartSpan,
  decode_mp_header, decode_mp_index, decode_mp_trailer, encode_mp_header, encode_mp_index_trailer,
  mp_header_len, verify_mp_header_trailer,
};
pub use secret::{
  SECRET_FORMAT_VER, SECRET_HDR_LEN, SECRET_MAGIC, SECRET_OVERHEAD, SecretHeader, SecretScope,
  open_secret, open_secret_into, open_secret_with, peek_secret_key_ver, seal_secret,
  seal_secret_into, seal_secret_with_alg,
};
pub use zeroize::Zeroizing;
