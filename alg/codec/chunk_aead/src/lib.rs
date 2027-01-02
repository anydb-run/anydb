//! Zero-allocation chunked AEAD container, exact-capacity stream coalescer,
//! packed multipart index, and HKDF DEK envelope wrapping primitives.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod aad_v2;
#[cfg(feature = "aead")]
mod aead;
#[cfg(feature = "envelope")]
mod cenv_v2;
#[cfg(feature = "coalescer")]
mod coalescer;
#[cfg(feature = "envelope")]
mod envelope;
mod error;
#[cfg(feature = "envelope")]
mod kwp;
#[cfg(feature = "mp")]
mod mp;
#[cfg(feature = "aead")]
mod pipeline;
#[cfg(feature = "secret")]
mod secret;

pub use aad_v2::{
  AAD_V2_DOMAIN, AAD_V2_KIND_CHUNK, AAD_V2_KIND_ENVELOPE, CHUNK_AAD_FLAG_FINAL, CHUNK_AAD_V2_LEN,
  ChunkAadV2, ENVELOPE_AAD_V2_FIXED_LEN, EnvelopeAadV2, chunk_aad_v2, envelope_aad_v2,
};
#[cfg(feature = "aead")]
pub use aead::{
  AeadAlg, AeadKey, CHUNK_HDR_LEN, CHUNK_MAGIC, CHUNK_NONCE_LEN, CHUNK_OVERHEAD, CHUNK_TAG_LEN,
  ChunkHeader, DEFAULT_CHUNK_PLAIN_LEN, MAX_CHUNK_PLAIN_LEN, RangeSpan, SliceReq, open_chunk_into,
  open_chunked_all, open_chunked_slice, seal_chunk_into, seal_chunked_into,
};
#[cfg(feature = "envelope")]
pub use cenv_v2::{
  CENV_V2_ALG_AES256_KWP, CENV_V2_FORMAT_VER, CENV_V2_MAGIC, CENV_V2_PREFIX_LEN, CenvV2Header,
  CenvV2Wrapper, open_cenv_v2_secret, seal_cenv_v2_secret,
};
#[cfg(feature = "coalescer")]
pub use coalescer::{
  ChunkCfg, ChunkCoalescer, CoalescerStats, DEFAULT_OUT_COALESCE_LEN, MAX_OUT_COALESCE_LEN,
};
#[cfg(feature = "envelope")]
pub use envelope::{
  Dek, ENV_FORMAT_VER, ENV_HDR_PREFIX_LEN, EnvelopeHeader, KeyWrapper, LocalKeyWrapper,
  WRAP_DEK_LEN, WRAP_SALT_LEN,
};
pub use error::Error;
#[cfg(feature = "envelope")]
pub use kwp::{
  KWP_WRAPPED_DEK_LEN, aes_kwp_unwrap, aes_kwp_unwrap_32, aes_kwp_wrap, aes_kwp_wrap_32,
};
#[cfg(feature = "mp")]
pub use mp::{
  IDX_MAGIC, MP_ENTRY_LEN, MP_MAGIC, MP_MIN_HDR_LEN, MP_TRAILER_LEN, MpTrailer, PartSpan,
  decode_mp_header, decode_mp_index, decode_mp_trailer, encode_mp_header, encode_mp_index_trailer,
  mp_header_len, verify_mp_header_trailer,
};
#[cfg(feature = "aead")]
pub use pipeline::{
  PIPELINE_FORMAT_VER, PIPELINE_HDR_LEN, PIPELINE_MAGIC, PIPELINE_MIN_LEN, PIPELINE_TRAILER_LEN,
  PipelineCompAlg, PipelineSealCfg, PipelineSealed, open_pipeline_plain, open_pipeline_with,
  seal_pipeline_plain, seal_pipeline_with, verify_pipeline_crc32c,
};
#[cfg(feature = "secret")]
pub use secret::{
  SECRET_FORMAT_VER, SECRET_HDR_LEN, SECRET_MAGIC, SECRET_OVERHEAD, SecretHeader, SecretScope,
  open_secret, open_secret_into, open_secret_with, peek_secret_key_ver, seal_secret,
  seal_secret_into, seal_secret_with_alg,
};
#[cfg(any(
  feature = "aead",
  feature = "envelope",
  feature = "secret",
  feature = "coalescer"
))]
pub use zeroize::Zeroizing;
