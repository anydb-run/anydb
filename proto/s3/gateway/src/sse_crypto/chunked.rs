//! Chunked AEAD sealing/opening helpers (`CHKAEAD1` / `CHKMP001`).

use chunk_aead::{AeadAlg, ChunkHeader, DEFAULT_CHUNK_PLAIN_LEN, seal_chunked_into};

use super::{map_chunk_err, ssec_object_aad};
use crate::{
  error::S3Result,
  meta::SseAlg,
  ssec_mp::{ChunkedOpenReq, open_chunked_stored_checked},
};

/// Computes exact stored byte length for a `chunk_aead` chunked container of `plain_len` bytes.
pub(crate) fn chunked_sealed_total_len(plain_len: u64, chunk_plain_len: u32) -> S3Result<u64> {
  ChunkHeader::with_nonce_prefix(AeadAlg::Aes256Gcm, chunk_plain_len, plain_len, [0u8; 12])
    .and_then(|h| h.total_sealed_len())
    .map_err(map_chunk_err)
}

/// Encrypts `plain` as a `CHKAEAD1` chunked AEAD container enabling O(Range) chunk decryption.
pub fn seal_sse_c_chunked(key: &[u8; 32], aad: &[u8], plain: &[u8]) -> S3Result<Vec<u8>> {
  let mut out = Vec::new();
  seal_chunked_into(
    AeadAlg::Aes256Gcm,
    DEFAULT_CHUNK_PLAIN_LEN,
    key,
    aad,
    plain,
    &mut out,
  )
  .map_err(map_chunk_err)?;
  Ok(out)
}

/// Decrypts either a `CHKAEAD1` container or a packed `CHKMP001` multipart container.
pub fn open_sse_c_stored(
  key: &[u8; 32],
  bucket_id: u64,
  obj_key: &str,
  multipart_parts: u32,
  raw: &[u8],
) -> S3Result<Vec<u8>> {
  let aad = ssec_object_aad(bucket_id, obj_key)?;
  open_chunked_stored_checked(
    &ChunkedOpenReq {
      key,
      bucket_id,
      obj_key,
      sse_alg: SseAlg::None,
      kms_key_id: "",
      aad: &aad,
      multipart_parts,
      expected_plain_len: None,
    },
    raw,
  )
}
