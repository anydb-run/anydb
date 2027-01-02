//! Canonical AADv2 builders with domain separation and fixed/length-prefixed fields.

use crate::error::Error;

/// Domain separation prefix for all `chunk_aead` AADv2 payloads (`13` bytes).
pub const AAD_V2_DOMAIN: &[u8; 13] = b"anydb/aead/v2";

/// 1-byte sub-domain discriminator for chunk-level physical identity AADv2.
pub const AAD_V2_KIND_CHUNK: u8 = 0x01;

/// 1-byte sub-domain discriminator for envelope-level logical identity AADv2.
pub const AAD_V2_KIND_ENVELOPE: u8 = 0x02;

/// Bit 0 of `is_final_and_flags` indicating the final chunk of a stream/object.
pub const CHUNK_AAD_FLAG_FINAL: u16 = 1 << 0;

/// Fixed byte width of a serialized [`ChunkAadV2`] (`72` bytes).
pub const CHUNK_AAD_V2_LEN: usize = 13 + 1 + 16 + 8 + 16 + 8 + 8 + 2;

/// Fixed prefix/suffix overhead of [`EnvelopeAadV2`] excluding `key_bytes` (`72` bytes).
pub const ENVELOPE_AAD_V2_FIXED_LEN: usize = 13 + 1 + 16 + 8 + 8 + 8 + 8 + 2 + 4 + 4;

const STACK_ENV_AAD_LIMIT: usize = 256;

/// Chunk-level physical identity AADv2 (`72` bytes, zero allocation).
///
/// Layout:
/// `domain("anydb/aead/v2") | kind(0x01, 1B) | cluster_id(16B) | tenant_id(8B LE) |`
/// `blob_or_obj_id(16B) | incarnation(8B LE) | chunk_or_off(8B LE) | is_final_and_flags(2B LE)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkAadV2 {
  /// Cluster UUID (`16` bytes).
  pub cluster_id: [u8; 16],
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Immutable physical blob or object identifier (`16` bytes).
  pub blob_or_obj_id: [u8; 16],
  /// Physical incarnation / write generation counter.
  pub incarnation: u64,
  /// Chunk index or byte offset within the physical object.
  pub chunk_or_off: u64,
  /// Bit 0 (`CHUNK_AAD_FLAG_FINAL`) marks the final chunk; higher bits carry flags.
  pub is_final_and_flags: u16,
}

impl ChunkAadV2 {
  /// Serializes this physical chunk identity into a fixed 72-byte canonical AADv2 array.
  #[must_use]
  pub fn encode(&self) -> [u8; CHUNK_AAD_V2_LEN] {
    let mut out = [0_u8; CHUNK_AAD_V2_LEN];
    out[0..13].copy_from_slice(AAD_V2_DOMAIN);
    out[13] = AAD_V2_KIND_CHUNK;
    out[14..30].copy_from_slice(&self.cluster_id);
    out[30..38].copy_from_slice(&self.tenant_id.to_le_bytes());
    out[38..54].copy_from_slice(&self.blob_or_obj_id);
    out[54..62].copy_from_slice(&self.incarnation.to_le_bytes());
    out[62..70].copy_from_slice(&self.chunk_or_off.to_le_bytes());
    out[70..72].copy_from_slice(&self.is_final_and_flags.to_le_bytes());
    out
  }

  /// Returns a copy with `CHUNK_AAD_FLAG_FINAL` updated according to `is_final`.
  #[inline]
  #[must_use]
  pub const fn with_final(mut self, is_final: bool) -> Self {
    if is_final {
      self.is_final_and_flags |= CHUNK_AAD_FLAG_FINAL;
    } else {
      self.is_final_and_flags &= !CHUNK_AAD_FLAG_FINAL;
    }
    self
  }
}

/// Envelope-level logical identity AADv2 binding DEK wrapping to tenant, namespace, and KEK.
///
/// Layout:
/// `domain("anydb/aead/v2") | kind(0x02, 1B) | cluster_id(16B) | tenant_id(8B LE) |`
/// `bucket_or_table_id(8B LE) | incarnation(8B LE) | ver_seq_or_upload_id(8B LE) |`
/// `alg_flags(2B LE) | key_len(4B LE) | key_bytes | kek_id(4B LE)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvelopeAadV2<'a> {
  /// Cluster UUID (`16` bytes).
  pub cluster_id: [u8; 16],
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Logical bucket or table identifier.
  pub bucket_or_table_id: u64,
  /// Logical incarnation counter.
  pub incarnation: u64,
  /// Version sequence or multipart upload identifier.
  pub ver_seq_or_upload_id: u64,
  /// Algorithm and envelope flags bound into AAD.
  pub alg_flags: u16,
  /// Logical object/record key bytes (explicitly length-prefixed; `\0`-safe).
  pub key_bytes: &'a [u8],
  /// 32-bit KEK identifier bound to the wrapped DEK.
  pub kek_id: u32,
}

impl EnvelopeAadV2<'_> {
  /// Appends canonical AADv2 bytes into `out`.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<(), Error> {
    let key_len = u32::try_from(self.key_bytes.len()).map_err(|_| Error::TagTooLong)?;
    let total = ENVELOPE_AAD_V2_FIXED_LEN
      .checked_add(self.key_bytes.len())
      .ok_or(Error::ArithmeticOverflow)?;
    out.reserve(total);
    let mark = out.len();
    out.resize(mark + total, 0);
    self.write_into(&mut out[mark..], key_len);
    Ok(())
  }

  /// Encodes canonical AADv2 bytes into a newly allocated `Vec<u8>`.
  pub fn encode(&self) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    self.encode_into(&mut out)?;
    Ok(out)
  }

  /// Invokes `f` with canonical AADv2 bytes, avoiding heap allocation for short keys.
  pub fn with_encoded<R>(&self, f: impl FnOnce(&[u8]) -> R) -> Result<R, Error> {
    let key_len = u32::try_from(self.key_bytes.len()).map_err(|_| Error::TagTooLong)?;
    let total = ENVELOPE_AAD_V2_FIXED_LEN
      .checked_add(self.key_bytes.len())
      .ok_or(Error::ArithmeticOverflow)?;
    if total <= STACK_ENV_AAD_LIMIT {
      let mut stack = [0_u8; STACK_ENV_AAD_LIMIT];
      self.write_into(&mut stack[..total], key_len);
      return Ok(f(&stack[..total]));
    }
    let mut heap = vec![0_u8; total];
    self.write_into(&mut heap, key_len);
    Ok(f(&heap))
  }

  fn write_into(&self, dst: &mut [u8], key_len: u32) {
    dst[0..13].copy_from_slice(AAD_V2_DOMAIN);
    dst[13] = AAD_V2_KIND_ENVELOPE;
    dst[14..30].copy_from_slice(&self.cluster_id);
    dst[30..38].copy_from_slice(&self.tenant_id.to_le_bytes());
    dst[38..46].copy_from_slice(&self.bucket_or_table_id.to_le_bytes());
    dst[46..54].copy_from_slice(&self.incarnation.to_le_bytes());
    dst[54..62].copy_from_slice(&self.ver_seq_or_upload_id.to_le_bytes());
    dst[62..64].copy_from_slice(&self.alg_flags.to_le_bytes());
    dst[64..68].copy_from_slice(&key_len.to_le_bytes());
    let key_end = 68 + self.key_bytes.len();
    dst[68..key_end].copy_from_slice(self.key_bytes);
    dst[key_end..key_end + 4].copy_from_slice(&self.kek_id.to_le_bytes());
  }
}

/// Encodes chunk-level physical identity AADv2.
#[inline]
#[must_use]
pub fn chunk_aad_v2(aad: &ChunkAadV2) -> [u8; CHUNK_AAD_V2_LEN] {
  aad.encode()
}

/// Encodes envelope-level logical identity AADv2.
#[inline]
pub fn envelope_aad_v2(aad: &EnvelopeAadV2<'_>) -> Result<Vec<u8>, Error> {
  aad.encode()
}
