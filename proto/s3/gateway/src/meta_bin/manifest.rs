//! Ordered logical part manifest types for zero-copy `CompleteMultipartUpload` (`GV6_45`).

use icode::{Decode, Encode};

use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  meta_bin::ScopedBlobCoord,
};

/// Immutable part entry referenced by a logical [`PartManifest`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct ManifestPartEntry {
  /// 1-based multipart part number.
  pub part_number: u32,
  /// Plaintext logical byte offset inside the assembled object.
  pub plain_off: u64,
  /// Plaintext byte length contributed by this part.
  pub plain_len: u64,
  /// Stored byte length (`plain_len` for plaintext, sealed `CHKAEAD1` len for SSE).
  pub stored_len: u64,
  /// Stored payload CRC32C checksum.
  pub crc32c: u32,
  /// Out-of-line `ObjStore` coordinate (`None` when inlined in `inline_data`).
  pub blob_coord: Option<ScopedBlobCoord>,
  /// Inline part bytes for trailing/small parts (`<= INLINE_MAX_BYTE`).
  pub inline_data: Vec<u8>,
}

/// Ordered logical part manifest enabling zero-copy `CompleteMultipartUpload` (`GV6_45`).
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct PartManifest {
  /// Originating multipart upload identifier (bound into `sse_part_aad` for SSE parts).
  pub upload_id: u64,
  /// Ordered contiguous part spans sorted by `part_number` and `plain_off`.
  pub parts: Vec<ManifestPartEntry>,
}

impl PartManifest {
  /// Validates placement, contiguity, part bounds, and total byte length of a manifest object.
  pub(crate) fn validate(
    &self,
    placement_is_strip: bool,
    total_size: u64,
    has_blob_ref: bool,
    has_blob_coord: bool,
  ) -> S3Result<()> {
    if !placement_is_strip || has_blob_ref || has_blob_coord || self.parts.is_empty() {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "invalid PartManifest placement or empty manifest",
      ));
    }
    let mut expected_off = 0_u64;
    let mut prev_part = 0_u32;
    for entry in &self.parts {
      if entry.part_number == 0 || entry.part_number <= prev_part || entry.plain_off != expected_off
      {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "non-contiguous or out-of-order PartManifest entry",
        ));
      }
      prev_part = entry.part_number;
      let valid_payload = match entry.blob_coord {
        Some(_) => entry.inline_data.is_empty(),
        None => entry.inline_data.len() as u64 == entry.stored_len,
      };
      if !valid_payload {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "corrupt PartManifest entry payload locator",
        ));
      }
      expected_off = expected_off
        .checked_add(entry.plain_len)
        .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "PartManifest size overflow"))?;
    }
    if expected_off != total_size {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "PartManifest length mismatch against ObjectCurrentRecord",
      ));
    }
    Ok(())
  }
}
