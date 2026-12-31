//! Segment sealing (`SealMetaExt` + fixed 64-byte `SealFooter`).

use anydb_spi_obj::{ObjErr, ObjResult};
use crc32c_simd::crc32c;
use zerocopy::little_endian::{U32, U64};

use crate::seg_proto::{SEAL_MAGIC, SEAL_PROTO_VERSION, SealFooter, SealMetaExt};

/// Fixed byte length of a serialized [`SealFooter`].
pub const SEAL_FOOTER_LEN: usize = 64;
/// Reserved tail metadata bytes for a sealed segment (`SealFooter` + bounded `SealMetaExt`).
pub const SEAL_RESERVE_BYTES: usize = 128;

/// Parameters describing a sealed segment footer and optional metadata extension.
#[derive(Debug, Clone, Copy)]
pub struct SealParams<'a> {
  /// Identifier of the sealed segment.
  pub seg_id: u64,
  /// Generation of the sealed segment.
  pub seg_gen: u64,
  /// Uniform segment byte capacity.
  pub seg_bytes: u64,
  /// Segment-relative committed end offset of object frames at seal time.
  pub committed_end: u64,
  /// Number of live objects in this segment at seal time.
  pub live_count: u32,
  /// Optional `icode` metadata extension.
  pub ext: &'a SealMetaExt,
}

/// Builds `[SealMetaExt | SealFooter]` anchored at segment end.
///
/// Returns `(blob_bytes, start_offset_inside_segment)`.
pub fn build_seal_blob(params: SealParams<'_>) -> ObjResult<(Vec<u8>, u64)> {
  let ext_bytes = params.ext.encode();
  let meta_body_len = ext_bytes.len();
  let meta_len = meta_body_len + SEAL_FOOTER_LEN;
  let meta_len_u64 = meta_len as u64;
  if params.committed_end.saturating_add(meta_len_u64) > params.seg_bytes {
    return Err(ObjErr::Backend(
      format!(
        "segment {} seal blob ({meta_len_u64} B) overlaps live tail ({}/{})",
        params.seg_id, params.committed_end, params.seg_bytes
      )
      .into(),
    ));
  }

  let start_off = params.seg_bytes - meta_len_u64;
  let mut blob = Vec::with_capacity(meta_len);
  blob.extend_from_slice(&ext_bytes);

  let meta_crc32c = crc32c(&blob[..meta_body_len]);
  let mut footer = SealFooter {
    magic: SEAL_MAGIC,
    version: U32::new(SEAL_PROTO_VERSION),
    incompat_flags: U32::new(0),
    seg_id: U64::new(params.seg_id),
    seg_gen: U64::new(params.seg_gen),
    meta_start: U64::new(start_off),
    committed_end: U64::new(params.committed_end),
    live_count: U32::new(params.live_count),
    ext_len: U32::new(ext_bytes.len() as u32),
    meta_crc32c: U32::new(meta_crc32c),
    crc32c: U32::new(0),
  };
  let footer_bytes = footer.to_bytes_sealed();
  blob.extend_from_slice(&footer_bytes);
  Ok((blob, start_off))
}
