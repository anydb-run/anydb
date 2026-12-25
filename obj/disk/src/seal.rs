//! Segment sealing (`xor_filter::Bf8Ref`, `ptr_mph::PtrMphRef`, `icode` slots, `SealFooter`).

use anydb_spi_obj::{ObjErr, ObjResult};
use ihash::hash64;
use ptr_mph::{PtrMph, PtrMphRef};
use xor_filter::{Bf8, Bf8Ref};
use zerocopy::little_endian::U32;

use crate::seg_proto::{SEAL_MAGIC, SEG_PROTO_VERSION, SealFooter, SealMetaExt};

/// Fixed byte length of a serialized [`SealFooter`].
pub const SEAL_FOOTER_LEN: usize = 64;
const BF8_HEADER_LEN: usize = 20;

/// Estimates worst-case sealed tail metadata bytes for `live_count` objects in a segment.
#[must_use]
pub const fn estimate_seal_reserve(live_count: usize) -> usize {
  // Footer (64) + Bf8 overhead (~2 * n + 64) + PtrMph overhead (~n + 64) + slot pairs (18 * n) + ext (64).
  256 + live_count.saturating_mul(24)
}

/// Builds `[Bf8 | PtrMph | icode slot table | SealMetaExt | SealFooter]` anchored at segment end.
///
/// Returns `(blob_bytes, start_offset_inside_segment)`.
pub fn build_seal_blob(
  seg_id: u64,
  seg_bytes: u64,
  active_off: u64,
  entries: &[(String, u64)],
  ext: &SealMetaExt,
) -> ObjResult<(Vec<u8>, u64)> {
  let (filter_bytes, mph_bytes, entries_bytes) = if entries.is_empty() {
    (Vec::new(), Vec::new(), Vec::new())
  } else {
    let key_slices: Vec<&[u8]> = entries.iter().map(|(k, _)| k.as_bytes()).collect();
    let bf = Bf8::from_keys(&key_slices)
      .map_err(|e| ObjErr::Backend(format!("bf8 build failed: {e:?}").into()))?;
    let desc = bf.desc();
    let mut f_buf = Vec::with_capacity(BF8_HEADER_LEN + bf.fingerprint_li().len());
    f_buf.extend_from_slice(&(bf.len() as u32).to_le_bytes());
    f_buf.extend_from_slice(&desc.seed.to_le_bytes());
    f_buf.extend_from_slice(&desc.seg_len.to_le_bytes());
    f_buf.extend_from_slice(&desc.seg_count_len.to_le_bytes());
    f_buf.extend_from_slice(bf.fingerprint_li());

    let mph = PtrMph::from_keys(&key_slices)
      .map_err(|e| ObjErr::Backend(format!("ptr_mph build failed: {e:?}").into()))?;
    let m_buf = mph.to_bytes();

    let mut slots: Vec<(u64, u64)> = vec![(0, 0); entries.len()];
    for (k, frame_off) in entries {
      let kb = k.as_bytes();
      let idx = mph.index_key(kb);
      if let Some(slot) = slots.get_mut(idx) {
        *slot = (hash64(kb), *frame_off);
      }
    }
    let e_buf = icode::encode(&slots);
    (f_buf, m_buf, e_buf)
  };

  let ext_bytes = ext.encode();
  let meta_len =
    filter_bytes.len() + mph_bytes.len() + entries_bytes.len() + ext_bytes.len() + SEAL_FOOTER_LEN;
  let meta_len_u64 = meta_len as u64;
  if active_off.saturating_add(meta_len_u64) > seg_bytes {
    return Err(ObjErr::Backend(
      format!(
        "segment {seg_id} seal blob ({meta_len_u64} B) overlaps live tail ({active_off}/{seg_bytes})"
      )
      .into(),
    ));
  }

  let start_off = seg_bytes - meta_len_u64;
  let filter_offset = start_off as u32;
  let mph_offset = filter_offset + filter_bytes.len() as u32;
  let entries_offset = mph_offset + mph_bytes.len() as u32;
  let ext_offset = entries_offset + entries_bytes.len() as u32;

  let mut footer = SealFooter {
    magic: SEAL_MAGIC,
    version: U32::new(SEG_PROTO_VERSION),
    seg_id: seg_id.into(),
    live_count: U32::new(entries.len() as u32),
    filter_offset: U32::new(filter_offset),
    filter_len: U32::new(filter_bytes.len() as u32),
    mph_offset: U32::new(mph_offset),
    mph_len: U32::new(mph_bytes.len() as u32),
    entries_offset: U32::new(entries_offset),
    entries_len: U32::new(entries_bytes.len() as u32),
    ext_offset: U32::new(ext_offset),
    ext_len: U32::new(ext_bytes.len() as u32),
    incompat_flags: U32::new(0),
    crc32c: U32::new(0),
  };
  let footer_bytes = footer.to_bytes_sealed();

  let mut blob = Vec::with_capacity(meta_len);
  blob.extend_from_slice(&filter_bytes);
  blob.extend_from_slice(&mph_bytes);
  blob.extend_from_slice(&entries_bytes);
  blob.extend_from_slice(&ext_bytes);
  blob.extend_from_slice(&footer_bytes);
  Ok((blob, start_off))
}

/// Queries a sealed segment's zero-copy filter (`Bf8Ref`) and O(1) MPH (`PtrMphRef`)
/// to resolve `key` -> `Some(frame_off)` or quickly reject `Ok(None)`.
pub fn query_sealed_meta(
  footer: &SealFooter,
  meta_slice: &[u8],
  base_off: u32,
  key: &[u8],
) -> ObjResult<Option<u64>> {
  if footer.live_count.get() == 0 {
    return Ok(None);
  }

  let f_rel = footer
    .filter_offset
    .get()
    .checked_sub(base_off)
    .ok_or_else(|| ObjErr::Protocol("seal filter offset before base".into()))?
    as usize;
  let f_len = footer.filter_len.get() as usize;
  let f_end = f_rel.saturating_add(f_len);
  let f_bytes = meta_slice
    .get(f_rel..f_end)
    .ok_or_else(|| ObjErr::Protocol("seal filter slice out of bounds".into()))?;
  if f_bytes.len() < BF8_HEADER_LEN {
    return Err(ObjErr::Protocol("seal bf8 header truncated".into()));
  }
  let bf_len = u32::from_le_bytes([f_bytes[0], f_bytes[1], f_bytes[2], f_bytes[3]]);
  let bf_seed = u64::from_le_bytes([
    f_bytes[4],
    f_bytes[5],
    f_bytes[6],
    f_bytes[7],
    f_bytes[8],
    f_bytes[9],
    f_bytes[10],
    f_bytes[11],
  ]);
  let seg_len = u32::from_le_bytes([f_bytes[12], f_bytes[13], f_bytes[14], f_bytes[15]]);
  let seg_count_len = u32::from_le_bytes([f_bytes[16], f_bytes[17], f_bytes[18], f_bytes[19]]);
  let bf = Bf8Ref::from_parts(
    bf_len,
    bf_seed,
    seg_len,
    seg_count_len,
    &f_bytes[BF8_HEADER_LEN..],
  )
  .map_err(|_| ObjErr::Protocol("invalid sealed bf8 filter".into()))?;

  if !bf.contains_key(key) {
    return Ok(None);
  }

  let m_rel = footer
    .mph_offset
    .get()
    .checked_sub(base_off)
    .ok_or_else(|| ObjErr::Protocol("seal mph offset before base".into()))? as usize;
  let m_end = m_rel.saturating_add(footer.mph_len.get() as usize);
  let m_bytes = meta_slice
    .get(m_rel..m_end)
    .ok_or_else(|| ObjErr::Protocol("seal mph slice out of bounds".into()))?;
  let mph = PtrMphRef::from_bytes(m_bytes)
    .map_err(|_| ObjErr::Protocol("invalid sealed ptr_mph".into()))?;

  let e_rel = footer
    .entries_offset
    .get()
    .checked_sub(base_off)
    .ok_or_else(|| ObjErr::Protocol("seal entries offset before base".into()))?
    as usize;
  let e_end = e_rel.saturating_add(footer.entries_len.get() as usize);
  let e_bytes = meta_slice
    .get(e_rel..e_end)
    .ok_or_else(|| ObjErr::Protocol("seal entries slice out of bounds".into()))?;
  let slots: Vec<(u64, u64)> =
    icode::decode(e_bytes).map_err(|_| ObjErr::Protocol("corrupt sealed slot table".into()))?;

  let slot_idx = mph.index_key(key);
  let Some(&(kh, frame_off)) = slots.get(slot_idx) else {
    return Ok(None);
  };
  if kh != hash64(key) {
    return Ok(None);
  }
  Ok(Some(frame_off))
}
