//! Segment sealing (`xor_filter::Bf8Ref`, `ptr_mph::PtrMphRef`, zero-copy `[SealSlot]`, `SealFooter`).

use core::mem::size_of;

use anydb_spi_obj::{ObjErr, ObjResult};
use crc32c_simd::crc32c;
use ihash::hash64;
use ptr_mph::{PtrMph, PtrMphRef};
use xor_filter::{Bf8, Bf8Ref};
use zerocopy::{
  FromBytes, IntoBytes,
  little_endian::{U32, U64},
};

use crate::seg_proto::{
  Bf8Header, SEAL_MAGIC, SEAL_PROTO_VERSION, SealFooter, SealMetaExt, SealSlot,
};

/// Fixed byte length of a serialized [`SealFooter`].
pub const SEAL_FOOTER_LEN: usize = 64;
const BF8_HEADER_LEN: usize = size_of::<Bf8Header>();
const SEAL_SLOT_LEN: usize = size_of::<SealSlot>();

/// Estimates worst-case sealed tail metadata bytes for `live_count` objects in a segment.
#[must_use]
pub const fn estimate_seal_reserve(live_count: usize) -> usize {
  // Footer (64) + Bf8 overhead (~2 * n + 64) + PtrMph overhead (~n + 64) + SealSlot (16 * n) + ext (64).
  256 + live_count.saturating_mul(22)
}

/// Builds `[Bf8 | PtrMph | SealSlot slice | SealMetaExt | SealFooter]` anchored at segment end.
///
/// Returns `(blob_bytes, start_offset_inside_segment)`.
pub fn build_seal_blob(
  seg_id: u64,
  seg_bytes: u64,
  active_off: u64,
  entries: &[(String, u64)],
  ext: &SealMetaExt,
) -> ObjResult<(Vec<u8>, u64)> {
  let ext_bytes = ext.encode();
  let (bf, mph, mph_bytes, filter_len, mph_len, entries_len) = if entries.is_empty() {
    (None, None, Vec::new(), 0_usize, 0_usize, 0_usize)
  } else {
    let key_slices: Vec<&[u8]> = entries.iter().map(|(k, _)| k.as_bytes()).collect();
    let bf = Bf8::from_keys(&key_slices)
      .map_err(|e| ObjErr::Backend(format!("bf8 build failed: {e:?}").into()))?;
    let mph = PtrMph::from_keys(&key_slices)
      .map_err(|e| ObjErr::Backend(format!("ptr_mph build failed: {e:?}").into()))?;
    let filter_len = BF8_HEADER_LEN + bf.fingerprint_li().len();
    let m_buf = mph.to_bytes();
    let mph_len = m_buf.len();
    let entries_len = entries
      .len()
      .checked_mul(SEAL_SLOT_LEN)
      .ok_or_else(|| ObjErr::Backend("seal slot table length overflow".into()))?;
    (Some(bf), Some(mph), m_buf, filter_len, mph_len, entries_len)
  };

  let meta_body_len = filter_len + mph_len + entries_len + ext_bytes.len();
  let meta_len = meta_body_len + SEAL_FOOTER_LEN;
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
  let mut blob = Vec::with_capacity(meta_len);
  if let (Some(bf), Some(mph)) = (bf, mph) {
    let desc = bf.desc();
    let hdr = Bf8Header {
      len: U32::new(bf.len() as u32),
      seed: U64::new(desc.seed),
      seg_len: U32::new(desc.seg_len),
      seg_count_len: U32::new(desc.seg_count_len),
    };
    blob.extend_from_slice(hdr.as_bytes());
    blob.extend_from_slice(bf.fingerprint_li());
    blob.extend_from_slice(&mph_bytes);

    let slots_start = blob.len();
    blob.resize(slots_start + entries_len, 0);
    for (k, frame_off) in entries {
      let kb = k.as_bytes();
      let idx = mph.index_key(kb);
      let off = slots_start + idx * SEAL_SLOT_LEN;
      if let Some(dst) = blob.get_mut(off..off + SEAL_SLOT_LEN) {
        let slot = SealSlot {
          key_hash: U64::new(hash64(kb)),
          frame_off: U64::new(*frame_off),
        };
        dst.copy_from_slice(slot.as_bytes());
      }
    }
  }
  blob.extend_from_slice(&ext_bytes);

  let meta_crc32c = crc32c(&blob[..meta_body_len]);
  let mut footer = SealFooter {
    magic: SEAL_MAGIC,
    version: U32::new(SEAL_PROTO_VERSION),
    incompat_flags: U32::new(0),
    seg_id: U64::new(seg_id),
    meta_start: U64::new(start_off),
    live_count: U32::new(entries.len() as u32),
    filter_len: U32::new(filter_len as u32),
    mph_len: U32::new(mph_len as u32),
    entries_len: U32::new(entries_len as u32),
    ext_len: U32::new(ext_bytes.len() as u32),
    meta_crc32c: U32::new(meta_crc32c),
    reserved: U32::new(0),
    crc32c: U32::new(0),
  };
  let footer_bytes = footer.to_bytes_sealed();
  blob.extend_from_slice(&footer_bytes);
  Ok((blob, start_off))
}

/// Queries a sealed segment's zero-copy filter (`Bf8Ref`), O(1) MPH (`PtrMphRef`), and
/// zero-copy `[SealSlot]` table without heap allocation after verifying `meta_crc32c`.
pub fn query_sealed_meta(
  footer: &SealFooter,
  meta_slice: &[u8],
  key: &[u8],
) -> ObjResult<Option<u64>> {
  let want_meta_crc = footer.meta_crc32c.get();
  let got_meta_crc = crc32c(meta_slice);
  if got_meta_crc != want_meta_crc {
    return Err(ObjErr::Corrupt {
      expected: want_meta_crc,
      actual: got_meta_crc,
    });
  }

  let live_count = footer.live_count.get() as usize;
  if live_count == 0 {
    return Ok(None);
  }

  let f_len = footer.filter_len.get() as usize;
  let m_len = footer.mph_len.get() as usize;
  let e_len = footer.entries_len.get() as usize;
  let x_len = footer.ext_len.get() as usize;
  let total_expected = f_len
    .checked_add(m_len)
    .and_then(|v| v.checked_add(e_len))
    .and_then(|v| v.checked_add(x_len))
    .ok_or(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: 0,
    })?;
  if meta_slice.len() != total_expected {
    return Err(ObjErr::Corrupt {
      expected: total_expected.min(u32::MAX as usize) as u32,
      actual: meta_slice.len().min(u32::MAX as usize) as u32,
    });
  }

  let expected_e_len = live_count
    .checked_mul(SEAL_SLOT_LEN)
    .ok_or(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: 0,
    })?;
  if e_len != expected_e_len {
    return Err(ObjErr::Corrupt {
      expected: expected_e_len.min(u32::MAX as usize) as u32,
      actual: e_len.min(u32::MAX as usize) as u32,
    });
  }

  let f_bytes = &meta_slice[..f_len];
  if f_bytes.len() < BF8_HEADER_LEN {
    return Err(ObjErr::Corrupt {
      expected: BF8_HEADER_LEN as u32,
      actual: f_bytes.len() as u32,
    });
  }
  let bf_hdr =
    Bf8Header::ref_from_bytes(&f_bytes[..BF8_HEADER_LEN]).map_err(|_| ObjErr::Corrupt {
      expected: BF8_HEADER_LEN as u32,
      actual: 0,
    })?;
  let bf = Bf8Ref::from_parts(
    bf_hdr.len.get(),
    bf_hdr.seed.get(),
    bf_hdr.seg_len.get(),
    bf_hdr.seg_count_len.get(),
    &f_bytes[BF8_HEADER_LEN..],
  )
  .map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })?;

  if !bf.contains_key(key) {
    return Ok(None);
  }

  let m_bytes = &meta_slice[f_len..f_len + m_len];
  let mph = PtrMphRef::from_bytes(m_bytes).map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })?;

  let e_bytes = &meta_slice[f_len + m_len..f_len + m_len + e_len];
  let slots = <[SealSlot]>::ref_from_bytes(e_bytes).map_err(|_| ObjErr::Corrupt {
    expected: e_len as u32,
    actual: 0,
  })?;

  let slot_idx = mph.index_key(key);
  let Some(slot) = slots.get(slot_idx) else {
    return Ok(None);
  };
  if slot.key_hash.get() != hash64(key) {
    return Ok(None);
  }
  Ok(Some(slot.frame_off.get()))
}
