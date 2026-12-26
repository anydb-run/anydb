//! Single-IOPS frame read, slice validation, and zero-double-CRC decoding for `DiskObjStore`.

use std::mem::take;

use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjResult, VolStore};
use crc32c_simd::crc32c;

use crate::{
  catalog::CatalogEntry,
  format::{raw_expected_stored_len, to_tier_codec},
  seg_io::{FRAME_HEADER_LEN, FrameSpan, read_frame_into_buf, read_vol_exact, seg_base_offset},
  seg_proto::{BITROT_BLOCK_BYTES, FrameHeader},
  store::{DiskObjStore, restore_scratch},
};

pub(crate) async fn fetch_bitrot_crcs<V: VolStore>(
  vol: &V,
  trailer_base: u64,
  first_blk: usize,
  blk_cnt: usize,
) -> ObjResult<Vec<u8>> {
  read_vol_exact(vol, trailer_base + (first_blk * 4) as u64, blk_cnt * 4).await
}

pub(crate) fn verify_bitrot_block(block: &[u8], crc_le: &[u8]) -> ObjResult<()> {
  let expected = u32::from_le_bytes([crc_le[0], crc_le[1], crc_le[2], crc_le[3]]);
  let actual = crc32c(block);
  if actual != expected {
    return Err(ObjErr::Corrupt { expected, actual });
  }
  Ok(())
}

impl<V: VolStore> DiskObjStore<V> {
  pub(crate) fn decode_verified_frame(
    &self,
    key: &ObjKey,
    entry: &CatalogEntry,
    buf: &mut Vec<u8>,
    meta: (FrameHeader, usize, usize),
    range: Option<(usize, usize)>,
  ) -> ObjResult<Option<Vec<u8>>> {
    let (hdr, key_start, payload_start) = meta;
    let key_slice = &buf[key_start..payload_start];
    if key_slice != key.as_str().as_bytes() {
      return Err(ObjErr::Corrupt {
        expected: crc32c(key.as_str().as_bytes()),
        actual: crc32c(key_slice),
      });
    }
    let hdr_codec = hdr.codec_kind().map_err(|_| ObjErr::Corrupt {
      expected: u32::from(entry.codec.tag()),
      actual: u32::from(hdr.codec),
    })?;
    if hdr_codec != entry.codec || u64::from(hdr.raw_len.get()) != entry.size_byte {
      return Err(ObjErr::Corrupt {
        expected: entry.size_byte as u32,
        actual: hdr.raw_len.get(),
      });
    }
    let slen = entry.stored_len as usize;
    let payload_end = payload_start + slen;
    if hdr_codec == CodecKind::Raw {
      let want_stored = raw_expected_stored_len(entry.size_byte, hdr.has_block_crc32c());
      if u64::from(entry.stored_len) != want_stored {
        return Err(ObjErr::Corrupt {
          expected: want_stored as u32,
          actual: entry.stored_len,
        });
      }
      let raw_len = entry.size_byte as usize;
      entry
        .checksum
        .verify(&buf[payload_start..payload_start + raw_len])?;
      let (copy_start, copy_end, out_len) = match range {
        Some((r_off, r_end)) => (payload_start + r_off, payload_start + r_end, r_end - r_off),
        None => (payload_start, payload_start + raw_len, raw_len),
      };
      if range.is_some() && out_len <= 4096 {
        return Ok(Some(buf[copy_start..copy_end].to_vec()));
      }
      buf.copy_within(copy_start..copy_end, 0);
      buf.truncate(out_len);
      return Ok(None);
    }

    let mut codec_ref = self.codec.borrow_mut();
    let raw = codec_ref
      .decode_ref(
        to_tier_codec(hdr_codec),
        &buf[payload_start..payload_end],
        entry.size_byte as usize,
        None,
      )
      .map_err(|_| ObjErr::Corrupt {
        expected: entry.checksum.value,
        actual: 0,
      })?;
    entry.checksum.verify(raw)?;
    Ok(Some(match range {
      Some((r_off, r_end)) => raw[r_off..r_end].to_vec(),
      None => raw.to_vec(),
    }))
  }

  async fn read_raw_bitrot_range(
    &self,
    key: &ObjKey,
    entry: &CatalogEntry,
    r_off: usize,
    r_end: usize,
  ) -> ObjResult<Vec<u8>> {
    if r_off == r_end {
      return Ok(Vec::new());
    }
    let raw_len = usize::try_from(entry.size_byte).map_err(|_| ObjErr::InvalidRange)?;
    if r_end > raw_len || r_off > r_end {
      return Err(ObjErr::InvalidRange);
    }
    if u64::from(entry.stored_len) != raw_expected_stored_len(entry.size_byte, true) {
      return Err(ObjErr::Corrupt {
        expected: raw_expected_stored_len(entry.size_byte, true) as u32,
        actual: entry.stored_len,
      });
    }

    let seg_id = entry.vol_id - 1;
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let base = seg_base_offset(seg_id, seg_bytes)?;
    let frame_abs = base
      .checked_add(entry.offset)
      .ok_or_else(|| ObjErr::Backend("frame offset overflow".into()))?;
    let klen = usize::from(entry.key_len);
    let hdr_key_len = (FRAME_HEADER_LEN as usize)
      .checked_add(klen)
      .ok_or_else(|| ObjErr::Backend("frame header length overflow".into()))?;

    let hdr_and_key = read_vol_exact(&self.vol, frame_abs, hdr_key_len).await?;
    let hdr = FrameHeader::decode(&hdr_and_key[..FRAME_HEADER_LEN as usize]).map_err(|_| {
      ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      }
    })?;
    let hdr_codec = hdr.codec_kind().map_err(|_| ObjErr::Corrupt {
      expected: u32::from(CodecKind::Raw.tag()),
      actual: u32::from(hdr.codec),
    })?;
    if !hdr.has_block_crc32c()
      || hdr_codec != CodecKind::Raw
      || hdr.key_len.get() != entry.key_len
      || hdr.stored_len.get() != entry.stored_len
      || u64::from(hdr.raw_len.get()) != entry.size_byte
    {
      return Err(ObjErr::Corrupt {
        expected: entry.stored_len,
        actual: hdr.stored_len.get(),
      });
    }
    let key_slice = &hdr_and_key[FRAME_HEADER_LEN as usize..];
    if key_slice != key.as_str().as_bytes() {
      return Err(ObjErr::Corrupt {
        expected: crc32c(key.as_str().as_bytes()),
        actual: crc32c(key_slice),
      });
    }

    let first_blk = r_off / BITROT_BLOCK_BYTES;
    let last_blk = (r_end - 1) / BITROT_BLOCK_BYTES;
    let blk_start = first_blk * BITROT_BLOCK_BYTES;
    let blk_end = ((last_blk + 1) * BITROT_BLOCK_BYTES).min(raw_len);
    let blk_cnt = last_blk - first_blk + 1;

    let payload_base = frame_abs
      .checked_add(hdr_key_len as u64)
      .ok_or_else(|| ObjErr::Backend("payload offset overflow".into()))?;
    let trailer_base = payload_base
      .checked_add(raw_len as u64)
      .ok_or_else(|| ObjErr::Backend("trailer offset overflow".into()))?;

    let blocks_buf = read_vol_exact(
      &self.vol,
      payload_base + blk_start as u64,
      blk_end - blk_start,
    )
    .await?;
    let crc_buf = fetch_bitrot_crcs(&self.vol, trailer_base, first_blk, blk_cnt).await?;

    for b_idx in 0..blk_cnt {
      let local_off = b_idx * BITROT_BLOCK_BYTES;
      let local_end = (local_off + BITROT_BLOCK_BYTES).min(blocks_buf.len());
      let crc_off = b_idx * 4;
      verify_bitrot_block(
        &blocks_buf[local_off..local_end],
        &crc_buf[crc_off..crc_off + 4],
      )?;
    }

    let slice_start = r_off - blk_start;
    let slice_end = r_end - blk_start;
    Ok(blocks_buf[slice_start..slice_end].to_vec())
  }

  pub(crate) async fn read_entry_slice(
    &self,
    key: &ObjKey,
    entry: &CatalogEntry,
    range: Option<(usize, usize)>,
  ) -> ObjResult<Vec<u8>> {
    if entry.vol_id == 0 {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    if let Some((r_off, r_end)) = range
      && entry.codec == CodecKind::Raw
      && u64::from(entry.stored_len) > entry.size_byte
    {
      return self.read_raw_bitrot_range(key, entry, r_off, r_end).await;
    }
    let seg_id = entry.vol_id - 1;
    let seg_bytes = self.vol_meta.borrow().seg_bytes;
    let span = FrameSpan {
      seg_id,
      seg_bytes,
      frame_off: entry.offset,
      key_len: entry.key_len,
      stored_len: entry.stored_len,
    };
    let mut buf = take(&mut *self.read_scratch.borrow_mut());
    let read_res = read_frame_into_buf(&self.vol, span, &mut buf).await;
    let out = match read_res {
      Ok(meta) => self.decode_verified_frame(key, entry, &mut buf, meta, range),
      Err(err) => Err(err),
    };
    match out {
      Ok(Some(owned)) => {
        restore_scratch(&self.read_scratch, buf);
        Ok(owned)
      }
      Ok(None) => Ok(buf),
      Err(err) => {
        restore_scratch(&self.read_scratch, buf);
        Err(err)
      }
    }
  }
}
