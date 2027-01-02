//! Single-IOPS frame read, slice validation, and zero-double-CRC decoding for `DiskObjStore`.

use std::{cell::RefCell, mem::take};

use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjResult, VolStore};
use crc32c_simd::crc32c;
use hio_exec::try_join;
use hio_fs::{IoClass, IoOpKind};
use tier_codec::LocalTierCodec;

use crate::{
  catalog::CatalogEntry,
  format::{raw_expected_stored_len, to_tier_codec},
  seg_io::{
    FRAME_HEADER_LEN, FrameSpan, read_frame_into_buf, read_vol_exact, read_vol_exact_into,
    seg_base_offset,
  },
  seg_pin::SegPinGuard,
  seg_proto::{BITROT_BLOCK_BYTES, FrameHeader},
  store::{DiskObjStore, restore_scratch},
};

pub(crate) struct ReadVolCtx<'a, V: VolStore> {
  pub(crate) vol: &'a V,
  pub(crate) seg_bytes: u64,
  pub(crate) codec: &'a RefCell<LocalTierCodec>,
}

pub(crate) async fn fetch_bitrot_crcs<V: VolStore>(
  vol: &V,
  trailer_base: u64,
  first_blk: usize,
  blk_cnt: usize,
) -> ObjResult<Vec<u8>> {
  let off = first_blk
    .checked_mul(4)
    .and_then(|delta| trailer_base.checked_add(delta as u64))
    .ok_or_else(|| ObjErr::Backend("bitrot CRC offset overflow".into()))?;
  let len = blk_cnt
    .checked_mul(4)
    .ok_or_else(|| ObjErr::Backend("bitrot CRC length overflow".into()))?;
  read_vol_exact(vol, off, len).await
}

pub(crate) fn verify_bitrot_block(block: &[u8], crc_le: &[u8]) -> ObjResult<()> {
  let expected = u32::from_le_bytes([crc_le[0], crc_le[1], crc_le[2], crc_le[3]]);
  let actual = crc32c(block);
  if actual != expected {
    return Err(ObjErr::Corrupt { expected, actual });
  }
  Ok(())
}

pub(crate) fn decode_verified_frame_with(
  codec: &mut LocalTierCodec,
  key: &ObjKey,
  entry: &CatalogEntry,
  buf: &mut Vec<u8>,
  meta: (FrameHeader, usize, usize),
  range_and_retain: (Option<(usize, usize)>, bool),
) -> ObjResult<Option<Vec<u8>>> {
  let (range, retain_scratch) = range_and_retain;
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
    if retain_scratch && (out_len <= 4096 || buf.capacity() > out_len.saturating_mul(2).max(8192)) {
      return Ok(Some(buf[copy_start..copy_end].to_vec()));
    }
    if copy_start > 0 {
      buf.copy_within(copy_start..copy_end, 0);
    }
    buf.truncate(out_len);
    return Ok(None);
  }

  let raw = codec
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

fn validate_bitrot_hdr_and_key(
  hdr_and_key: &[u8],
  key: &ObjKey,
  entry: &CatalogEntry,
) -> ObjResult<()> {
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
  Ok(())
}

async fn read_raw_bitrot_range_with<V: VolStore>(
  ctx: &ReadVolCtx<'_, V>,
  scratch: Option<&RefCell<Vec<u8>>>,
  key: &ObjKey,
  entry: &CatalogEntry,
  range: (usize, usize),
) -> ObjResult<Vec<u8>> {
  let (r_off, r_end) = range;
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
  let base = seg_base_offset(seg_id, ctx.seg_bytes)?;
  let frame_abs = base
    .checked_add(entry.offset)
    .ok_or_else(|| ObjErr::Backend("frame offset overflow".into()))?;
  let klen = usize::from(entry.key_len);
  let hdr_key_len = (FRAME_HEADER_LEN as usize)
    .checked_add(klen)
    .ok_or_else(|| ObjErr::Backend("frame header length overflow".into()))?;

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

  let data_off = payload_base
    .checked_add(blk_start as u64)
    .ok_or_else(|| ObjErr::Backend("block payload offset overflow".into()))?;
  let data_len = blk_end - blk_start;

  let mut hdr_buf = match scratch {
    Some(slot) => take(&mut *slot.borrow_mut()),
    None => Vec::new(),
  };
  // Dispatch header+key, payload block, and CRC32C trailer reads concurrently in a single RTT.
  let joined = try_join(
    read_vol_exact_into(ctx.vol, frame_abs, hdr_key_len, &mut hdr_buf),
    try_join(
      read_vol_exact(ctx.vol, data_off, data_len),
      fetch_bitrot_crcs(ctx.vol, trailer_base, first_blk, blk_cnt),
    ),
  )
  .await;
  let hdr_res = match joined {
    Ok((hdr_and_key, (blocks_buf, crc_buf))) => {
      let valid = validate_bitrot_hdr_and_key(hdr_and_key, key, entry);
      if let Some(slot) = scratch {
        restore_scratch(slot, hdr_buf);
      }
      valid?;
      Ok((blocks_buf, crc_buf))
    }
    Err(err) => {
      if let Some(slot) = scratch {
        restore_scratch(slot, hdr_buf);
      }
      Err(err)
    }
  };
  let (mut blocks_buf, crc_buf) = hdr_res?;
  let expected_crc_len = blk_cnt * 4;
  if blocks_buf.len() != data_len || crc_buf.len() != expected_crc_len {
    return Err(ObjErr::Corrupt {
      expected: data_len.saturating_add(expected_crc_len) as u32,
      actual: blocks_buf.len().saturating_add(crc_buf.len()) as u32,
    });
  }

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
  let out_len = slice_end - slice_start;
  if slice_start > 0 {
    blocks_buf.copy_within(slice_start..slice_end, 0);
  }
  blocks_buf.truncate(out_len);
  Ok(blocks_buf)
}

async fn read_entry_slice_with<V: VolStore>(
  ctx: &ReadVolCtx<'_, V>,
  scratch: Option<&RefCell<Vec<u8>>>,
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
    return read_raw_bitrot_range_with(ctx, scratch, key, entry, (r_off, r_end)).await;
  }
  let seg_id = entry.vol_id - 1;
  let span = FrameSpan {
    seg_id,
    seg_bytes: ctx.seg_bytes,
    frame_off: entry.offset,
    key_len: entry.key_len,
    stored_len: entry.stored_len,
  };
  let mut buf = match scratch {
    Some(slot) => take(&mut *slot.borrow_mut()),
    None => Vec::new(),
  };
  let read_res = read_frame_into_buf(ctx.vol, span, &mut buf).await;
  let out = match read_res {
    Ok(meta) => decode_verified_frame_with(
      &mut ctx.codec.borrow_mut(),
      key,
      entry,
      &mut buf,
      meta,
      (range, scratch.is_some()),
    ),
    Err(err) => Err(err),
  };
  match out {
    Ok(Some(owned)) => {
      if let Some(slot) = scratch {
        restore_scratch(slot, buf);
      }
      Ok(owned)
    }
    Ok(None) => Ok(buf),
    Err(err) => {
      if let Some(slot) = scratch {
        restore_scratch(slot, buf);
      }
      Err(err)
    }
  }
}

pub(crate) async fn read_entry_slice_readonly<V: VolStore>(
  ctx: &ReadVolCtx<'_, V>,
  key: &ObjKey,
  entry: &CatalogEntry,
  range: Option<(usize, usize)>,
) -> ObjResult<Vec<u8>> {
  read_entry_slice_with(ctx, None, key, entry, range).await
}

impl<V: VolStore> DiskObjStore<V> {
  fn read_ctx(&self) -> ReadVolCtx<'_, V> {
    ReadVolCtx {
      vol: &self.vol,
      seg_bytes: self.vol_meta.borrow().seg_bytes,
      codec: &self.codec,
    }
  }

  pub(crate) async fn read_entry_slice(
    &self,
    key: &ObjKey,
    entry: &CatalogEntry,
    range: Option<(usize, usize)>,
    _pin: &SegPinGuard,
  ) -> ObjResult<Vec<u8>> {
    let est_bytes = range
      .map_or(entry.stored_len as usize, |(s, e)| e.saturating_sub(s))
      .max(1);
    let _permit = self
      .io_sched
      .acquire(IoClass::LATENCY, IoOpKind::Read, est_bytes)
      .await;
    read_entry_slice_with(
      &self.read_ctx(),
      Some(&self.read_scratch),
      key,
      entry,
      range,
    )
    .await
  }
}
