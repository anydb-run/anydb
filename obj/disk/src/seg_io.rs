//! Aligned volume I/O helpers for superblocks, segments, frames, and seal footers.

use anydb_spi_obj::{ObjErr, ObjResult, StreamClass, VolErr, VolStore};
use zerocopy::IntoBytes;

use crate::{
  seal::{SEAL_FOOTER_LEN, build_seal_blob, query_sealed_meta},
  seg_proto::{
    FrameHeader, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET,
    SealFooter, SealMetaExt, SegmentHeader, Superblock, select_newest_superblock,
    verify_raw_volume_safe_to_format,
  },
};

pub(crate) const SEGMENT_HEADER_LEN: u64 = 64;
pub(crate) const FRAME_HEADER_LEN: u64 = 48;
pub(crate) const DEFAULT_SEG_BYTES: u64 = 16 * 1024 * 1024;
pub(crate) const DEFAULT_BLOCK_ALIGN: u32 = 4096;

#[derive(Default)]
pub(crate) struct TailPageBuf {
  pub(crate) seg_id: u64,
  pub(crate) page_off: u64,
  pub(crate) valid_end: u64,
  pub(crate) buf: Vec<u8>,
}

impl TailPageBuf {
  #[inline]
  pub(crate) fn invalidate(&mut self) {
    self.seg_id = u64::MAX;
    self.valid_end = 0;
  }
}

pub(crate) fn map_vol_err(err: VolErr) -> ObjErr {
  match err {
    VolErr::Io(io) => ObjErr::Io(io),
    other => ObjErr::Backend(Box::from(other.to_string())),
  }
}

#[inline]
pub(crate) fn seg_base_offset(seg_id: u64, seg_bytes: u64) -> ObjResult<u64> {
  seg_id
    .checked_mul(seg_bytes)
    .and_then(|off| off.checked_add(SUPERBLOCK_GUARD_SIZE as u64))
    .ok_or_else(|| ObjErr::Backend("segment offset overflow".into()))
}

#[inline]
pub(crate) fn usable_seg_count(vol_bytes: u64, seg_bytes: u64) -> u64 {
  vol_bytes
    .saturating_sub(SUPERBLOCK_GUARD_SIZE as u64)
    .checked_div(seg_bytes)
    .unwrap_or(0)
}

pub(crate) async fn read_vol_exact<V: VolStore>(
  vol: &V,
  offset: u64,
  len: usize,
) -> ObjResult<Vec<u8>> {
  if len == 0 {
    return Ok(Vec::new());
  }
  let align = u64::from(vol.align_byte().max(1));
  let aligned_start = (offset / align) * align;
  let end = offset
    .checked_add(len as u64)
    .ok_or_else(|| ObjErr::Backend("read range overflow".into()))?;
  let aligned_end = end.div_ceil(align) * align;
  let read_len = usize::try_from(aligned_end - aligned_start)
    .map_err(|_| ObjErr::Backend("aligned read length overflow".into()))?;
  let mut buf = vec![0u8; read_len];
  let got = vol
    .read_at(aligned_start, &mut buf)
    .await
    .map_err(map_vol_err)?;
  if got < read_len {
    return Err(ObjErr::Corrupt {
      expected: read_len as u32,
      actual: got as u32,
    });
  }
  let head = (offset - aligned_start) as usize;
  Ok(buf[head..head + len].to_vec())
}

pub(crate) async fn write_vol_unaligned<V: VolStore>(
  vol: &V,
  offset: u64,
  data: &[u8],
) -> ObjResult<()> {
  if data.is_empty() {
    return Ok(());
  }
  let align = u64::from(vol.align_byte().max(1));
  let aligned_start = (offset / align) * align;
  let end = offset
    .checked_add(data.len() as u64)
    .ok_or_else(|| ObjErr::Backend("write range overflow".into()))?;
  let aligned_end = end.div_ceil(align) * align;
  let total_len = usize::try_from(aligned_end - aligned_start)
    .map_err(|_| ObjErr::Backend("aligned write length overflow".into()))?;
  let align_usize = align as usize;

  let mut blk = vec![0u8; total_len];
  if offset > aligned_start {
    let mut head_blk = vec![0u8; align_usize];
    vol
      .read_at(aligned_start, &mut head_blk)
      .await
      .map_err(map_vol_err)?;
    blk[..align_usize].copy_from_slice(&head_blk);
  }
  if end < aligned_end {
    let tail_off = aligned_end - align;
    if tail_off != aligned_start || offset == aligned_start {
      let mut tail_blk = vec![0u8; align_usize];
      vol
        .read_at(tail_off, &mut tail_blk)
        .await
        .map_err(map_vol_err)?;
      let tail_idx = total_len - align_usize;
      blk[tail_idx..].copy_from_slice(&tail_blk);
    }
  }

  let start_in_blk = (offset - aligned_start) as usize;
  blk[start_in_blk..start_in_blk + data.len()].copy_from_slice(data);
  vol
    .write_at(aligned_start, &blk)
    .await
    .map_err(map_vol_err)?;
  Ok(())
}

pub(crate) async fn read_superblocks<V: VolStore>(vol: &V) -> ObjResult<Option<(Superblock, u64)>> {
  if vol.capacity_byte() < SUPERBLOCK_GUARD_SIZE as u64 {
    return Err(ObjErr::Backend(
      format!(
        "volume capacity {} smaller than 256 KiB header window",
        vol.capacity_byte()
      )
      .into(),
    ));
  }
  let slot_a = read_vol_exact(vol, SUPERBLOCK_SLOT_A_OFFSET, 128).await?;
  let slot_b = read_vol_exact(vol, SUPERBLOCK_SLOT_B_OFFSET, 128).await?;
  Ok(select_newest_superblock(&slot_a, &slot_b))
}

pub(crate) async fn write_superblock_slot<V: VolStore>(
  vol: &V,
  sb: &mut Superblock,
  slot_offset: u64,
) -> ObjResult<()> {
  let bytes = sb.to_bytes_sealed();
  write_vol_unaligned(vol, slot_offset, &bytes).await?;
  vol.flush().await.map_err(map_vol_err)?;
  Ok(())
}

pub(crate) async fn guard_and_format_superblock<V: VolStore>(
  vol: &V,
  vol_uuid: [u8; 16],
  seg_bytes: u64,
) -> ObjResult<(Superblock, u64)> {
  let head = read_vol_exact(vol, 0, SUPERBLOCK_GUARD_SIZE).await?;
  verify_raw_volume_safe_to_format(&head).map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?;
  let mut sb = Superblock::new(
    vol_uuid,
    vol.capacity_byte(),
    seg_bytes,
    vol.align_byte().max(DEFAULT_BLOCK_ALIGN),
  );
  write_superblock_slot(vol, &mut sb, SUPERBLOCK_SLOT_A_OFFSET).await?;
  Ok((sb, SUPERBLOCK_SLOT_B_OFFSET))
}

pub(crate) async fn open_fresh_segment<V: VolStore>(
  vol: &V,
  seg_id: u64,
  seg_bytes: u64,
  epoch: u64,
  tail: &mut Option<TailPageBuf>,
) -> ObjResult<()> {
  let base = seg_base_offset(seg_id, seg_bytes)?;
  let end = base
    .checked_add(seg_bytes)
    .ok_or_else(|| ObjErr::Backend("segment end overflow".into()))?;
  if end > vol.capacity_byte() {
    return Err(ObjErr::Backend(
      format!(
        "volume full: segment {seg_id} end {end} exceeds capacity {}",
        vol.capacity_byte()
      )
      .into(),
    ));
  }
  let align_usize = usize::try_from(vol.align_byte().max(1))
    .map_err(|_| ObjErr::Backend("segment align overflow".into()))?;
  let mut page = match tail.take() {
    Some(mut tp) => {
      tp.buf.clear();
      tp.buf.resize(align_usize, 0);
      tp.buf
    }
    None => vec![0_u8; align_usize],
  };
  let mut hdr = SegmentHeader::new(seg_id, seg_bytes, epoch, 0, StreamClass::Fresh, 0);
  page[..SEGMENT_HEADER_LEN as usize].copy_from_slice(&hdr.to_bytes_sealed());
  vol.write_at(base, &page).await.map_err(map_vol_err)?;
  *tail = Some(TailPageBuf {
    seg_id,
    page_off: 0,
    valid_end: SEGMENT_HEADER_LEN,
    buf: page,
  });
  Ok(())
}

pub(crate) async fn read_and_verify_segment_header<V: VolStore>(
  vol: &V,
  seg_id: u64,
  seg_bytes: u64,
) -> ObjResult<SegmentHeader> {
  let base = seg_base_offset(seg_id, seg_bytes)?;
  let bytes = read_vol_exact(vol, base, SEGMENT_HEADER_LEN as usize).await?;
  SegmentHeader::decode(&bytes).map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })
}

#[derive(Clone, Copy)]
pub(crate) struct FrameSpan {
  pub(crate) seg_id: u64,
  pub(crate) seg_bytes: u64,
  pub(crate) frame_off: u64,
  pub(crate) key_len: u16,
  pub(crate) stored_len: u32,
}

pub(crate) async fn read_frame_into_buf<V: VolStore>(
  vol: &V,
  span: FrameSpan,
  buf: &mut Vec<u8>,
) -> ObjResult<(FrameHeader, usize, usize)> {
  let base = seg_base_offset(span.seg_id, span.seg_bytes)?;
  let abs_off = base
    .checked_add(span.frame_off)
    .ok_or_else(|| ObjErr::Backend("frame offset overflow".into()))?;
  let klen = usize::from(span.key_len);
  let slen = span.stored_len as usize;
  let total_len = (FRAME_HEADER_LEN as usize)
    .checked_add(klen)
    .and_then(|v| v.checked_add(slen))
    .ok_or_else(|| ObjErr::Backend("frame length overflow".into()))?;

  let align = u64::from(vol.align_byte().max(1));
  let aligned_start = (abs_off / align) * align;
  let end = abs_off
    .checked_add(total_len as u64)
    .ok_or_else(|| ObjErr::Backend("read range overflow".into()))?;
  let aligned_end = end.div_ceil(align) * align;
  let read_len = usize::try_from(aligned_end - aligned_start)
    .map_err(|_| ObjErr::Backend("aligned read length overflow".into()))?;

  buf.resize(read_len, 0);
  let got = vol
    .read_at(aligned_start, &mut buf[..read_len])
    .await
    .map_err(map_vol_err)?;
  if got < read_len {
    return Err(ObjErr::Corrupt {
      expected: read_len as u32,
      actual: got as u32,
    });
  }

  let head = (abs_off - aligned_start) as usize;
  let hdr_end = head + FRAME_HEADER_LEN as usize;
  let hdr = FrameHeader::decode(&buf[head..hdr_end]).map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })?;
  if hdr.key_len.get() != span.key_len || hdr.stored_len.get() != span.stored_len {
    return Err(ObjErr::Corrupt {
      expected: span.stored_len,
      actual: hdr.stored_len.get(),
    });
  }
  let key_start = hdr_end;
  let payload_start = key_start + klen;
  let payload_end = payload_start + slen;
  let payload_slice = &buf[payload_start..payload_end];
  hdr
    .verify_payload(payload_slice)
    .map_err(|_| ObjErr::Corrupt {
      expected: hdr.payload_crc32c.get(),
      actual: crc32c_simd::crc32c(payload_slice),
    })?;
  Ok((hdr, key_start, payload_start))
}

pub(crate) async fn read_frame_header_at<V: VolStore>(
  vol: &V,
  seg_id: u64,
  seg_bytes: u64,
  frame_off: u64,
) -> ObjResult<FrameHeader> {
  let base = seg_base_offset(seg_id, seg_bytes)?;
  let abs_off = base
    .checked_add(frame_off)
    .ok_or_else(|| ObjErr::Backend("frame offset overflow".into()))?;
  let hdr_bytes = read_vol_exact(vol, abs_off, FRAME_HEADER_LEN as usize).await?;
  FrameHeader::decode(&hdr_bytes).map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })
}

pub(crate) struct FrameWriteLoc {
  pub(crate) seg_id: u64,
  pub(crate) seg_bytes: u64,
  pub(crate) frame_off: u64,
}

pub(crate) struct AppendTailCtx<'a> {
  pub(crate) tail: &'a mut Option<TailPageBuf>,
  pub(crate) write_scratch: &'a mut Vec<u8>,
}

pub(crate) async fn append_frame_at<V: VolStore>(
  vol: &V,
  loc: FrameWriteLoc,
  hdr: &FrameHeader,
  key_bytes: &[u8],
  stored_payload: &[u8],
  ctx: AppendTailCtx<'_>,
) -> ObjResult<u64> {
  let AppendTailCtx {
    tail,
    write_scratch,
  } = ctx;
  let base = seg_base_offset(loc.seg_id, loc.seg_bytes)?;
  let total_len = FRAME_HEADER_LEN as usize + key_bytes.len() + stored_payload.len();
  let end_off = loc
    .frame_off
    .checked_add(total_len as u64)
    .ok_or_else(|| ObjErr::Backend("frame write offset overflow".into()))?;
  let abs_off = base
    .checked_add(loc.frame_off)
    .ok_or_else(|| ObjErr::Backend("frame write offset overflow".into()))?;
  let abs_end = base
    .checked_add(end_off)
    .ok_or_else(|| ObjErr::Backend("frame write end overflow".into()))?;

  let align = u64::from(vol.align_byte().max(1));
  let align_usize = align as usize;
  let abs_aligned_start = (abs_off / align) * align;
  let abs_aligned_end = abs_end.div_ceil(align) * align;
  let aligned_total = usize::try_from(abs_aligned_end - abs_aligned_start)
    .map_err(|_| ObjErr::Backend("aligned write length overflow".into()))?;
  let head_in_blk = (abs_off - abs_aligned_start) as usize;
  let page_off = abs_aligned_start.saturating_sub(base);

  write_scratch.resize(aligned_total, 0);
  if head_in_blk > 0 {
    let hit = tail.as_ref().filter(|tp| {
      tp.seg_id == loc.seg_id
        && tp.page_off == page_off
        && tp.valid_end >= loc.frame_off
        && tp.buf.len() >= head_in_blk
    });
    if let Some(tp) = hit {
      write_scratch[..head_in_blk].copy_from_slice(&tp.buf[..head_in_blk]);
    } else {
      vol
        .read_at(abs_aligned_start, &mut write_scratch[..align_usize])
        .await
        .map_err(map_vol_err)?;
    }
  }

  let hdr_end = head_in_blk + FRAME_HEADER_LEN as usize;
  let key_end = hdr_end + key_bytes.len();
  let payload_end = key_end + stored_payload.len();
  write_scratch[head_in_blk..hdr_end].copy_from_slice(hdr.as_bytes());
  write_scratch[hdr_end..key_end].copy_from_slice(key_bytes);
  write_scratch[key_end..payload_end].copy_from_slice(stored_payload);
  write_scratch[payload_end..aligned_total].fill(0);

  vol
    .write_at(abs_aligned_start, &write_scratch[..aligned_total])
    .await
    .map_err(map_vol_err)?;

  if abs_end == abs_aligned_end {
    if let Some(tp) = tail.as_mut() {
      tp.invalidate();
    }
  } else {
    let last_page_off = abs_aligned_end - align - base;
    let last_slice = &write_scratch[aligned_total - align_usize..aligned_total];
    match tail.as_mut() {
      Some(tp) => {
        tp.seg_id = loc.seg_id;
        tp.page_off = last_page_off;
        tp.valid_end = end_off;
        tp.buf.resize(align_usize, 0);
        tp.buf.copy_from_slice(last_slice);
      }
      None => {
        *tail = Some(TailPageBuf {
          seg_id: loc.seg_id,
          page_off: last_page_off,
          valid_end: end_off,
          buf: last_slice.to_vec(),
        });
      }
    }
  }

  Ok(end_off)
}

pub(crate) async fn write_seal_to_segment<V: VolStore>(
  vol: &V,
  seg_id: u64,
  seg_bytes: u64,
  active_off: u64,
  entries: &[(String, u64)],
  ext: &SealMetaExt,
) -> ObjResult<SealFooter> {
  let (blob, start_off) = build_seal_blob(seg_id, seg_bytes, active_off, entries, ext)?;
  let base = seg_base_offset(seg_id, seg_bytes)?;
  write_vol_unaligned(vol, base + start_off, &blob).await?;
  vol.flush().await.map_err(map_vol_err)?;
  let footer_slice = &blob[blob.len() - SEAL_FOOTER_LEN..];
  SealFooter::decode(footer_slice).map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })
}

pub(crate) async fn lookup_segment_seal<V: VolStore>(
  vol: &V,
  seg_id: u64,
  seg_bytes: u64,
  key: &[u8],
) -> ObjResult<Option<u64>> {
  let base = seg_base_offset(seg_id, seg_bytes)?;
  let footer_off = base + seg_bytes - SEAL_FOOTER_LEN as u64;
  let f_bytes = read_vol_exact(vol, footer_off, SEAL_FOOTER_LEN).await?;
  let footer = SealFooter::decode(&f_bytes).map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })?;
  if footer.live_count.get() == 0 {
    return Ok(None);
  }
  let meta_base = footer.filter_offset.get();
  let meta_len = (seg_bytes as usize) - SEAL_FOOTER_LEN - (meta_base as usize);
  let meta_slice = read_vol_exact(vol, base + u64::from(meta_base), meta_len).await?;
  query_sealed_meta(&footer, &meta_slice, meta_base, key)
}
