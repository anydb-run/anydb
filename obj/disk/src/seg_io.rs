//! Aligned volume I/O helpers for superblocks, segments, frames, and seal footers.

use anydb_spi_obj::{ObjErr, ObjResult, StreamClass, VolErr, VolResult, VolStore};
use zerocopy::IntoBytes;

use crate::{
  seal::{SEAL_FOOTER_LEN, build_seal_blob, query_sealed_meta},
  seg_proto::{
    FrameHeader, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_MAGIC, SUPERBLOCK_SLOT_COUNT,
    SUPERBLOCK_SLOT_OFFSETS, SealFooter, SealMetaExt, SegmentHeader, Superblock,
    select_superblock_quorum, verify_raw_volume_safe_to_format,
  },
};

pub(crate) const SEGMENT_HEADER_LEN: u64 = 64;
pub(crate) const FRAME_HEADER_LEN: u64 = 32;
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

async fn read_vol_exact_aligned<V: VolStore>(
  vol: &V,
  offset: u64,
  len: usize,
  scratch: &mut Vec<u8>,
) -> ObjResult<usize> {
  let align = u64::from(vol.align_byte().max(1));
  let aligned_start = (offset / align) * align;
  let end = offset
    .checked_add(len as u64)
    .ok_or_else(|| ObjErr::Backend("read range overflow".into()))?;
  let aligned_end = end.div_ceil(align) * align;
  let read_len = usize::try_from(aligned_end - aligned_start)
    .map_err(|_| ObjErr::Backend("aligned read length overflow".into()))?;
  scratch.resize(read_len, 0);
  let got = vol
    .read_at(aligned_start, &mut scratch[..read_len])
    .await
    .map_err(map_vol_err)?;
  if got < read_len {
    return Err(ObjErr::Corrupt {
      expected: read_len as u32,
      actual: got as u32,
    });
  }
  Ok((offset - aligned_start) as usize)
}

pub(crate) async fn read_vol_exact_into<'a, V: VolStore>(
  vol: &V,
  offset: u64,
  len: usize,
  scratch: &'a mut Vec<u8>,
) -> ObjResult<&'a [u8]> {
  if len == 0 {
    scratch.clear();
    return Ok(&scratch[..0]);
  }
  let head = read_vol_exact_aligned(vol, offset, len, scratch).await?;
  Ok(&scratch[head..head + len])
}

pub(crate) async fn read_vol_exact<V: VolStore>(
  vol: &V,
  offset: u64,
  len: usize,
) -> ObjResult<Vec<u8>> {
  if len == 0 {
    return Ok(Vec::new());
  }
  let mut buf = Vec::new();
  let head = read_vol_exact_aligned(vol, offset, len, &mut buf).await?;
  if head > 0 {
    buf.copy_within(head..head + len, 0);
  }
  buf.truncate(len);
  Ok(buf)
}

async fn write_superblock_copy<V: VolStore>(
  vol: &V,
  sb: &mut Superblock,
  slot_idx: usize,
  slot_buf: &mut [u8],
) -> VolResult<()> {
  let bytes = sb.to_bytes_for_copy(slot_idx as u16);
  slot_buf[..256].copy_from_slice(&bytes);
  vol
    .write_at(SUPERBLOCK_SLOT_OFFSETS[slot_idx], slot_buf)
    .await?;
  Ok(())
}

pub(crate) async fn read_superblocks<V: VolStore>(vol: &V) -> ObjResult<Option<Superblock>> {
  if vol.capacity_byte() < SUPERBLOCK_GUARD_SIZE as u64 {
    return Err(ObjErr::Backend(
      format!(
        "volume capacity {} smaller than 512 KiB header window",
        vol.capacity_byte()
      )
      .into(),
    ));
  }
  let read_len = (vol.align_byte() as usize).max(4096);
  let mut bufs = [
    vec![0_u8; read_len],
    vec![0_u8; read_len],
    vec![0_u8; read_len],
    vec![0_u8; read_len],
  ];
  let mut any_io_ok = false;
  let mut any_magic = false;
  let mut last_err: Option<VolErr> = None;

  for (idx, &slot_off) in SUPERBLOCK_SLOT_OFFSETS.iter().enumerate() {
    match vol.read_at(slot_off, &mut bufs[idx]).await {
      Ok(got) if got >= 256 => {
        any_io_ok = true;
        if bufs[idx][..8] == SUPERBLOCK_MAGIC {
          any_magic = true;
        }
      }
      Ok(_) => {}
      Err(err) => {
        last_err = Some(err);
      }
    }
  }

  if !any_io_ok {
    return Err(match last_err {
      Some(err) => map_vol_err(err),
      None => ObjErr::Corrupt {
        expected: 256,
        actual: 0,
      },
    });
  }
  if !any_magic && bufs.iter().all(|b| b.iter().all(|&byte| byte == 0)) {
    return Ok(None);
  }

  let slices: [&[u8]; SUPERBLOCK_SLOT_COUNT] = [&bufs[0], &bufs[1], &bufs[2], &bufs[3]];
  let quorum = select_superblock_quorum(slices).map_err(|_| ObjErr::Corrupt {
    expected: 2,
    actual: 0,
  })?;

  if quorum.needs_repair.iter().any(|&dirty| dirty) {
    let mut repaired_sb = quorum.sb;
    let mut slot_buf = vec![0_u8; read_len];
    let mut repaired_any = false;
    for (idx, &dirty) in quorum.needs_repair.iter().enumerate() {
      if dirty
        && write_superblock_copy(vol, &mut repaired_sb, idx, &mut slot_buf)
          .await
          .is_ok()
      {
        repaired_any = true;
      }
    }
    if repaired_any {
      vol.flush().await.map_err(map_vol_err)?;
    }
  }

  Ok(Some(quorum.sb))
}

pub(crate) async fn write_superblock_quorum<V: VolStore>(
  vol: &V,
  sb: &mut Superblock,
) -> ObjResult<()> {
  let slot_write_len = (vol.align_byte() as usize).max(DEFAULT_BLOCK_ALIGN as usize);
  let mut slot_buf = vec![0_u8; slot_write_len];
  let mut ok_cnt = 0_usize;
  let mut last_err: Option<VolErr> = None;

  for idx in 0..SUPERBLOCK_SLOT_COUNT {
    match write_superblock_copy(vol, sb, idx, &mut slot_buf).await {
      Ok(()) => ok_cnt += 1,
      Err(err) => last_err = Some(err),
    }
  }

  if ok_cnt < 3 {
    return Err(match last_err {
      Some(err) => map_vol_err(err),
      None => ObjErr::Backend("superblock 3/4 write quorum failed".into()),
    });
  }
  vol.flush().await.map_err(map_vol_err)?;
  Ok(())
}

pub(crate) async fn guard_and_format_superblock<V: VolStore>(
  vol: &V,
  cluster_uuid: [u8; 16],
  vol_uuid: [u8; 16],
  seg_bytes: u64,
) -> ObjResult<Superblock> {
  let head = read_vol_exact(vol, 0, SUPERBLOCK_GUARD_SIZE).await?;
  verify_raw_volume_safe_to_format(&head).map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?;
  let mut sb = Superblock::new(
    cluster_uuid,
    vol_uuid,
    vol.capacity_byte(),
    seg_bytes,
    vol.align_byte().max(DEFAULT_BLOCK_ALIGN),
  );
  write_superblock_quorum(vol, &mut sb).await?;
  Ok(sb)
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
  let key_slice = &buf[key_start..payload_start];
  let payload_slice = &buf[payload_start..payload_end];
  hdr
    .verify_record(key_slice, payload_slice)
    .map_err(|_| ObjErr::Corrupt {
      expected: hdr.record_crc32c.get(),
      actual: 0,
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

pub(crate) async fn advance_active_seg_tail<V: VolStore>(
  vol: &V,
  seg_id: u64,
  seg_bytes: u64,
  mut off: u64,
) -> u64 {
  off = off.max(SEGMENT_HEADER_LEN);
  while off.saturating_add(FRAME_HEADER_LEN) <= seg_bytes {
    let Ok(hdr) = read_frame_header_at(vol, seg_id, seg_bytes, off).await else {
      break;
    };
    let next_off = off
      .saturating_add(FRAME_HEADER_LEN)
      .saturating_add(u64::from(hdr.key_len.get()))
      .saturating_add(u64::from(hdr.stored_len.get()));
    if next_off <= off || next_off > seg_bytes {
      break;
    }
    off = next_off;
  }
  off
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

pub(crate) struct FrameWriteParts<'a> {
  pub(crate) hdr: &'a FrameHeader,
  pub(crate) key_bytes: &'a [u8],
  pub(crate) stored_payload: &'a [u8],
  pub(crate) trailer: &'a [u8],
}

pub(crate) async fn append_frame_at<V: VolStore>(
  vol: &V,
  loc: FrameWriteLoc,
  parts: FrameWriteParts<'_>,
  ctx: AppendTailCtx<'_>,
) -> ObjResult<u64> {
  let FrameWriteParts {
    hdr,
    key_bytes,
    stored_payload,
    trailer,
  } = parts;
  let AppendTailCtx {
    tail,
    write_scratch,
  } = ctx;
  let base = seg_base_offset(loc.seg_id, loc.seg_bytes)?;
  let total_len =
    FRAME_HEADER_LEN as usize + key_bytes.len() + stored_payload.len() + trailer.len();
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
  let trailer_end = payload_end + trailer.len();
  write_scratch[head_in_blk..hdr_end].copy_from_slice(hdr.as_bytes());
  write_scratch[hdr_end..key_end].copy_from_slice(key_bytes);
  write_scratch[key_end..payload_end].copy_from_slice(stored_payload);
  if !trailer.is_empty() {
    write_scratch[payload_end..trailer_end].copy_from_slice(trailer);
  }
  write_scratch[trailer_end..aligned_total].fill(0);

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
  let abs_start = base
    .checked_add(start_off)
    .ok_or_else(|| ObjErr::Backend("seal offset overflow".into()))?;
  let align = u64::from(vol.align_byte().max(1));
  let align_usize = align as usize;
  let aligned_start = (abs_start / align) * align;
  let abs_end = abs_start
    .checked_add(blob.len() as u64)
    .ok_or_else(|| ObjErr::Backend("seal end overflow".into()))?;
  let aligned_end = abs_end.div_ceil(align) * align;
  let total_len = usize::try_from(aligned_end - aligned_start)
    .map_err(|_| ObjErr::Backend("seal aligned length overflow".into()))?;

  let mut blk = vec![0_u8; total_len];
  if abs_start > aligned_start {
    vol
      .read_at(aligned_start, &mut blk[..align_usize])
      .await
      .map_err(map_vol_err)?;
  }
  let head = (abs_start - aligned_start) as usize;
  blk[head..head + blob.len()].copy_from_slice(&blob);
  vol
    .write_at(aligned_start, &blk)
    .await
    .map_err(map_vol_err)?;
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
  let footer_rel = seg_bytes
    .checked_sub(SEAL_FOOTER_LEN as u64)
    .ok_or(ObjErr::Corrupt {
      expected: SEAL_FOOTER_LEN as u32,
      actual: seg_bytes.min(u32::MAX as u64) as u32,
    })?;
  let mut scratch = Vec::new();
  let f_bytes = read_vol_exact_into(vol, base + footer_rel, SEAL_FOOTER_LEN, &mut scratch).await?;
  let footer = SealFooter::decode(f_bytes).map_err(|_| ObjErr::Corrupt {
    expected: 1,
    actual: 0,
  })?;
  let (meta_start, meta_len) = footer
    .validate_bounds(seg_bytes)
    .map_err(|_| ObjErr::Corrupt {
      expected: seg_bytes.min(u32::MAX as u64) as u32,
      actual: 0,
    })?;
  if footer.live_count.get() == 0 {
    return Ok(None);
  }
  let meta_slice = read_vol_exact_into(vol, base + meta_start, meta_len, &mut scratch).await?;
  query_sealed_meta(&footer, meta_slice, key)
}
