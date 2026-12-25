//! Region file open, v2 aligned-batch recovery scan, and fixed/aligned positional I/O helpers.

use std::{
  path::{Path, PathBuf},
  ptr::{copy_nonoverlapping, write_bytes},
  rc::Rc,
};

use hio_buf::{AlignedBuf, Slice};
use hio_fs::{File, FixedBuf, FixedBufPool, OpenOpt, sync_dir};
use hio_trait::{ErrorKind, FsExtDriver, IoBufMut, SetLen};

use super::{
  DiskCacheErr, DiskCacheResult, RecoverMode,
  index::{CacheState, KeyHash, Slot},
  map_io, round_up,
};
use crate::format::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, EntryVerify, decode_batch_hdr, decode_entry_hdr,
  decode_region_sector, encode_region_sector, seal_batch, validate_batch_tail, verify_batch_crc,
  verify_entry_frame, verify_tombstone_frame,
};

#[inline]
pub(super) fn region_path(root: &Path, id: usize) -> PathBuf {
  root.join(format!("region_{id:04}.acache"))
}

pub(super) async fn open_region_file<D: FsExtDriver>(
  driver: &Rc<D>,
  path: &Path,
  init_new: bool,
  direct: bool,
) -> DiskCacheResult<File<D>> {
  let mut opt = OpenOpt::new(Rc::clone(driver)).read(true).write(true);
  if init_new {
    opt = opt.create(true).truncate(true);
  }
  let opt = if direct {
    opt.direct(true).no_cache(true)
  } else {
    opt.no_cache(true)
  };
  opt.open(path).await.map_err(map_io)
}

pub(super) struct InitRegionReq<'a> {
  pub(super) root: &'a Path,
  pub(super) region_id: u32,
  pub(super) epoch: u64,
  pub(super) region_byte: u64,
  pub(super) direct: bool,
  pub(super) align: usize,
}

pub(super) async fn init_region<D: FsExtDriver>(
  driver: &Rc<D>,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<File<D>> {
  let path = region_path(req.root, req.region_id as usize);
  let file = open_region_file(driver, &path, true, req.direct).await?;
  let mut aligned = AlignedBuf::with_zeroed(req.align);
  encode_region_sector(
    req.region_id,
    req.align as u32,
    req.epoch,
    req.region_byte,
    aligned.as_mut_slice(),
  );
  let view = Slice::new(aligned, 0, req.align).map_err(|_| DiskCacheErr::InvalidCfg)?;
  let (res, _) = file.write_all_at(view, 0).await;
  res.map_err(map_io)?;
  file.sync_data().await.map_err(map_io)?;
  sync_dir(&**driver, req.root).await.map_err(map_io)?;
  Ok(file)
}

pub(super) struct OpenEpochReq<'a> {
  pub(super) path: &'a Path,
  pub(super) region_id: u32,
  pub(super) align: usize,
  pub(super) region_byte: u64,
  pub(super) direct: bool,
  pub(super) mode: RecoverMode,
}

pub(super) async fn open_and_read_epoch<D: FsExtDriver>(
  driver: &Rc<D>,
  req: OpenEpochReq<'_>,
) -> DiskCacheResult<(u64, Option<Rc<File<D>>>)> {
  let file = match open_region_file(driver, req.path, false, req.direct).await {
    Ok(file) => file,
    Err(DiskCacheErr::Io(err)) if err.kind() == ErrorKind::NotFound => {
      return Ok((0, None));
    }
    Err(err) => return Err(err),
  };
  let abuf = AlignedBuf::with_zeroed(req.align);
  let view = Slice::new_mut(abuf, 0, req.align).map_err(|_| DiskCacheErr::InvalidCfg)?;
  let (read_res, back) = file.read_exact_at(view, 0).await;
  if read_res.is_err() {
    if let Err(close_err) = file.close().await
      && req.mode == RecoverMode::Strict
    {
      return Err(map_io(close_err));
    }
    if req.mode == RecoverMode::Strict {
      return Err(DiskCacheErr::Corrupt);
    }
    return Ok((0, None));
  }
  let sector = back.into_inner();
  let Some(hdr) = decode_region_sector(
    sector.as_slice(),
    req.region_id,
    req.align as u32,
    req.region_byte,
  ) else {
    if let Err(close_err) = file.close().await
      && req.mode == RecoverMode::Strict
    {
      return Err(map_io(close_err));
    }
    if req.mode == RecoverMode::Strict {
      return Err(DiskCacheErr::Corrupt);
    }
    return Ok((0, None));
  };
  Ok((hdr.epoch, Some(Rc::new(file))))
}

pub(super) enum PreparedWrite<D: FsExtDriver> {
  Fixed(Slice<FixedBuf<D>>),
  Aligned(Slice<AlignedBuf>),
}

pub(super) struct PreparedBatch<D: FsExtDriver> {
  pub(super) write: PreparedWrite<D>,
  pub(super) batch_crc: u32,
  pub(super) used_fixed: bool,
}

pub(super) struct BatchWriteReq {
  pub(super) region_id: u32,
  pub(super) epoch: u64,
  pub(super) prev_batch_crc: u32,
  pub(super) entry_cnt: u32,
  pub(super) write_len: usize,
}

pub(super) fn prepare_batch_write_buf<D: FsExtDriver>(
  pool: Option<&FixedBufPool<D>>,
  stage_buf: &[u8],
  req: BatchWriteReq,
) -> DiskCacheResult<PreparedBatch<D>> {
  let payload_len = stage_buf
    .len()
    .checked_sub(BATCH_HDR_LEN)
    .ok_or(DiskCacheErr::Corrupt)?;
  let sealed_len = stage_buf.len() + BATCH_TAIL_LEN;
  if let Some(pool) = pool
    && req.write_len <= pool.block_size()
    && let Some(mut fbuf) = pool.try_acquire()
  {
    fbuf.clear();
    // SAFETY: `req.write_len <= pool.block_size()` matches fixed buffer capacity.
    unsafe {
      let dst = IoBufMut::as_uninit(&mut fbuf);
      let ptr = dst.as_mut_ptr().cast::<u8>();
      copy_nonoverlapping(stage_buf.as_ptr(), ptr, stage_buf.len());
      write_bytes(ptr.add(stage_buf.len()), 0, req.write_len - stage_buf.len());
      SetLen::set_len(&mut fbuf, req.write_len);
    }
    let batch_crc = seal_batch(
      &mut fbuf.as_mut_slice()[..sealed_len],
      req.region_id,
      req.epoch,
      req.prev_batch_crc,
      req.entry_cnt,
      payload_len as u32,
    );
    if let Ok(view) = Slice::new(fbuf, 0, req.write_len) {
      return Ok(PreparedBatch {
        write: PreparedWrite::Fixed(view),
        batch_crc,
        used_fixed: true,
      });
    }
  }
  let mut abuf = AlignedBuf::with_zeroed(req.write_len);
  abuf.as_mut_slice()[..stage_buf.len()].copy_from_slice(stage_buf);
  let batch_crc = seal_batch(
    &mut abuf.as_mut_slice()[..sealed_len],
    req.region_id,
    req.epoch,
    req.prev_batch_crc,
    req.entry_cnt,
    payload_len as u32,
  );
  let view = Slice::new(abuf, 0, req.write_len).map_err(|_| DiskCacheErr::EntryTooLarge)?;
  Ok(PreparedBatch {
    write: PreparedWrite::Aligned(view),
    batch_crc,
    used_fixed: false,
  })
}

pub(super) async fn submit_prepared_write<D: FsExtDriver>(
  file: &File<D>,
  off: u64,
  prepared: PreparedWrite<D>,
) -> DiskCacheResult<()> {
  let res = match prepared {
    PreparedWrite::Fixed(view) => file.write_all_at(view, off).await.0,
    PreparedWrite::Aligned(view) => file.write_all_at(view, off).await.0,
  };
  res.map_err(map_io)
}

#[derive(Clone, Copy)]
pub(super) struct ReadVerifyReq {
  pub(super) read_off: u64,
  pub(super) read_len: usize,
  pub(super) delta: usize,
  pub(super) frame_len: usize,
  pub(super) region_id: u32,
  pub(super) epoch: u64,
  pub(super) align: usize,
}

pub(super) enum ReadOutcome {
  Hit(Rc<[u8]>),
  KeyMismatch,
  Corrupt,
  IoErr,
}

fn verify_read_slice(slice: &[u8], req: ReadVerifyReq, expected_key: &[u8]) -> ReadOutcome {
  let Some(frame) = slice.get(req.delta..req.delta + req.frame_len) else {
    return ReadOutcome::Corrupt;
  };
  match verify_entry_frame(frame, req.region_id, req.epoch, expected_key) {
    EntryVerify::Hit(val) => ReadOutcome::Hit(Rc::<[u8]>::from(val)),
    EntryVerify::KeyMismatch => ReadOutcome::KeyMismatch,
    EntryVerify::Corrupt => ReadOutcome::Corrupt,
  }
}

pub(super) async fn read_and_verify_rc<D: FsExtDriver>(
  file: &File<D>,
  pool: Option<&FixedBufPool<D>>,
  req: ReadVerifyReq,
  expected_key: &[u8],
) -> (ReadOutcome, bool) {
  if let Some(pool) = pool
    && req.read_len <= pool.block_size()
    && let Some(fbuf) = pool.try_acquire()
    && let Ok(view) = Slice::new_mut(fbuf, 0, req.read_len)
  {
    let (res, back) = file.read_exact_at(view, req.read_off).await;
    if res.is_err() {
      return (ReadOutcome::IoErr, true);
    }
    let fbuf = back.into_inner();
    return (verify_read_slice(fbuf.as_slice(), req, expected_key), true);
  }
  let alloc_len = round_up(req.read_len.max(1), req.align);
  let abuf = AlignedBuf::with_zeroed(alloc_len);
  let Ok(view) = Slice::new_mut(abuf, 0, req.read_len) else {
    return (ReadOutcome::IoErr, false);
  };
  let (res, back) = file.read_exact_at(view, req.read_off).await;
  if res.is_err() {
    return (ReadOutcome::IoErr, false);
  }
  let abuf = back.into_inner();
  (verify_read_slice(abuf.as_slice(), req, expected_key), false)
}

#[derive(Clone, Copy)]
pub(super) struct ScanCtx {
  pub(super) region_id: u32,
  pub(super) epoch: u64,
  pub(super) region_byte: u64,
  pub(super) window_byte: usize,
  pub(super) mode: RecoverMode,
  pub(super) align: usize,
}

pub(super) struct ScanOut {
  pub(super) end_off: u64,
  pub(super) last_batch_crc: u32,
  pub(super) peak_bytes: usize,
}

async fn read_exact_aligned<D: FsExtDriver>(
  file: &File<D>,
  buf: AlignedBuf,
  off: u64,
  len: usize,
  align: usize,
) -> Option<AlignedBuf> {
  if len == 0 || !off.is_multiple_of(align as u64) || !len.is_multiple_of(align) {
    return None;
  }
  let view = Slice::new_mut(buf, 0, len).ok()?;
  let (res, back) = file.read_exact_at(view, off).await;
  let inner = back.into_inner();
  res.ok()?;
  Some(inner)
}

async fn verify_trailing_zeroes<D: FsExtDriver>(
  file: &File<D>,
  mut win_buf: AlignedBuf,
  mut off: u64,
  aligned_max: u64,
  win: usize,
  align: usize,
) -> bool {
  if !off.is_multiple_of(align as u64) || !aligned_max.is_multiple_of(align as u64) {
    return false;
  }
  while off < aligned_max {
    let want = ((aligned_max - off) as usize).min(win);
    let Some(next_buf) = read_exact_aligned(file, win_buf, off, want, align).await else {
      return false;
    };
    win_buf = next_buf;
    if !win_buf.as_slice()[..want].iter().all(|&b| b == 0) {
      return false;
    }
    off = off.saturating_add(want as u64);
  }
  true
}

async fn truncate_torn_tail<D: FsExtDriver>(
  file: &File<D>,
  off: u64,
  last_batch_crc: u32,
  peak_bytes: usize,
  mode: RecoverMode,
) -> DiskCacheResult<ScanOut> {
  if mode == RecoverMode::Strict {
    return Err(DiskCacheErr::Corrupt);
  }
  file.set_len(off).await.map_err(map_io)?;
  file.sync_data().await.map_err(map_io)?;
  Ok(ScanOut {
    end_off: off,
    last_batch_crc,
    peak_bytes,
  })
}

fn index_batch_entries<D: FsExtDriver>(
  payload: &[u8],
  batch_off: u64,
  entry_cnt: u32,
  ctx: ScanCtx,
  state: &mut CacheState<D>,
) -> bool {
  let mut cursor = 0_usize;
  let mut parsed = 0_u32;
  while cursor < payload.len() {
    let Some(ehdr) = decode_entry_hdr(&payload[cursor..]) else {
      return false;
    };
    if ehdr.region_id != ctx.region_id || ehdr.epoch != ctx.epoch {
      return false;
    }
    let Some(flen) = ehdr.frame_len() else {
      return false;
    };
    let Some(end) = cursor.checked_add(flen) else {
      return false;
    };
    let Some(frame) = payload.get(cursor..end) else {
      return false;
    };
    if ehdr.is_tombstone() {
      let Some(key) = verify_tombstone_frame(frame, ctx.region_id, ctx.epoch) else {
        return false;
      };
      let _ = state.remove_live(KeyHash::from_bytes(key));
    } else {
      let k_end = ENTRY_HDR_LEN + ehdr.key_len as usize;
      let key = &frame[ENTRY_HDR_LEN..k_end];
      if !matches!(
        verify_entry_frame(frame, ctx.region_id, ctx.epoch, key),
        EntryVerify::Hit(_)
      ) {
        return false;
      }
      let Some(slot_off) = u32::try_from(batch_off + (BATCH_HDR_LEN + cursor) as u64).ok() else {
        return false;
      };
      let Some(new_slot) = Slot::new(slot_off, flen, ctx.region_id, ctx.epoch) else {
        return false;
      };
      state.insert_slot(KeyHash::from_bytes(key), new_slot);
    }
    cursor = end;
    parsed = parsed.saturating_add(1);
  }
  parsed == entry_cnt
}

pub(super) async fn scan_region_into_index<D: FsExtDriver>(
  file: &File<D>,
  ctx: ScanCtx,
  state: &mut CacheState<D>,
) -> DiskCacheResult<ScanOut> {
  let stat = file.stat().await.map_err(map_io)?;
  let max_off = stat.size.min(ctx.region_byte);
  let align_u64 = ctx.align as u64;
  let start_off = align_u64;
  if max_off < start_off {
    if ctx.mode == RecoverMode::Strict {
      return Err(DiskCacheErr::Corrupt);
    }
    return Ok(ScanOut {
      end_off: start_off,
      last_batch_crc: 0,
      peak_bytes: 0,
    });
  }

  let aligned_max = max_off - (max_off % align_u64);
  let has_unaligned_tail = max_off > aligned_max;
  let win = round_up(ctx.window_byte.max(ctx.align), ctx.align);
  let mut win_buf = AlignedBuf::with_zeroed(win);
  let mut peak_bytes = win;
  let mut off = start_off;
  let mut prev_batch_crc = 0_u32;

  while off < aligned_max {
    let avail = ((aligned_max - off) as usize).min(win);
    let Some(next_buf) = read_exact_aligned(file, win_buf, off, avail, ctx.align).await else {
      return Err(DiskCacheErr::Corrupt);
    };
    win_buf = next_buf;

    if win_buf.as_slice()[..BATCH_HDR_LEN].iter().all(|&b| b == 0) {
      if !win_buf.as_slice()[BATCH_HDR_LEN..avail]
        .iter()
        .all(|&b| b == 0)
      {
        return Err(DiskCacheErr::Corrupt);
      }
      let next_off = off.saturating_add(avail as u64);
      if next_off < aligned_max
        && !verify_trailing_zeroes(file, win_buf, next_off, aligned_max, win, ctx.align).await
      {
        return Err(DiskCacheErr::Corrupt);
      }
      if has_unaligned_tail {
        return truncate_torn_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode).await;
      }
      return Ok(ScanOut {
        end_off: off,
        last_batch_crc: prev_batch_crc,
        peak_bytes,
      });
    }

    let Some(hdr) = decode_batch_hdr(&win_buf.as_slice()[..BATCH_HDR_LEN]) else {
      if off + align_u64 >= aligned_max {
        return truncate_torn_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode).await;
      }
      return Err(DiskCacheErr::Corrupt);
    };
    if hdr.region_id != ctx.region_id
      || hdr.epoch != ctx.epoch
      || hdr.prev_batch_crc != prev_batch_crc
    {
      return Err(DiskCacheErr::Corrupt);
    }

    let plen = hdr.payload_len as usize;
    let Some(raw_total) = BATCH_HDR_LEN
      .checked_add(plen)
      .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
    else {
      return Err(DiskCacheErr::Corrupt);
    };
    let aligned_len = round_up(raw_total, ctx.align);
    if off.saturating_add(aligned_len as u64) > aligned_max {
      return truncate_torn_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode).await;
    }

    let extra_buf = if aligned_len <= avail {
      None
    } else {
      peak_bytes = peak_bytes.max(win + aligned_len);
      let b = AlignedBuf::with_zeroed(aligned_len);
      let Some(filled) = read_exact_aligned(file, b, off, aligned_len, ctx.align).await else {
        return Err(DiskCacheErr::Corrupt);
      };
      Some(filled)
    };
    let batch = match &extra_buf {
      Some(b) => &b.as_slice()[..aligned_len],
      None => &win_buf.as_slice()[..aligned_len],
    };

    let tail_slice = &batch[BATCH_HDR_LEN + plen..BATCH_HDR_LEN + plen + BATCH_TAIL_LEN];
    if tail_slice.iter().all(|&b| b == 0) {
      return truncate_torn_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode).await;
    }
    if !validate_batch_tail(tail_slice, &hdr)
      || !verify_batch_crc(batch, &hdr)
      || !batch[BATCH_HDR_LEN + plen + BATCH_TAIL_LEN..]
        .iter()
        .all(|&b| b == 0)
    {
      return Err(DiskCacheErr::Corrupt);
    }

    let payload = &batch[BATCH_HDR_LEN..BATCH_HDR_LEN + plen];
    if !index_batch_entries(payload, off, hdr.entry_cnt, ctx, state) {
      return Err(DiskCacheErr::Corrupt);
    }

    off = off.saturating_add(aligned_len as u64);
    prev_batch_crc = hdr.batch_crc;
  }

  if has_unaligned_tail {
    return truncate_torn_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode).await;
  }

  Ok(ScanOut {
    end_off: off,
    last_batch_crc: prev_batch_crc,
    peak_bytes,
  })
}
