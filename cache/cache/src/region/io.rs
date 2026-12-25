//! Region file open, v2 aligned-batch recovery scan, and fixed/aligned positional I/O helpers.

use std::{
  collections::VecDeque,
  io::Error as StdIoError,
  path::{Path, PathBuf},
  ptr::{copy_nonoverlapping, write_bytes},
  rc::Rc,
};

use hio_buf::{AlignedBuf, Slice};
use hio_fs::{File, FixedBuf, FixedBufPool, OpenOpt, sync_dir};
use hio_trait::{ErrorKind, FsExtDriver, IoBufMut, IoError as HioIoError, PathView, SetLen};
use ihash::{HashMap, HashMapExt};

use super::{
  DiskCacheErr, DiskCacheResult, RecoverMode, RegionCfg,
  index::{CacheState, KeyHash, RegionMeta, Slot},
  map_io, round_up,
};
use crate::format::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, EntryVerify, decode_batch_hdr, decode_entry_hdr,
  decode_region_sector, encode_entry_to_slice, encode_region_sector, seal_batch,
  validate_batch_tail, verify_batch_crc, verify_entry_frame,
};

#[inline]
pub(super) fn region_path(root: &Path, id: usize) -> PathBuf {
  root.join(format!("region_{id:04}.acache"))
}

#[inline]
pub(super) fn region_tmp_path(root: &Path, id: usize) -> PathBuf {
  root.join(format!("region_{id:04}.acache.tmp"))
}

async fn unlink_if_exists<D: FsExtDriver>(driver: &Rc<D>, path: &Path) -> DiskCacheResult<()> {
  if let Err(err) = driver
    .fs_unlink(PathView::new(path.as_os_str().as_encoded_bytes()))
    .await
    && err.kind() != ErrorKind::NotFound
  {
    return Err(map_io(err));
  }
  Ok(())
}

pub(super) async fn unlink_stale_regions<D: FsExtDriver>(
  driver: &Rc<D>,
  root: &Path,
  region_cnt: usize,
) -> DiskCacheResult<()> {
  for id in 0..region_cnt {
    unlink_if_exists(driver, &region_path(root, id)).await?;
    unlink_if_exists(driver, &region_tmp_path(root, id)).await?;
  }
  Ok(())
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
  let tmp_path = region_tmp_path(req.root, req.region_id as usize);
  match init_region_via_tmp(driver, &tmp_path, &path, req).await {
    Ok(file) => Ok(file),
    Err(err) => {
      let _ = unlink_if_exists(driver, &tmp_path).await;
      Err(err)
    }
  }
}

async fn init_region_via_tmp<D: FsExtDriver>(
  driver: &Rc<D>,
  tmp_path: &Path,
  path: &Path,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<File<D>> {
  let file = open_region_file(driver, tmp_path, true, req.direct).await?;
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
  driver
    .fs_rename(
      PathView::new(tmp_path.as_os_str().as_encoded_bytes()),
      PathView::new(path.as_os_str().as_encoded_bytes()),
    )
    .await
    .map_err(map_io)?;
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
    let view = Slice::new(fbuf, 0, req.write_len).map_err(|_| DiskCacheErr::EntryTooLarge)?;
    return Ok(PreparedBatch {
      write: PreparedWrite::Fixed(view),
      batch_crc,
      used_fixed: true,
    });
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

pub(super) fn prepare_single_entry_write_buf<D: FsExtDriver>(
  pool: Option<&FixedBufPool<D>>,
  key: &[u8],
  val: &[u8],
  frame_len: usize,
  req: BatchWriteReq,
) -> DiskCacheResult<PreparedBatch<D>> {
  let sealed_len = BATCH_HDR_LEN + frame_len + BATCH_TAIL_LEN;
  if let Some(pool) = pool
    && req.write_len <= pool.block_size()
    && let Some(mut fbuf) = pool.try_acquire()
  {
    fbuf.clear();
    // SAFETY: `req.write_len <= pool.block_size()` matches fixed buffer capacity, and
    // header + entry frame + trailing padding fully initialize `0..req.write_len`.
    unsafe {
      let dst = IoBufMut::as_uninit(&mut fbuf);
      let ptr = dst.as_mut_ptr().cast::<u8>();
      write_bytes(ptr, 0, BATCH_HDR_LEN);
      write_bytes(ptr.add(sealed_len), 0, req.write_len - sealed_len);
      SetLen::set_len(&mut fbuf, req.write_len);
    }
    let slice = fbuf.as_mut_slice();
    let actual = encode_entry_to_slice(
      req.region_id,
      req.epoch,
      key,
      val,
      &mut slice[BATCH_HDR_LEN..BATCH_HDR_LEN + frame_len],
    )
    .ok_or(DiskCacheErr::EntryTooLarge)?;
    if actual != frame_len {
      return Err(DiskCacheErr::EntryTooLarge);
    }
    let batch_crc = seal_batch(
      &mut slice[..sealed_len],
      req.region_id,
      req.epoch,
      req.prev_batch_crc,
      1,
      frame_len as u32,
    );
    let view = Slice::new(fbuf, 0, req.write_len).map_err(|_| DiskCacheErr::EntryTooLarge)?;
    return Ok(PreparedBatch {
      write: PreparedWrite::Fixed(view),
      batch_crc,
      used_fixed: true,
    });
  }
  let mut abuf = AlignedBuf::with_zeroed(req.write_len);
  let slice = abuf.as_mut_slice();
  let actual = encode_entry_to_slice(
    req.region_id,
    req.epoch,
    key,
    val,
    &mut slice[BATCH_HDR_LEN..BATCH_HDR_LEN + frame_len],
  )
  .ok_or(DiskCacheErr::EntryTooLarge)?;
  if actual != frame_len {
    return Err(DiskCacheErr::EntryTooLarge);
  }
  let batch_crc = seal_batch(
    &mut slice[..sealed_len],
    req.region_id,
    req.epoch,
    req.prev_batch_crc,
    1,
    frame_len as u32,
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
  IoErr(HioIoError),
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
    if let Err(err) = res {
      return (ReadOutcome::IoErr(err), true);
    }
    let fbuf = back.into_inner();
    return (verify_read_slice(fbuf.as_slice(), req, expected_key), true);
  }
  let alloc_len = round_up(req.read_len.max(1), req.align);
  let abuf = AlignedBuf::with_zeroed(alloc_len);
  let Ok(view) = Slice::new_mut(abuf, 0, req.read_len) else {
    return (
      ReadOutcome::IoErr(HioIoError::from(StdIoError::other("invalid read slice"))),
      false,
    );
  };
  let (res, back) = file.read_exact_at(view, req.read_off).await;
  if let Err(err) = res {
    return (ReadOutcome::IoErr(err), false);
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
      if ehdr.val_len != 0 || ehdr.key_len == 0 {
        return false;
      }
      let key = &frame[ENTRY_HDR_LEN..];
      state.remove_live(KeyHash::from_bytes(key));
    } else {
      if ehdr.key_len == 0 || ehdr.val_len == 0 {
        return false;
      }
      let k_end = ENTRY_HDR_LEN + ehdr.key_len as usize;
      let key = &frame[ENTRY_HDR_LEN..k_end];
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

pub(super) async fn recover_state<D: FsExtDriver>(
  driver: &Rc<D>,
  cfg: &RegionCfg,
  align: usize,
) -> DiskCacheResult<CacheState<D>> {
  let direct_active = cfg.direct;
  let effective_region_byte = cfg.region_byte;
  let mut region_li = Vec::with_capacity(cfg.region_cnt);
  let mut replay_order = Vec::new();
  let mut max_gen = 0_u64;

  if cfg.recover_mode == RecoverMode::None {
    unlink_stale_regions(driver, &cfg.root, cfg.region_cnt).await?;
    for _ in 0..cfg.region_cnt {
      region_li.push(RegionMeta {
        epoch: 0,
        write_off: align as u64,
        last_batch_crc: 0,
        live_bytes: 0,
        live_entries: 0,
        file: None,
      });
    }
  } else {
    for id in 0..cfg.region_cnt {
      unlink_if_exists(driver, &region_tmp_path(&cfg.root, id)).await?;
      let path = region_path(&cfg.root, id);
      let (epoch, file) = open_and_read_epoch(
        driver,
        OpenEpochReq {
          path: &path,
          region_id: id as u32,
          align,
          region_byte: effective_region_byte,
          direct: direct_active,
          mode: cfg.recover_mode,
        },
      )
      .await?;
      if epoch > max_gen {
        max_gen = epoch;
      }
      if epoch > 0 {
        replay_order.push((epoch, id));
      }
      region_li.push(RegionMeta {
        epoch,
        write_off: align as u64,
        last_batch_crc: 0,
        live_bytes: 0,
        live_entries: 0,
        file,
      });
    }
  }

  replay_order.sort_by_key(|&(epoch, id)| (epoch, id));
  let mut state = CacheState {
    region_li,
    index: HashMap::new(),
    active_id: 0,
    next_gen: 1,
    total_live_bytes: 0,
    total_live_entries: 0,
    evicted_region_cnt: 0,
    evicted_entry_cnt: 0,
    last_recover_peak_bytes: 0,
    stage_base_off: align as u64,
    stage_buf: Vec::new(),
    stage_entry_cnt: 0,
    dirty_stage: false,
    flushing_stage: false,
    pending_tombstones: VecDeque::new(),
    direct_active,
  };
  let mut scan_ctx = ScanCtx {
    region_id: 0,
    epoch: 0,
    region_byte: effective_region_byte,
    window_byte: cfg.recover_window_byte.max(align),
    mode: cfg.recover_mode,
    align,
  };
  for &(epoch, id) in &replay_order {
    if let Some(file) = state.region_li[id].file.clone() {
      scan_ctx.region_id = id as u32;
      scan_ctx.epoch = epoch;
      let out = scan_region_into_index(&file, scan_ctx, &mut state).await?;
      state.last_recover_peak_bytes = state.last_recover_peak_bytes.max(out.peak_bytes);
      state.region_li[id].write_off = out.end_off;
      state.region_li[id].last_batch_crc = out.last_batch_crc;
      state.active_id = id;
    }
  }

  if max_gen == 0 {
    let file = init_region(
      driver,
      InitRegionReq {
        root: &cfg.root,
        region_id: 0,
        epoch: 1,
        region_byte: effective_region_byte,
        direct: direct_active,
        align,
      },
    )
    .await?;
    state.region_li[0] = RegionMeta {
      epoch: 1,
      write_off: align as u64,
      last_batch_crc: 0,
      live_bytes: 0,
      live_entries: 0,
      file: Some(Rc::new(file)),
    };
    state.active_id = 0;
    state.next_gen = 2;
    state.stage_base_off = align as u64;
  } else {
    state.next_gen = max_gen.saturating_add(1);
    state.stage_base_off = state.region_li[state.active_id].write_off;
  }
  Ok(state)
}
