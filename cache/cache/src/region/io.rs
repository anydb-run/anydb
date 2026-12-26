//! Region file open, initialization, zero-UB `FixedBuf` preparation, and positional I/O helpers.

use core::{
  mem::MaybeUninit,
  ptr::{copy_nonoverlapping, write_bytes},
  slice::from_raw_parts_mut,
};
use std::{
  io::Error as StdIoError,
  path::{Path, PathBuf},
  rc::Rc,
};

use hio_buf::{AlignedBuf, Slice};
use hio_fs::{File, FixedBuf, FixedBufPool, OpenOpt, sync_dir};
use hio_trait::{ErrorKind, FsExtDriver, IoBufMut, IoError as HioIoError, PathView, SetLen};
use zerocopy::IntoBytes;

use super::{DiskCacheErr, DiskCacheResult, RecoverMode, map_io, round_up};
use crate::format::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, ENTRY_HDR_LEN, EntryVerify, decode_region_sector,
  encode_region_sector, encode_single_entry_parts, seal_batch_parts, verify_entry_frame,
};

#[inline]
pub(super) fn region_path(root: &Path, id: usize) -> PathBuf {
  root.join(format!("region_{id:04}.acache"))
}

#[inline]
pub(super) fn region_tmp_path(root: &Path, id: usize) -> PathBuf {
  root.join(format!("region_{id:04}.acache.tmp"))
}

pub(super) async fn unlink_if_exists<D: FsExtDriver>(
  driver: &Rc<D>,
  path: &Path,
) -> DiskCacheResult<()> {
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
      unlink_if_exists(driver, &tmp_path).await?;
      Err(err)
    }
  }
}

async fn populate_tmp_region<D: FsExtDriver>(
  driver: &Rc<D>,
  tmp_path: &Path,
  path: &Path,
  file: &File<D>,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<()> {
  let mut aligned = AlignedBuf::with_zeroed(req.align);
  if !encode_region_sector(
    req.region_id,
    req.align as u32,
    req.epoch,
    req.region_byte,
    aligned.as_mut_slice(),
  ) {
    return Err(DiskCacheErr::InvalidCfg);
  }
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
  sync_dir(&**driver, req.root).await.map_err(map_io)
}

async fn init_region_via_tmp<D: FsExtDriver>(
  driver: &Rc<D>,
  tmp_path: &Path,
  path: &Path,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<File<D>> {
  let file = open_region_file(driver, tmp_path, true, req.direct).await?;
  match populate_tmp_region(driver, tmp_path, path, &file, req).await {
    Ok(()) => Ok(file),
    Err(err) => {
      if file.close().await.is_err() {
        return Err(err);
      }
      Err(err)
    }
  }
}

pub(super) struct OpenEpochReq<'a> {
  pub(super) path: &'a Path,
  pub(super) region_id: u32,
  pub(super) align: usize,
  pub(super) region_byte: u64,
  pub(super) direct: bool,
  pub(super) mode: RecoverMode,
}

async fn fail_open_epoch<D: FsExtDriver>(
  file: File<D>,
  mode: RecoverMode,
) -> DiskCacheResult<(u64, Option<Rc<File<D>>>)> {
  if let Err(close_err) = file.close().await
    && mode == RecoverMode::Strict
  {
    return Err(map_io(close_err));
  }
  if mode == RecoverMode::Strict {
    return Err(DiskCacheErr::Corrupt);
  }
  Ok((0, None))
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
  if let Err(io_err) = read_res {
    if file.close().await.is_err() {
      return Err(map_io(io_err));
    }
    return Err(map_io(io_err));
  }
  let sector = back.into_inner();
  let Some(hdr) = decode_region_sector(
    sector.as_slice(),
    req.region_id,
    req.align as u32,
    req.region_byte,
  ) else {
    return fail_open_epoch(file, req.mode).await;
  };
  Ok((hdr.epoch.get(), Some(Rc::new(file))))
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

#[inline]
fn write_slice_uninit(dst: &mut [MaybeUninit<u8>], off: usize, src: &[u8]) {
  assert!(
    off
      .checked_add(src.len())
      .is_some_and(|end| end <= dst.len())
  );
  // SAFETY: `MaybeUninit<u8>` matches `u8` layout and bounds are verified above.
  unsafe {
    copy_nonoverlapping(
      src.as_ptr(),
      dst.as_mut_ptr().add(off).cast::<u8>(),
      src.len(),
    );
  }
}

#[inline]
fn write_zero_uninit(dst: &mut [MaybeUninit<u8>], off: usize, len: usize) {
  assert!(off.checked_add(len).is_some_and(|end| end <= dst.len()));
  // SAFETY: `dst[off..off + len]` is a valid contiguous writable byte range.
  unsafe {
    write_bytes(dst.as_mut_ptr().add(off).cast::<u8>(), 0, len);
  }
}

fn prepare_with_buf<D: FsExtDriver>(
  pool: Option<&FixedBufPool<D>>,
  write_len: usize,
  batch_crc: u32,
  fill: impl FnOnce(&mut [MaybeUninit<u8>]),
) -> DiskCacheResult<PreparedBatch<D>> {
  if let Some(pool) = pool
    && write_len <= pool.block_size()
    && let Some(mut fbuf) = pool.try_acquire()
  {
    fbuf.clear();
    // SAFETY: `FixedBuf` owns `block_size()` contiguous bytes; `dst` is only written via
    // `MaybeUninit<u8>` until `set_len` is called below.
    let raw = unsafe { IoBufMut::as_uninit(&mut fbuf) };
    let dst = raw
      .get_mut(..write_len)
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    fill(dst);
    // SAFETY: `fill` initializes every byte in `0..write_len` before exposing length.
    unsafe {
      SetLen::set_len(&mut fbuf, write_len);
    }
    let view = Slice::new(fbuf, 0, write_len).map_err(|_| DiskCacheErr::EntryTooLarge)?;
    return Ok(PreparedBatch {
      write: PreparedWrite::Fixed(view),
      batch_crc,
      used_fixed: true,
    });
  }
  let mut abuf = AlignedBuf::with_zeroed(write_len);
  let raw = abuf.as_mut_slice();
  // SAFETY: `MaybeUninit<u8>` has identical layout to `u8`, and `fill` only writes valid `u8`s.
  let dst = unsafe { from_raw_parts_mut(raw.as_mut_ptr().cast::<MaybeUninit<u8>>(), raw.len()) };
  fill(dst);
  let view = Slice::new(abuf, 0, write_len).map_err(|_| DiskCacheErr::EntryTooLarge)?;
  Ok(PreparedBatch {
    write: PreparedWrite::Aligned(view),
    batch_crc,
    used_fixed: false,
  })
}

pub(super) fn prepare_batch_write_buf<D: FsExtDriver>(
  pool: Option<&FixedBufPool<D>>,
  stage_buf: &[u8],
  req: BatchWriteReq,
) -> DiskCacheResult<PreparedBatch<D>> {
  let payload = stage_buf
    .get(BATCH_HDR_LEN..)
    .ok_or(DiskCacheErr::Corrupt)?;
  let sealed_len = stage_buf
    .len()
    .checked_add(BATCH_TAIL_LEN)
    .ok_or(DiskCacheErr::EntryTooLarge)?;
  if sealed_len > req.write_len {
    return Err(DiskCacheErr::EntryTooLarge);
  }
  let (hdr, tail, batch_crc) = seal_batch_parts(
    req.region_id,
    req.epoch,
    req.prev_batch_crc,
    req.entry_cnt,
    payload,
  )
  .ok_or(DiskCacheErr::Corrupt)?;
  prepare_with_buf(pool, req.write_len, batch_crc, |dst| {
    write_slice_uninit(dst, 0, hdr.as_bytes());
    write_slice_uninit(dst, BATCH_HDR_LEN, payload);
    write_slice_uninit(dst, stage_buf.len(), tail.as_bytes());
    write_zero_uninit(dst, sealed_len, req.write_len - sealed_len);
  })
}

pub(super) fn prepare_single_entry_write_buf<D: FsExtDriver>(
  pool: Option<&FixedBufPool<D>>,
  key: &[u8],
  val: &[u8],
  frame_len: usize,
  req: BatchWriteReq,
) -> DiskCacheResult<PreparedBatch<D>> {
  let sealed_len = BATCH_HDR_LEN
    .checked_add(frame_len)
    .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
    .ok_or(DiskCacheErr::EntryTooLarge)?;
  if sealed_len > req.write_len {
    return Err(DiskCacheErr::EntryTooLarge);
  }
  let parts = encode_single_entry_parts(req.region_id, req.epoch, req.prev_batch_crc, key, val)
    .ok_or(DiskCacheErr::EntryTooLarge)?;
  if parts.frame_len != frame_len {
    return Err(DiskCacheErr::EntryTooLarge);
  }
  let entry_off = BATCH_HDR_LEN;
  let key_off = entry_off + ENTRY_HDR_LEN;
  let val_off = key_off + key.len();
  let tail_off = entry_off + frame_len;
  prepare_with_buf(pool, req.write_len, parts.batch_crc, |dst| {
    write_slice_uninit(dst, 0, parts.batch_hdr.as_bytes());
    write_slice_uninit(dst, entry_off, parts.entry_hdr.as_bytes());
    write_slice_uninit(dst, key_off, key);
    write_slice_uninit(dst, val_off, val);
    write_slice_uninit(dst, tail_off, parts.batch_tail.as_bytes());
    write_zero_uninit(dst, sealed_len, req.write_len - sealed_len);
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
  let Some(frame_end) = req.delta.checked_add(req.frame_len) else {
    return ReadOutcome::Corrupt;
  };
  let Some(frame) = slice.get(req.delta..frame_end) else {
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
