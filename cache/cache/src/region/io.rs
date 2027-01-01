//! Region file open, initialization, zero-UB `FixedBuf` preparation, and positional I/O helpers.

use core::mem::{MaybeUninit, size_of, take};
use std::{
  io::Error as StdIoError,
  path::{Path, PathBuf},
  rc::Rc,
};

use hio_buf::{AlignedBuf, Slice};
use hio_fs::{File, FixedBuf, FixedBufPool, OpenOpt, sync_dir};
use hio_trait::{ErrorKind, FsExtDriver, IoBufMut, IoError as HioIoError, PathView};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

use super::{DatasetIdentity, DiskCacheErr, DiskCacheResult, map_io, round_up};
use crate::{
  CacheBytes,
  format::{
    BATCH_HDR_LEN, BATCH_TAIL_LEN, EntryHdr, EntryVerify, REGION_HDR_LEN, crc32,
    decode_region_sector, encode_region_sector, encode_single_entry_parts, seal_batch_parts,
    seal_entry_hdrs, verify_entry_frame,
  },
  key::BLOCK_KEY_LEN,
};

const REGION_ID_MAGIC: [u8; 4] = *b"ACID";
const REGION_ID_VER: u16 = 1;
const REGION_ID_OFFSET: usize = REGION_HDR_LEN;
const REGION_ID_LEN: usize = 52;
pub(super) const MIN_HEADER_ALIGN: usize = REGION_ID_OFFSET + REGION_ID_LEN;

#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct RegionIdHdr {
  magic: [u8; 4],
  ver: U16,
  reserved: U16,
  cluster_id: [u8; 16],
  history_id: [u8; 16],
  generation: U64,
  id_crc: U32,
}

const _: () = assert!(size_of::<RegionIdHdr>() == REGION_ID_LEN);

enum DiskIdentity {
  None,
  Bound(DatasetIdentity),
  Corrupt,
}

fn encode_region_identity_sector(dataset_id: &DatasetIdentity, sector: &mut [u8]) -> bool {
  if !dataset_id.is_valid() || sector.len() < MIN_HEADER_ALIGN {
    return false;
  }
  let hdr = RegionIdHdr {
    magic: REGION_ID_MAGIC,
    ver: U16::new(REGION_ID_VER),
    reserved: U16::new(0),
    cluster_id: dataset_id.cluster_id,
    history_id: dataset_id.history_id,
    generation: U64::new(dataset_id.generation),
    id_crc: U32::new(0),
  };
  sector[REGION_ID_OFFSET..MIN_HEADER_ALIGN].copy_from_slice(hdr.as_bytes());
  let crc = crc32(&sector[..MIN_HEADER_ALIGN - 4]);
  sector[MIN_HEADER_ALIGN - 4..MIN_HEADER_ALIGN].copy_from_slice(&crc.to_le_bytes());
  true
}

fn decode_region_identity_sector(sector: &[u8]) -> DiskIdentity {
  let Some(tail_area) = sector.get(REGION_ID_OFFSET..) else {
    return DiskIdentity::Corrupt;
  };
  let Some(raw_id) = tail_area.get(..REGION_ID_LEN) else {
    return DiskIdentity::Corrupt;
  };
  if tail_area.iter().all(|&b| b == 0) {
    return DiskIdentity::None;
  }
  if !tail_area[REGION_ID_LEN..].iter().all(|&b| b == 0) {
    return DiskIdentity::Corrupt;
  }
  let Ok(id_hdr) = RegionIdHdr::ref_from_bytes(raw_id) else {
    return DiskIdentity::Corrupt;
  };
  if id_hdr.magic != REGION_ID_MAGIC
    || id_hdr.ver.get() != REGION_ID_VER
    || id_hdr.reserved.get() != 0
  {
    return DiskIdentity::Corrupt;
  }
  let cand = DatasetIdentity {
    cluster_id: id_hdr.cluster_id,
    history_id: id_hdr.history_id,
    generation: id_hdr.generation.get(),
  };
  if !cand.is_valid() {
    return DiskIdentity::Corrupt;
  }
  let expected_crc = crc32(&sector[..MIN_HEADER_ALIGN - 4]);
  if expected_crc != id_hdr.id_crc.get() {
    return DiskIdentity::Corrupt;
  }
  DiskIdentity::Bound(cand)
}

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

#[derive(Clone, Copy)]
pub(super) struct InitRegionReq<'a> {
  pub(super) root: &'a Path,
  pub(super) region_id: u32,
  pub(super) epoch: u64,
  pub(super) region_byte: u64,
  pub(super) direct: bool,
  pub(super) align: usize,
  pub(super) dataset_id: Option<&'a DatasetIdentity>,
}

fn build_region_sector(req: InitRegionReq<'_>) -> DiskCacheResult<AlignedBuf> {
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
  if let Some(dataset_id) = req.dataset_id
    && !encode_region_identity_sector(dataset_id, aligned.as_mut_slice())
  {
    return Err(DiskCacheErr::InvalidCfg);
  }
  Ok(aligned)
}

pub(super) async fn reclaim_region_in_place<D: FsExtDriver>(
  file: &File<D>,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<()> {
  let aligned = build_region_sector(req)?;
  let payload_len = req
    .region_byte
    .checked_sub(req.align as u64)
    .ok_or(DiskCacheErr::InvalidCfg)?;
  if payload_len > 0 {
    // Barrier 1: durably clear prior payload before advancing sector 0's epoch so a
    // crash never exposes old-epoch frames behind a newer superblock.
    match file.discard_range(req.align as u64, payload_len).await {
      Ok(()) => {}
      Err(err) if err.kind() == ErrorKind::Unsupported => {
        file.set_len(req.align as u64).await.map_err(map_io)?;
        file.set_len(req.region_byte).await.map_err(map_io)?;
      }
      Err(err) => return Err(map_io(err)),
    }
    file.sync_data().await.map_err(map_io)?;
  }
  // Barrier 2: write new sector-0 header and flush it durably.
  let view = Slice::new(aligned, 0, req.align).map_err(|_| DiskCacheErr::InvalidCfg)?;
  let (res, _) = file.write_all_at(view, 0).await;
  res.map_err(map_io)?;
  file.sync_data().await.map_err(map_io)
}

pub(super) async fn prepare_tmp_region<D: FsExtDriver>(
  driver: &Rc<D>,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<File<D>> {
  let tmp_path = region_tmp_path(req.root, req.region_id as usize);
  let file = open_region_file(driver, &tmp_path, true, req.direct).await?;
  match write_tmp_sector(&file, req).await {
    Ok(()) => Ok(file),
    Err(err) => Err(cleanup_failed_tmp(driver, &tmp_path, file, err).await),
  }
}

pub(super) async fn commit_tmp_region<D: FsExtDriver>(
  driver: &Rc<D>,
  req: InitRegionReq<'_>,
  file: File<D>,
) -> DiskCacheResult<File<D>> {
  let path = region_path(req.root, req.region_id as usize);
  let tmp_path = region_tmp_path(req.root, req.region_id as usize);
  let res = rename_and_sync_dir(driver, &tmp_path, &path, req.root).await;
  match res {
    Ok(()) => Ok(file),
    Err(err) => Err(cleanup_failed_tmp(driver, &tmp_path, file, err).await),
  }
}

pub(super) async fn abort_tmp_region<D: FsExtDriver>(
  driver: &Rc<D>,
  req: InitRegionReq<'_>,
  file: File<D>,
) -> DiskCacheResult<()> {
  let tmp_path = region_tmp_path(req.root, req.region_id as usize);
  if file.close().await.is_err() {
    return unlink_if_exists(driver, &tmp_path).await;
  }
  unlink_if_exists(driver, &tmp_path).await
}

pub(super) async fn init_region_fresh<D: FsExtDriver>(
  driver: &Rc<D>,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<File<D>> {
  let file = prepare_tmp_region(driver, req).await?;
  commit_tmp_region(driver, req, file).await
}

pub(super) async fn init_region<D: FsExtDriver>(
  driver: &Rc<D>,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<File<D>> {
  let path = region_path(req.root, req.region_id as usize);
  match open_region_file(driver, &path, false, req.direct).await {
    Ok(file) => {
      let stat = match file.stat().await {
        Ok(stat) => stat,
        Err(io_err) => {
          let _ = file.close().await;
          return Err(map_io(io_err));
        }
      };
      if stat.size == req.region_byte {
        match reclaim_region_in_place(&file, req).await {
          Ok(()) => return Ok(file),
          Err(err) => {
            let _ = file.close().await;
            return Err(err);
          }
        }
      }
      let _ = file.close().await;
      init_region_fresh(driver, req).await
    }
    Err(DiskCacheErr::Io(err)) if err.kind() == ErrorKind::NotFound => {
      init_region_fresh(driver, req).await
    }
    Err(err) => Err(err),
  }
}

async fn write_tmp_sector<D: FsExtDriver>(
  file: &File<D>,
  req: InitRegionReq<'_>,
) -> DiskCacheResult<()> {
  let aligned = build_region_sector(req)?;
  let view = Slice::new(aligned, 0, req.align).map_err(|_| DiskCacheErr::InvalidCfg)?;
  let (res, _) = file.write_all_at(view, 0).await;
  res.map_err(map_io)?;
  file.sync_data().await.map_err(map_io)
}

async fn rename_and_sync_dir<D: FsExtDriver>(
  driver: &Rc<D>,
  tmp_path: &Path,
  path: &Path,
  root: &Path,
) -> DiskCacheResult<()> {
  driver
    .fs_rename(
      PathView::new(tmp_path.as_os_str().as_encoded_bytes()),
      PathView::new(path.as_os_str().as_encoded_bytes()),
    )
    .await
    .map_err(map_io)?;
  sync_dir(&**driver, root).await.map_err(map_io)
}

async fn cleanup_failed_tmp<D: FsExtDriver>(
  driver: &Rc<D>,
  tmp_path: &Path,
  file: File<D>,
  err: DiskCacheErr,
) -> DiskCacheErr {
  if file.close().await.is_err() {
    let _ = unlink_if_exists(driver, tmp_path).await;
    return err;
  }
  match unlink_if_exists(driver, tmp_path).await {
    Ok(()) => err,
    Err(unlink_err) => unlink_err,
  }
}

pub(super) struct OpenEpochReq<'a> {
  pub(super) path: &'a Path,
  pub(super) region_id: u32,
  pub(super) align: usize,
  pub(super) region_byte: u64,
  pub(super) direct: bool,
  pub(super) dataset_id: Option<&'a DatasetIdentity>,
}

pub(super) enum OpenEpochOutcome<D: FsExtDriver> {
  Missing,
  Valid { epoch: u64, file: Rc<File<D>> },
  CorruptHeader { file: File<D> },
  IdentityMismatch { file: File<D> },
}

pub(super) async fn open_and_read_epoch<D: FsExtDriver>(
  driver: &Rc<D>,
  req: OpenEpochReq<'_>,
) -> DiskCacheResult<OpenEpochOutcome<D>> {
  let file = match open_region_file(driver, req.path, false, req.direct).await {
    Ok(file) => file,
    Err(DiskCacheErr::Io(err)) if err.kind() == ErrorKind::NotFound => {
      return Ok(OpenEpochOutcome::Missing);
    }
    Err(err) => return Err(err),
  };
  let stat = match file.stat().await {
    Ok(stat) => stat,
    Err(io_err) => {
      if file.close().await.is_err() {
        return Err(map_io(io_err));
      }
      return Err(map_io(io_err));
    }
  };
  if stat.size < req.align as u64 {
    return Ok(OpenEpochOutcome::CorruptHeader { file });
  }
  let abuf = AlignedBuf::with_zeroed(req.align);
  let view = Slice::new_mut(abuf, 0, req.align).map_err(|_| DiskCacheErr::InvalidCfg)?;
  let (read_res, back) = file.read_exact_at(view, 0).await;
  if let Err(io_err) = read_res {
    if io_err.kind() == ErrorKind::UnexpectedEof {
      return Ok(OpenEpochOutcome::CorruptHeader { file });
    }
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
    return Ok(OpenEpochOutcome::CorruptHeader { file });
  };
  let disk_id = decode_region_identity_sector(sector.as_slice());
  let outcome = match (req.dataset_id, disk_id) {
    (Some(expected), DiskIdentity::Bound(actual)) if *expected == actual => {
      OpenEpochOutcome::Valid {
        epoch: hdr.epoch.get(),
        file: Rc::new(file),
      }
    }
    (None, DiskIdentity::None) => OpenEpochOutcome::Valid {
      epoch: hdr.epoch.get(),
      file: Rc::new(file),
    },
    (_, DiskIdentity::Corrupt) => OpenEpochOutcome::CorruptHeader { file },
    (Some(_), DiskIdentity::None | DiskIdentity::Bound(_)) | (None, DiskIdentity::Bound(_)) => {
      OpenEpochOutcome::IdentityMismatch { file }
    }
  };
  Ok(outcome)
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

struct UninitCursor<'a> {
  dst: &'a mut [MaybeUninit<u8>],
}

impl UninitCursor<'_> {
  fn put(&mut self, src: &[u8]) -> DiskCacheResult<()> {
    // Take ownership of the slice so `rest` keeps the buffer lifetime `'a`
    // instead of the shorter `&mut self` borrow.
    let dst = take(&mut self.dst);
    let (head, rest) = dst
      .split_at_mut_checked(src.len())
      .ok_or(DiskCacheErr::EntryTooLarge)?;
    head.write_copy_of_slice(src);
    self.dst = rest;
    Ok(())
  }

  fn put_zero(self) {
    self.dst.fill(MaybeUninit::new(0));
  }
}

fn finish_fill<B: IoBufMut>(
  mut buf: B,
  write_len: usize,
  fill: impl FnOnce(&mut UninitCursor<'_>) -> DiskCacheResult<()>,
) -> DiskCacheResult<Slice<B>> {
  // SAFETY: We only write initialized bytes, preserving any visible prefix.
  let dst = unsafe { buf.as_uninit() }
    .get_mut(..write_len)
    .ok_or(DiskCacheErr::EntryTooLarge)?;
  let mut cursor = UninitCursor { dst };
  fill(&mut cursor)?;
  cursor.put_zero();
  // SAFETY: The disjoint copied slices and zero padding cover exactly write_len bytes.
  unsafe { buf.set_len(write_len) };
  Slice::new(buf, 0, write_len).map_err(|_| DiskCacheErr::EntryTooLarge)
}

fn prepare_with_fill<D: FsExtDriver>(
  pool: Option<&FixedBufPool<D>>,
  write_len: usize,
  batch_crc: u32,
  fill: impl FnOnce(&mut UninitCursor<'_>) -> DiskCacheResult<()>,
) -> DiskCacheResult<PreparedBatch<D>> {
  if let Some(pool) = pool
    && write_len <= pool.block_size()
    && let Some(fbuf) = pool.try_acquire()
  {
    let write = PreparedWrite::Fixed(finish_fill(fbuf, write_len, fill)?);
    return Ok(PreparedBatch {
      write,
      batch_crc,
      used_fixed: true,
    });
  }
  let write = PreparedWrite::Aligned(finish_fill(
    AlignedBuf::with_cap(write_len),
    write_len,
    fill,
  )?);
  Ok(PreparedBatch {
    write,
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
  prepare_with_fill(pool, req.write_len, batch_crc, |cursor| {
    cursor.put(hdr.as_bytes())?;
    cursor.put(payload)?;
    cursor.put(tail.as_bytes())?;
    Ok(())
  })
}

pub(super) struct DirectBatchData<'a> {
  pub(super) keys: &'a [[u8; BLOCK_KEY_LEN]],
  pub(super) collected: &'a [(usize, CacheBytes)],
  pub(super) hdr_li: &'a [EntryHdr],
  pub(super) payload_len: usize,
}

pub(super) fn prepare_direct_entries_write_buf<D: FsExtDriver>(
  pool: Option<&FixedBufPool<D>>,
  data: DirectBatchData<'_>,
  req: BatchWriteReq,
) -> DiskCacheResult<PreparedBatch<D>> {
  let sealed_len = BATCH_HDR_LEN
    .checked_add(data.payload_len)
    .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
    .ok_or(DiskCacheErr::EntryTooLarge)?;
  if sealed_len > req.write_len
    || req.entry_cnt as usize != data.collected.len()
    || data.hdr_li.len() != data.collected.len()
  {
    return Err(DiskCacheErr::EntryTooLarge);
  }
  let (batch_hdr, batch_tail, batch_crc) = seal_entry_hdrs(
    req.region_id,
    req.epoch,
    req.prev_batch_crc,
    data.hdr_li,
    data.payload_len,
  )
  .ok_or(DiskCacheErr::EntryTooLarge)?;
  prepare_with_fill(pool, req.write_len, batch_crc, |cursor| {
    cursor.put(batch_hdr.as_bytes())?;
    for (&(key_idx, ref val), &hdr) in data.collected.iter().zip(data.hdr_li.iter()) {
      cursor.put(hdr.as_bytes())?;
      cursor.put(&data.keys[key_idx])?;
      cursor.put(val.as_slice())?;
    }
    cursor.put(batch_tail.as_bytes())?;
    Ok(())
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
  if sealed_len > req.write_len || req.entry_cnt != 1 {
    return Err(DiskCacheErr::EntryTooLarge);
  }
  let parts = encode_single_entry_parts(req.region_id, req.epoch, req.prev_batch_crc, key, val)
    .ok_or(DiskCacheErr::EntryTooLarge)?;
  if parts.frame_len != frame_len {
    return Err(DiskCacheErr::EntryTooLarge);
  }
  prepare_with_fill(pool, req.write_len, parts.batch_crc, |cursor| {
    cursor.put(parts.batch_hdr.as_bytes())?;
    cursor.put(parts.entry_hdr.as_bytes())?;
    cursor.put(key)?;
    cursor.put(val)?;
    cursor.put(parts.batch_tail.as_bytes())?;
    Ok(())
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
