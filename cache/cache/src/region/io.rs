//! Region file open, aligned-window recovery scan, and fixed/aligned positional I/O helpers.

use std::{
  path::{Path, PathBuf},
  ptr::{copy_nonoverlapping, write_bytes},
  rc::Rc,
};

use hio_buf::{AlignedBuf, Slice};
use hio_fs::{File, FixedBuf, FixedBufPool, OpenOpt};
use hio_trait::{ErrorKind, FsExtDriver, IoBufMut, SetLen};
use ihash::HashMap;

use super::{
  DiskCacheErr, DiskCacheResult, RecoverMode, Slot, decode_verified_val, map_io, round_up,
};
use crate::format::{
  ENTRY_HDR_LEN, REGION_HDR_LEN, crc32, decode_entry_hdr, decode_region_hdr, encode_region_hdr,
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
  direct_fallback: bool,
) -> DiskCacheResult<(File<D>, bool)> {
  let build = |use_direct: bool| {
    let mut opt = OpenOpt::new(Rc::clone(driver)).read(true).write(true);
    if init_new {
      opt = opt.create(true).truncate(true);
    }
    if use_direct {
      opt.direct(true).no_cache(true)
    } else {
      opt.no_cache(true)
    }
  };
  if direct {
    match build(true).open(path).await {
      Ok(file) => return Ok((file, true)),
      Err(err)
        if direct_fallback
          && matches!(err.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported) => {}
      Err(err) => return Err(map_io(err)),
    }
  }
  let file = build(false).open(path).await.map_err(map_io)?;
  Ok((file, false))
}

pub(super) async fn init_region<D: FsExtDriver>(
  driver: &Rc<D>,
  path: &Path,
  epoch: u64,
  direct: bool,
  direct_fallback: bool,
  align: usize,
) -> DiskCacheResult<(File<D>, bool, Vec<u8>)> {
  let (file, used_direct) = open_region_file(driver, path, true, direct, direct_fallback).await?;
  let hdr = encode_region_hdr(epoch);
  if used_direct {
    let mut aligned = AlignedBuf::with_zeroed(align);
    aligned.as_mut_slice()[..REGION_HDR_LEN].copy_from_slice(&hdr);
    let view = Slice::new(aligned, 0, align).map_err(|_| DiskCacheErr::InvalidCfg)?;
    let (res, _) = file.write_all_at(view, 0).await;
    res.map_err(map_io)?;
    Ok((file, true, hdr.to_vec()))
  } else {
    let (res, _) = file.write_all_at(hdr.to_vec(), 0).await;
    res.map_err(map_io)?;
    Ok((file, false, Vec::new()))
  }
}

pub(super) async fn open_and_read_epoch<D: FsExtDriver>(
  driver: &Rc<D>,
  path: &Path,
  direct: bool,
  direct_fallback: bool,
  mode: RecoverMode,
) -> DiskCacheResult<(u64, Option<Rc<File<D>>>, bool)> {
  let res = open_region_file(driver, path, false, direct, direct_fallback).await;
  let (file, used_direct) = match res {
    Ok(pair) => pair,
    Err(DiskCacheErr::Io(err)) if err.kind() == ErrorKind::NotFound => {
      return Ok((0, None, direct));
    }
    Err(err) => {
      if mode == RecoverMode::Strict {
        return Err(err);
      }
      return Ok((0, None, direct));
    }
  };
  let (read_res, buf) = if used_direct {
    let align = hio_buf::io_align().max(4096);
    let abuf = AlignedBuf::with_zeroed(align);
    let (r, back) = file.read_exact_at(abuf, 0).await;
    (
      r,
      back
        .as_slice()
        .get(..REGION_HDR_LEN)
        .unwrap_or(&[])
        .to_vec(),
    )
  } else {
    file.read_exact_at(vec![0_u8; REGION_HDR_LEN], 0).await
  };
  if read_res.is_err() {
    let _ = file.close().await;
    if mode == RecoverMode::Strict {
      return Err(DiskCacheErr::Corrupt);
    }
    return Ok((0, None, used_direct));
  }
  let Some(epoch) = decode_region_hdr(&buf) else {
    let _ = file.close().await;
    if mode == RecoverMode::Strict {
      return Err(DiskCacheErr::Corrupt);
    }
    return Ok((0, None, used_direct));
  };
  Ok((epoch, Some(Rc::new(file)), used_direct))
}

pub(super) async fn load_tail_sector<D: FsExtDriver>(
  file: &File<D>,
  base: u64,
  tail: usize,
  align: usize,
) -> DiskCacheResult<Vec<u8>> {
  let abuf = AlignedBuf::with_zeroed(align);
  let (res, back) = file.read_exact_at(abuf, base).await;
  res.map_err(map_io)?;
  Ok(back.as_slice()[..tail].to_vec())
}

pub(super) enum PreparedWrite<D: FsExtDriver> {
  Fixed(Slice<FixedBuf<D>>),
  Aligned(Slice<AlignedBuf>),
  Vec(Vec<u8>),
}

pub(super) fn prepare_write_buf<D: FsExtDriver>(
  pool: Option<&FixedBufPool<D>>,
  payload: &[u8],
  write_len: usize,
  direct: bool,
) -> (PreparedWrite<D>, bool) {
  if let Some(pool) = pool
    && write_len <= pool.block_size()
    && let Some(mut fbuf) = pool.try_acquire()
  {
    fbuf.clear();
    // SAFETY: `write_len <= pool.block_size()` matches the fixed buffer capacity.
    unsafe {
      let dst = IoBufMut::as_uninit(&mut fbuf);
      copy_nonoverlapping(
        payload.as_ptr(),
        dst.as_mut_ptr().cast::<u8>(),
        payload.len(),
      );
      if write_len > payload.len() {
        write_bytes(
          dst.as_mut_ptr().cast::<u8>().add(payload.len()),
          0,
          write_len - payload.len(),
        );
      }
      SetLen::set_len(&mut fbuf, write_len);
    }
    if let Ok(view) = Slice::new(fbuf, 0, write_len) {
      return (PreparedWrite::Fixed(view), true);
    }
  }
  if direct {
    let mut abuf = AlignedBuf::with_zeroed(write_len);
    abuf.as_mut_slice()[..payload.len()].copy_from_slice(payload);
    if let Ok(view) = Slice::new(abuf, 0, write_len) {
      return (PreparedWrite::Aligned(view), false);
    }
  }
  (PreparedWrite::Vec(payload.to_vec()), false)
}

pub(super) async fn submit_prepared_write<D: FsExtDriver>(
  file: &File<D>,
  off: u64,
  prepared: PreparedWrite<D>,
) -> DiskCacheResult<()> {
  let res = match prepared {
    PreparedWrite::Fixed(view) => file.write_all_at(view, off).await.0,
    PreparedWrite::Aligned(view) => file.write_all_at(view, off).await.0,
    PreparedWrite::Vec(buf) => file.write_all_at(buf, off).await.0,
  };
  res.map_err(map_io)
}

#[derive(Clone, Copy)]
pub(super) struct ReadVerifyReq {
  pub(super) read_off: u64,
  pub(super) read_len: usize,
  pub(super) delta: usize,
  pub(super) frame_len: usize,
  pub(super) direct: bool,
}

pub(super) async fn read_and_verify_rc<D: FsExtDriver>(
  file: &File<D>,
  pool: Option<&FixedBufPool<D>>,
  req: ReadVerifyReq,
  expected_key: &[u8],
) -> (Option<Rc<[u8]>>, bool) {
  let end = req.delta + req.frame_len;
  if let Some(pool) = pool
    && req.read_len <= pool.block_size()
    && let Some(fbuf) = pool.try_acquire()
    && let Ok(view) = Slice::new_mut(fbuf, 0, req.read_len)
  {
    let (res, back) = file.read_exact_at(view, req.read_off).await;
    if res.is_err() {
      return (None, true);
    }
    let fbuf = back.into_inner();
    let val = fbuf
      .as_slice()
      .get(req.delta..end)
      .and_then(|frame| decode_verified_val(frame, expected_key))
      .map(Rc::<[u8]>::from);
    return (val, true);
  }
  if req.direct {
    let abuf = AlignedBuf::with_zeroed(req.read_len);
    let (res, back) = file.read_exact_at(abuf, req.read_off).await;
    if res.is_err() {
      return (None, false);
    }
    let val = back
      .as_slice()
      .get(req.delta..end)
      .and_then(|frame| decode_verified_val(frame, expected_key))
      .map(Rc::<[u8]>::from);
    return (val, false);
  }
  let (res, buf) = file
    .read_exact_at(vec![0_u8; req.read_len], req.read_off)
    .await;
  if res.is_err() {
    return (None, false);
  }
  let val = buf
    .get(req.delta..end)
    .and_then(|frame| decode_verified_val(frame, expected_key))
    .map(Rc::<[u8]>::from);
  (val, false)
}

#[derive(Clone, Copy)]
pub(super) struct ScanCtx {
  pub(super) region_id: u32,
  pub(super) epoch: u64,
  pub(super) region_byte: u64,
  pub(super) window_byte: usize,
  pub(super) mode: RecoverMode,
  pub(super) direct: bool,
  pub(super) align: usize,
}

enum WindowBuf {
  Aligned(Option<AlignedBuf>),
  Plain(Option<Vec<u8>>),
}

impl WindowBuf {
  fn new(win: usize, direct: bool) -> Self {
    if direct {
      Self::Aligned(Some(AlignedBuf::with_zeroed(win)))
    } else {
      Self::Plain(Some(vec![0_u8; win]))
    }
  }

  async fn read_chunk<D: FsExtDriver>(
    &mut self,
    file: &File<D>,
    off: u64,
    valid_len: usize,
  ) -> Option<&[u8]> {
    match self {
      Self::Aligned(slot) => {
        let abuf = slot.take()?;
        let view = Slice::new_mut(abuf, 0, valid_len).ok()?;
        let (res, back) = file.read_exact_at(view, off).await;
        let abuf = back.into_inner();
        *slot = Some(abuf);
        res.ok()?;
        slot.as_ref()?.as_slice().get(..valid_len)
      }
      Self::Plain(slot) => {
        let mut buf = slot.take()?;
        buf.clear();
        let view = Slice::new_mut(buf, 0, valid_len).ok()?;
        let (res, back) = file.read_exact_at(view, off).await;
        let buf = back.into_inner();
        *slot = Some(buf);
        res.ok()?;
        slot.as_ref()?.get(..valid_len)
      }
    }
  }
}

enum ParseOutcome {
  NeedMore,
  ZeroTail,
  Stop(DiskCacheResult<()>),
}

fn parse_slice(
  buf: &[u8],
  at_eof: bool,
  ctx: ScanCtx,
  off: &mut u64,
  index: &mut HashMap<Rc<[u8]>, Slot>,
  region_keys: &mut Vec<Rc<[u8]>>,
) -> (usize, ParseOutcome) {
  let mut cursor = 0_usize;
  while cursor + ENTRY_HDR_LEN <= buf.len() {
    let hdr_slice = &buf[cursor..cursor + ENTRY_HDR_LEN];
    if hdr_slice[..4] == [0_u8; 4] {
      if buf[cursor..].iter().all(|&b| b == 0) {
        return (cursor, ParseOutcome::ZeroTail);
      }
      return (
        cursor,
        ParseOutcome::Stop(if ctx.mode == RecoverMode::Strict {
          Err(DiskCacheErr::Corrupt)
        } else {
          Ok(())
        }),
      );
    }
    let Some(hdr) = decode_entry_hdr(hdr_slice) else {
      return (
        cursor,
        ParseOutcome::Stop(if ctx.mode == RecoverMode::Strict {
          Err(DiskCacheErr::Corrupt)
        } else {
          Ok(())
        }),
      );
    };
    let Some(flen_u64) = hdr.frame_len() else {
      return (
        cursor,
        ParseOutcome::Stop(if ctx.mode == RecoverMode::Strict {
          Err(DiskCacheErr::Corrupt)
        } else {
          Ok(())
        }),
      );
    };
    let flen = flen_u64 as usize;
    if cursor + flen > buf.len() {
      if !at_eof {
        return (cursor, ParseOutcome::NeedMore);
      }
      return (
        cursor,
        ParseOutcome::Stop(if ctx.mode == RecoverMode::Strict {
          Err(DiskCacheErr::Corrupt)
        } else {
          Ok(())
        }),
      );
    }
    let k_start = cursor + ENTRY_HDR_LEN;
    let k_end = k_start + hdr.key_len as usize;
    let val = &buf[k_end..cursor + flen];
    if ctx.mode == RecoverMode::Strict && crc32(val) != hdr.val_crc {
      return (cursor, ParseOutcome::Stop(Err(DiskCacheErr::Corrupt)));
    }
    let key_rc: Rc<[u8]> = Rc::from(&buf[k_start..k_end]);
    index.insert(
      Rc::clone(&key_rc),
      Slot {
        region_id: ctx.region_id,
        epoch: ctx.epoch,
        off: *off,
        frame_len: flen as u32,
      },
    );
    region_keys.push(key_rc);
    cursor += flen;
    *off = off.saturating_add(flen_u64);
  }
  (cursor, ParseOutcome::NeedMore)
}

async fn verify_trailing_zeroes<D: FsExtDriver>(
  file: &File<D>,
  win_buf: &mut WindowBuf,
  mut file_off: u64,
  max_off: u64,
  win: usize,
) -> bool {
  while file_off < max_off {
    let want = ((max_off - file_off) as usize).min(win);
    let Some(chunk) = win_buf.read_chunk(file, file_off, want).await else {
      return false;
    };
    if !chunk.iter().all(|&b| b == 0) {
      return false;
    }
    file_off = file_off.saturating_add(want as u64);
  }
  true
}

pub(super) async fn scan_region_into_index<D: FsExtDriver>(
  file: &File<D>,
  ctx: ScanCtx,
  index: &mut HashMap<Rc<[u8]>, Slot>,
  region_keys: &mut Vec<Rc<[u8]>>,
) -> DiskCacheResult<(u64, usize)> {
  let stat = file.stat().await.map_err(map_io)?;
  let max_off = stat.size.min(ctx.region_byte);
  if max_off < REGION_HDR_LEN as u64 {
    return Ok((REGION_HDR_LEN as u64, 0));
  }

  let win = round_up(ctx.window_byte.max(ctx.align), ctx.align);
  let mut win_buf = WindowBuf::new(win, ctx.direct);
  let mut carry: Vec<u8> = Vec::new();
  let mut peak_bytes = win;
  let mut file_off = 0_u64;
  let mut off = REGION_HDR_LEN as u64;
  let mut skip_hdr = REGION_HDR_LEN;

  while file_off < max_off {
    let want = ((max_off - file_off) as usize).min(win);
    let Some(chunk) = win_buf.read_chunk(file, file_off, want).await else {
      if ctx.mode == RecoverMode::Strict {
        return Err(DiskCacheErr::Corrupt);
      }
      return Ok((off, peak_bytes));
    };
    file_off = file_off.saturating_add(want as u64);
    let at_eof = file_off >= max_off;
    let mut usable = if skip_hdr > 0 {
      let s = skip_hdr.min(chunk.len());
      skip_hdr -= s;
      &chunk[s..]
    } else {
      chunk
    };
    if usable.is_empty() {
      continue;
    }

    // Complete a single pending partial frame from `carry` without copying the whole window.
    if !carry.is_empty() {
      let need_hdr = ENTRY_HDR_LEN.saturating_sub(carry.len());
      if need_hdr > 0 {
        let take = need_hdr.min(usable.len());
        carry.extend_from_slice(&usable[..take]);
        usable = &usable[take..];
      }
      let target_len = if carry.len() >= ENTRY_HDR_LEN {
        if carry[..4] == [0_u8; 4] {
          let tail_zero = carry.iter().all(|&b| b == 0) && usable.iter().all(|&b| b == 0);
          if tail_zero {
            if ctx.mode == RecoverMode::Strict
              && !verify_trailing_zeroes(file, &mut win_buf, file_off, max_off, win).await
            {
              return Err(DiskCacheErr::Corrupt);
            }
            return Ok((off, peak_bytes));
          }
          if ctx.mode == RecoverMode::Strict {
            return Err(DiskCacheErr::Corrupt);
          }
          return Ok((off, peak_bytes));
        }
        let Some(hdr) = decode_entry_hdr(&carry[..ENTRY_HDR_LEN]) else {
          if ctx.mode == RecoverMode::Strict {
            return Err(DiskCacheErr::Corrupt);
          }
          return Ok((off, peak_bytes));
        };
        let Some(flen_u64) = hdr.frame_len() else {
          if ctx.mode == RecoverMode::Strict {
            return Err(DiskCacheErr::Corrupt);
          }
          return Ok((off, peak_bytes));
        };
        flen_u64 as usize
      } else {
        peak_bytes = peak_bytes.max(win + carry.len());
        continue;
      };
      let rem_frame = target_len.saturating_sub(carry.len());
      if rem_frame > 0 {
        let take = rem_frame.min(usable.len());
        carry.extend_from_slice(&usable[..take]);
        usable = &usable[take..];
      }
      peak_bytes = peak_bytes.max(win + carry.len());
      if carry.len() < target_len {
        continue;
      }
      let (_, outcome) = parse_slice(&carry, at_eof, ctx, &mut off, index, region_keys);
      carry.clear();
      if let ParseOutcome::Stop(res) = outcome {
        res?;
        return Ok((off, peak_bytes));
      }
    }

    let (consumed, outcome) = parse_slice(usable, at_eof, ctx, &mut off, index, region_keys);
    match outcome {
      ParseOutcome::ZeroTail => {
        if ctx.mode == RecoverMode::Strict
          && !verify_trailing_zeroes(file, &mut win_buf, file_off, max_off, win).await
        {
          return Err(DiskCacheErr::Corrupt);
        }
        return Ok((off, peak_bytes));
      }
      ParseOutcome::Stop(res) => {
        res?;
        return Ok((off, peak_bytes));
      }
      ParseOutcome::NeedMore => {
        if consumed < usable.len() {
          carry.extend_from_slice(&usable[consumed..]);
          peak_bytes = peak_bytes.max(win + carry.len());
        }
      }
    }
  }

  if !carry.is_empty() && !carry.iter().all(|&b| b == 0) && ctx.mode == RecoverMode::Strict {
    return Err(DiskCacheErr::Corrupt);
  }
  Ok((off, peak_bytes))
}
