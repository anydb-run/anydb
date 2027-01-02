//! Startup recovery scanning, single-pass batch verification/indexing, and torn-tail truncation.

use std::{collections::VecDeque, rc::Rc};

use hio_buf::{AlignedBuf, Slice};
use hio_fs::File;
use hio_trait::FsExtDriver;
use zerocopy::IntoBytes;

use super::{
  DiskCacheErr, DiskCacheResult, RecoverMode, RegionCfg,
  index::{CacheState, KeyHash, MAX_FRAME_LEN, RegionMeta, Slot, SlotTable},
  io::{
    InitRegionReq, OpenEpochOutcome, OpenEpochReq, init_region, open_and_read_epoch, region_path,
    region_tmp_path, tail_index_path, unlink_if_exists, unlink_stale_regions,
  },
  map_io, round_up,
  tail_idx::{TailIndexLoad, load_tail_index_file},
};
use crate::format::{
  BATCH_HDR_LEN, BATCH_TAIL_LEN, BatchHdr, ENTRY_HDR_LEN, crc32, crc32_append, decode_batch_hdr,
  decode_entry_hdr, validate_batch_tail, verify_entry_crc,
};

#[derive(Clone, Copy)]
struct ScanCtx {
  region_id: u32,
  epoch: u64,
  region_byte: u64,
  window_byte: usize,
  max_batch_bytes: usize,
  mode: RecoverMode,
  align: usize,
}

struct ScanOut {
  end_off: u64,
  last_batch_crc: u32,
  peak_bytes: usize,
  corrupted: bool,
}

type PendingOp = (KeyHash, Option<Slot>);

async fn read_exact_aligned_slice<D: FsExtDriver>(
  file: &File<D>,
  buf: AlignedBuf,
  buf_start: usize,
  buf_end: usize,
  file_off: u64,
  align: usize,
) -> DiskCacheResult<AlignedBuf> {
  let len = buf_end.saturating_sub(buf_start);
  if len == 0 || !file_off.is_multiple_of(align as u64) || !len.is_multiple_of(align) {
    return Err(DiskCacheErr::Corrupt);
  }
  let view = Slice::new_mut(buf, buf_start, buf_end).map_err(|_| DiskCacheErr::Corrupt)?;
  let (res, back) = file.read_exact_at(view, file_off).await;
  res.map_err(map_io)?;
  Ok(back.into_inner())
}

async fn verify_trailing_zeroes<D: FsExtDriver>(
  file: &File<D>,
  mut win_buf: AlignedBuf,
  mut off: u64,
  aligned_max: u64,
  win: usize,
  align: usize,
) -> DiskCacheResult<bool> {
  if !off.is_multiple_of(align as u64) || !aligned_max.is_multiple_of(align as u64) {
    return Err(DiskCacheErr::Corrupt);
  }
  while off < aligned_max {
    let want = ((aligned_max - off) as usize).min(win);
    win_buf = read_exact_aligned_slice(file, win_buf, 0, want, off, align).await?;
    if !win_buf.as_slice()[..want].iter().all(|&b| b == 0) {
      return Ok(false);
    }
    off = off.saturating_add(want as u64);
  }
  Ok(true)
}

async fn has_committed_batch_after<D: FsExtDriver>(
  file: &File<D>,
  mut off: u64,
  aligned_max: u64,
  ctx: ScanCtx,
  win: usize,
) -> DiskCacheResult<bool> {
  let mut scratch = AlignedBuf::with_zeroed(win);
  while off < aligned_max {
    let want = ((aligned_max - off) as usize).min(win);
    scratch = read_exact_aligned_slice(file, scratch, 0, want, off, ctx.align).await?;
    let chunk = &scratch.as_slice()[..want];
    let mut step = 0_usize;
    while step + BATCH_HDR_LEN <= want {
      if let Some(hdr) = decode_batch_hdr(&chunk[step..step + BATCH_HDR_LEN])
        && u32::from(hdr.region_id.get()) == ctx.region_id
        && hdr.epoch.get() == ctx.epoch
      {
        return Ok(true);
      }
      step += ctx.align;
    }
    off = off.saturating_add(want as u64);
  }
  Ok(false)
}

async fn truncate_tail<D: FsExtDriver>(
  file: &File<D>,
  off: u64,
  last_batch_crc: u32,
  peak_bytes: usize,
  mode: RecoverMode,
  corrupted: bool,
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
    corrupted,
  })
}

fn verify_and_index_batch<D: FsExtDriver>(
  batch: &[u8],
  hdr: &BatchHdr,
  batch_off: u64,
  ctx: ScanCtx,
  pending_ops: &mut Vec<PendingOp>,
  state: &mut CacheState<D>,
) -> bool {
  pending_ops.clear();
  let plen = hdr.payload_len.get() as usize;
  let Some(payload) = batch.get(BATCH_HDR_LEN..BATCH_HDR_LEN + plen) else {
    return false;
  };
  let mut acc = crc32(&batch[..BATCH_HDR_LEN - 8]);
  let mut cursor = 0_usize;
  let mut parsed = 0_u32;

  while cursor < payload.len() {
    let Some(ehdr) = decode_entry_hdr(&payload[cursor..]) else {
      return false;
    };
    if ehdr.region_id() != ctx.region_id || ehdr.epoch() != ctx.epoch {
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
    if !verify_entry_crc(frame, &ehdr) {
      return false;
    }
    acc = crc32_append(acc, ehdr.frame_crc.as_bytes());

    if ehdr.is_tombstone() {
      if ehdr.val_len() != 0 || ehdr.key_len() == 0 {
        return false;
      }
      pending_ops.push((KeyHash::from_bytes(&frame[ENTRY_HDR_LEN..]), None));
    } else {
      if ehdr.key_len() == 0 || ehdr.val_len() == 0 {
        return false;
      }
      let k_end = ENTRY_HDR_LEN + ehdr.key_len() as usize;
      let key = &frame[ENTRY_HDR_LEN..k_end];
      let Some(slot_off) = u32::try_from(batch_off + (BATCH_HDR_LEN + cursor) as u64).ok() else {
        return false;
      };
      let Some(new_slot) = Slot::new(slot_off, flen, ctx.region_id, ctx.epoch) else {
        return false;
      };
      pending_ops.push((KeyHash::from_bytes(key), Some(new_slot)));
    }
    cursor = end;
    parsed = parsed.saturating_add(1);
  }
  if parsed != hdr.entry_cnt.get() || acc != hdr.batch_crc.get() {
    return false;
  }
  for (kh, opt_slot) in pending_ops.drain(..) {
    match opt_slot {
      Some(slot) => state.insert_slot(kh, slot),
      None => {
        state.remove_live(kh);
      }
    }
  }
  true
}

async fn scan_region_into_index<D: FsExtDriver>(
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
      corrupted: true,
    });
  }

  let aligned_max = max_off - (max_off % align_u64);
  let has_unaligned_tail = max_off > aligned_max;
  let win = round_up(ctx.window_byte.max(ctx.align), ctx.align);
  let mut win_buf = AlignedBuf::with_zeroed(win);
  let mut batch_buf: Option<AlignedBuf> = None;
  let mut pending_ops: Vec<PendingOp> = Vec::new();
  let mut peak_bytes = win;
  let mut off = start_off;
  let mut prev_batch_crc = 0_u32;

  while off < aligned_max {
    let avail = ((aligned_max - off) as usize).min(win);
    win_buf = read_exact_aligned_slice(file, win_buf, 0, avail, off, ctx.align).await?;

    if win_buf.as_slice()[..BATCH_HDR_LEN].iter().all(|&b| b == 0) {
      if !win_buf.as_slice()[BATCH_HDR_LEN..avail]
        .iter()
        .all(|&b| b == 0)
      {
        return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, true).await;
      }
      let next_off = off.saturating_add(avail as u64);
      if next_off < aligned_max
        && !verify_trailing_zeroes(file, win_buf, next_off, aligned_max, win, ctx.align).await?
      {
        return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, true).await;
      }
      if has_unaligned_tail {
        return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, false).await;
      }
      return Ok(ScanOut {
        end_off: off,
        last_batch_crc: prev_batch_crc,
        peak_bytes,
        corrupted: false,
      });
    }

    let Some(hdr) = decode_batch_hdr(&win_buf.as_slice()[..BATCH_HDR_LEN]) else {
      let tail_span = (aligned_max - off) as usize;
      let is_torn_tail = ctx.mode == RecoverMode::Safe
        && tail_span <= ctx.max_batch_bytes
        && !has_committed_batch_after(file, off + align_u64, aligned_max, ctx, win).await?;
      return truncate_tail(
        file,
        off,
        prev_batch_crc,
        peak_bytes,
        ctx.mode,
        !is_torn_tail,
      )
      .await;
    };
    if u32::from(hdr.region_id.get()) != ctx.region_id
      || hdr.epoch.get() != ctx.epoch
      || hdr.prev_batch_crc.get() != prev_batch_crc
    {
      return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, true).await;
    }

    let plen = hdr.payload_len.get() as usize;
    let Some(raw_total) = BATCH_HDR_LEN
      .checked_add(plen)
      .and_then(|n| n.checked_add(BATCH_TAIL_LEN))
    else {
      return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, true).await;
    };
    let aligned_len = round_up(raw_total, ctx.align);
    if off.saturating_add(aligned_len as u64) > aligned_max {
      let corrupted = aligned_len > ctx.max_batch_bytes;
      return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, corrupted).await;
    }

    let use_batch_buf = aligned_len > avail;
    if use_batch_buf {
      let mut dst_buf = match batch_buf.take() {
        Some(b) if b.len() >= aligned_len => b,
        _ => AlignedBuf::with_zeroed(aligned_len),
      };
      peak_bytes = peak_bytes.max(win + dst_buf.len());
      dst_buf.as_mut_slice()[..avail].copy_from_slice(&win_buf.as_slice()[..avail]);
      dst_buf = read_exact_aligned_slice(
        file,
        dst_buf,
        avail,
        aligned_len,
        off + avail as u64,
        ctx.align,
      )
      .await?;
      batch_buf = Some(dst_buf);
    }

    let batch = if use_batch_buf {
      let Some(ref b) = batch_buf else {
        return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, true).await;
      };
      &b.as_slice()[..aligned_len]
    } else {
      &win_buf.as_slice()[..aligned_len]
    };

    let tail_slice = &batch[BATCH_HDR_LEN + plen..BATCH_HDR_LEN + plen + BATCH_TAIL_LEN];
    if tail_slice.iter().all(|&b| b == 0) {
      let after_tail = off.saturating_add(aligned_len as u64);
      let is_torn_tail = ctx.mode == RecoverMode::Safe
        && (after_tail >= aligned_max
          || !has_committed_batch_after(file, after_tail, aligned_max, ctx, win).await?);
      return truncate_tail(
        file,
        off,
        prev_batch_crc,
        peak_bytes,
        ctx.mode,
        !is_torn_tail,
      )
      .await;
    }
    if !validate_batch_tail(tail_slice, &hdr)
      || !batch[BATCH_HDR_LEN + plen + BATCH_TAIL_LEN..]
        .iter()
        .all(|&b| b == 0)
      || !verify_and_index_batch(batch, &hdr, off, ctx, &mut pending_ops, state)
    {
      return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, true).await;
    }

    off = off.saturating_add(aligned_len as u64);
    prev_batch_crc = hdr.batch_crc.get();
  }

  if has_unaligned_tail {
    return truncate_tail(file, off, prev_batch_crc, peak_bytes, ctx.mode, false).await;
  }

  Ok(ScanOut {
    end_off: off,
    last_batch_crc: prev_batch_crc,
    peak_bytes,
    corrupted: false,
  })
}

async fn close_open_region_li<D: FsExtDriver>(region_li: &mut [RegionMeta<D>]) {
  for meta in region_li.iter_mut() {
    if let Some(rc_file) = meta.file.take()
      && let Ok(file) = Rc::try_unwrap(rc_file)
    {
      let _ = file.close().await;
    }
  }
}

pub(super) async fn recover_state<D: FsExtDriver>(
  driver: &Rc<D>,
  cfg: &RegionCfg,
  align: usize,
) -> DiskCacheResult<CacheState<D>> {
  let direct_active = cfg.direct;
  let effective_region_byte = cfg.region_byte;
  let dataset_id = cfg.dataset_id.as_ref();
  let mut region_li = Vec::with_capacity(cfg.region_cnt);
  let mut replay_order = Vec::new();
  let mut max_gen = 0_u64;

  if cfg.recover_mode == RecoverMode::None {
    unlink_stale_regions(driver, &cfg.root, cfg.region_cnt).await?;
    for _ in 0..cfg.region_cnt {
      region_li.push(RegionMeta::empty(align as u64));
    }
  } else {
    let mut saw_corrupt_header = false;
    let mut saw_identity_mismatch = false;
    for id in 0..cfg.region_cnt {
      if let Err(err) = unlink_if_exists(driver, &region_tmp_path(&cfg.root, id)).await {
        close_open_region_li(&mut region_li).await;
        return Err(err);
      }
      let path = region_path(&cfg.root, id);
      let outcome = match open_and_read_epoch(
        driver,
        OpenEpochReq {
          path: &path,
          region_id: id as u32,
          align,
          region_byte: effective_region_byte,
          direct: direct_active,
          dataset_id,
        },
      )
      .await
      {
        Ok(outcome) => outcome,
        Err(err) => {
          close_open_region_li(&mut region_li).await;
          return Err(err);
        }
      };
      match outcome {
        OpenEpochOutcome::Missing => {
          region_li.push(RegionMeta::empty(align as u64));
        }
        OpenEpochOutcome::Valid { epoch, file } => {
          if epoch > max_gen {
            max_gen = epoch;
          }
          if epoch > 0 {
            replay_order.push((epoch, id));
          }
          region_li.push(RegionMeta {
            epoch,
            file: Some(file),
            ..RegionMeta::empty(align as u64)
          });
        }
        OpenEpochOutcome::CorruptHeader { file } => {
          let close_res = file.close().await;
          if cfg.recover_mode == RecoverMode::Strict {
            close_open_region_li(&mut region_li).await;
            if let Err(io_err) = close_res {
              return Err(map_io(io_err));
            }
            return Err(DiskCacheErr::Corrupt);
          }
          saw_corrupt_header = true;
          region_li.push(RegionMeta::empty(align as u64));
        }
        OpenEpochOutcome::IdentityMismatch { file } => {
          let close_res = file.close().await;
          if cfg.recover_mode == RecoverMode::Strict {
            close_open_region_li(&mut region_li).await;
            if let Err(io_err) = close_res {
              return Err(map_io(io_err));
            }
            return Err(DiskCacheErr::Corrupt);
          }
          saw_identity_mismatch = true;
          region_li.push(RegionMeta::empty(align as u64));
        }
      }
    }

    if saw_identity_mismatch || (saw_corrupt_header && dataset_id.is_some()) {
      close_open_region_li(&mut region_li).await;
      replay_order.clear();
      max_gen = 0;
      for meta in &mut region_li {
        *meta = RegionMeta::empty(align as u64);
      }
      unlink_stale_regions(driver, &cfg.root, cfg.region_cnt).await?;
    }
  }

  replay_order.sort_by_key(|&(epoch, id)| (epoch, id));
  let max_batch_bytes = round_up(
    cfg
      .write_buf_byte
      .max(BATCH_HDR_LEN + MAX_FRAME_LEN + BATCH_TAIL_LEN),
    align,
  );
  let Some(next_gen) = max_gen.checked_add(1) else {
    close_open_region_li(&mut region_li).await;
    return Err(DiskCacheErr::InvalidCfg);
  };
  let mut state = CacheState {
    region_li,
    index: SlotTable::default(),
    active_id: 0,
    next_gen,
    total_live_bytes: 0,
    total_live_entries: 0,
    evicted_region_cnt: 0,
    evicted_entry_cnt: 0,
    reinserted_entry_cnt: 0,
    reinserted_bytes: 0,
    recover_corrupt_region_cnt: 0,
    last_recover_peak_bytes: 0,
    stage_base_off: align as u64,
    stage_buf: Vec::new(),
    stage_entry_cnt: 0,
    dirty_stage: false,
    flushing_stage: false,
    reclaiming: false,
    active_tainted: false,
    inflight_direct: Vec::new(),
    reinsert_inflight: Vec::new(),
    unconfirmed_direct: Vec::new(),
    pending_tombstones: VecDeque::new(),
    direct_active,
  };
  let mut scan_ctx = ScanCtx {
    region_id: 0,
    epoch: 0,
    region_byte: effective_region_byte,
    window_byte: cfg.recover_window_byte.max(align),
    max_batch_bytes,
    mode: cfg.recover_mode,
    align,
  };
  let align_u64 = u64::try_from(align).map_err(|_| DiskCacheErr::InvalidCfg)?;
  // Once any older region lacks a valid ACIX tail index and falls back to scanning its `.acache`,
  // every newer region must also scan its `.acache` so tombstones in newer regions are not skipped.
  let mut saw_unsealed_earlier = false;
  for &(epoch, id) in &replay_order {
    if let Some(file) = state.region_li[id].file.clone() {
      let mut tail_load = match load_tail_index_file(
        driver,
        &cfg.root,
        id,
        epoch,
        align_u64,
        effective_region_byte,
      )
      .await
      {
        Ok(load) => load,
        Err(err) => {
          drop(file);
          close_open_region_li(&mut state.region_li).await;
          return Err(err);
        }
      };
      if let TailIndexLoad::Valid(ref decoded) = tail_load {
        let stat = match file.stat().await {
          Ok(stat) => stat,
          Err(err) => {
            drop(file);
            close_open_region_li(&mut state.region_li).await;
            return Err(map_io(err));
          }
        };
        if stat.size < decoded.write_off {
          if cfg.recover_mode == RecoverMode::Strict {
            drop(file);
            close_open_region_li(&mut state.region_li).await;
            return Err(DiskCacheErr::Corrupt);
          }
          tail_load = TailIndexLoad::Corrupt;
        }
      }
      match tail_load {
        TailIndexLoad::Valid(decoded)
          if cfg.recover_mode == RecoverMode::Safe && !saw_unsealed_earlier =>
        {
          for (kh, slot) in decoded.records {
            state.insert_slot(kh, slot);
          }
          state.region_li[id].write_off = decoded.write_off;
          state.region_li[id].last_batch_crc = decoded.last_batch_crc;
          state.region_li[id].tail_index_written = true;
          state.region_li[id].tail_index_dirty = false;
          state.active_id = id;
          continue;
        }
        TailIndexLoad::Corrupt if cfg.recover_mode == RecoverMode::Strict => {
          drop(file);
          close_open_region_li(&mut state.region_li).await;
          return Err(DiskCacheErr::Corrupt);
        }
        TailIndexLoad::Corrupt => {
          saw_unsealed_earlier = true;
          state.region_li[id].tail_index_dirty = true;
          if let Err(err) = unlink_if_exists(driver, &tail_index_path(&cfg.root, id)).await {
            drop(file);
            close_open_region_li(&mut state.region_li).await;
            return Err(err);
          }
        }
        TailIndexLoad::Missing => {
          saw_unsealed_earlier = true;
          state.region_li[id].tail_index_dirty = true;
        }
        TailIndexLoad::Valid(_) => {}
      }

      scan_ctx.region_id = u32::try_from(id).map_err(|_| DiskCacheErr::InvalidCfg)?;
      scan_ctx.epoch = epoch;
      // Under Safe mode, scan_region_into_index truncates/quarantines corrupt regions
      // and only propagates device-level I/O errors.
      let out = match scan_region_into_index(&file, scan_ctx, &mut state).await {
        Ok(out) => out,
        Err(err) => {
          drop(file);
          close_open_region_li(&mut state.region_li).await;
          return Err(err);
        }
      };
      if let TailIndexLoad::Valid(decoded) = tail_load {
        if out.end_off != decoded.write_off || out.last_batch_crc != decoded.last_batch_crc {
          if cfg.recover_mode == RecoverMode::Strict {
            drop(file);
            close_open_region_li(&mut state.region_li).await;
            return Err(DiskCacheErr::Corrupt);
          }
          if let Err(err) = unlink_if_exists(driver, &tail_index_path(&cfg.root, id)).await {
            drop(file);
            close_open_region_li(&mut state.region_li).await;
            return Err(err);
          }
          state.region_li[id].tail_index_written = false;
          state.region_li[id].tail_index_dirty = true;
        } else {
          state.region_li[id].tail_index_written = true;
          state.region_li[id].tail_index_dirty = false;
        }
      }
      state.last_recover_peak_bytes = state.last_recover_peak_bytes.max(out.peak_bytes);
      state.region_li[id].write_off = out.end_off;
      state.region_li[id].last_batch_crc = out.last_batch_crc;
      if out.corrupted {
        state.region_li[id].recover_quarantined = true;
        state.recover_corrupt_region_cnt = state.recover_corrupt_region_cnt.saturating_add(1);
      }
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
        dataset_id,
      },
    )
    .await?;
    state.region_li[0] = RegionMeta {
      epoch: 1,
      file: Some(Rc::new(file)),
      ..RegionMeta::empty(align as u64)
    };
    state.active_id = 0;
    state.next_gen = 2;
    state.stage_base_off = align as u64;
  } else {
    state.stage_base_off = state.region_li[state.active_id].write_off;
  }
  Ok(state)
}
