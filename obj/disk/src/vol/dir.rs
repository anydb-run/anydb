//! Preallocated segment-file directory volume backend (`DirSegVol`).

use std::{
  cell::{Cell, RefCell},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{VolErr, VolKind, VolResult, VolStore};
use hio::{
  ErrorKind,
  fs::{create_dir_all, metadata, open_opt, read_dir, remove_file, sync_dir},
};
use hio_buf::ALIGN_4K;
use ihash::HashMap;

use crate::vol::map_vol_io;

/// Default uniform segment size for `DirSegVol` (4 MiB).
pub const DEFAULT_DIR_SEG_BYTES: u64 = 4 * 1024 * 1024;
/// Default initial logical capacity when opening an empty directory volume (64 MiB).
pub const DEFAULT_DIR_INIT_BYTES: u64 = 64 * 1024 * 1024;

/// Flush observability counters for [`DirSegVol`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DirFlushStats {
  /// Number of `flush()` calls invoked.
  pub flush_cnt: u64,
  /// Number of segment `sync_data()` calls issued during `flush()`.
  pub sync_data_cnt: u64,
  /// Number of `sync_dir()` calls issued during `flush()`.
  pub sync_dir_cnt: u64,
  /// Number of `read_dir()` calls issued during `flush()` (always `0`).
  pub read_dir_cnt: u64,
}

#[derive(Default)]
struct DirtyState {
  write_seq: u64,
  seg_map: HashMap<u64, u64>,
  dir_dirty_seq: Option<u64>,
}

/// Directory-backed volume composed of sparse/preallocated fixed-stride `seg_XXXXXX.dat` files.
pub struct DirSegVol {
  dir: PathBuf,
  align: u32,
  seg_bytes: u64,
  cap: Cell<u64>,
  dirty: RefCell<DirtyState>,
  flush_cnt: Cell<u64>,
  sync_data_cnt: Cell<u64>,
  sync_dir_cnt: Cell<u64>,
}

impl DirSegVol {
  /// Opens or creates a directory segment volume at `dir`.
  pub async fn open(
    dir: impl AsRef<Path>,
    align: u32,
    seg_bytes: u64,
    min_cap_bytes: u64,
  ) -> VolResult<Self> {
    let align = if align == 0 || !align.is_power_of_two() {
      ALIGN_4K as u32
    } else {
      align
    };
    let align_u64 = u64::from(align);
    if seg_bytes == 0 || !seg_bytes.is_multiple_of(align_u64) {
      return Err(VolErr::Unaligned {
        offset: seg_bytes,
        align,
      });
    }
    if min_cap_bytes < align_u64.saturating_mul(2) || !min_cap_bytes.is_multiple_of(align_u64) {
      return Err(VolErr::Unaligned {
        offset: min_cap_bytes,
        align,
      });
    }

    let dir_path = dir.as_ref().to_path_buf();
    create_dir_all(&dir_path).await.map_err(map_vol_io)?;

    let scanned = scan_max_seg_cap_async(&dir_path, seg_bytes).await?;
    let init_cap = scanned.max(min_cap_bytes);
    Ok(Self {
      dir: dir_path,
      align,
      seg_bytes,
      cap: Cell::new(init_cap),
      dirty: RefCell::new(DirtyState::default()),
      flush_cnt: Cell::new(0),
      sync_data_cnt: Cell::new(0),
      sync_dir_cnt: Cell::new(0),
    })
  }

  /// Path to the backing segment directory.
  #[must_use]
  pub fn dir(&self) -> &Path {
    &self.dir
  }

  /// Uniform segment stride in bytes.
  #[must_use]
  pub const fn seg_bytes(&self) -> u64 {
    self.seg_bytes
  }

  /// Returns flush observability counters recorded on this volume handle.
  #[must_use]
  pub fn flush_stats(&self) -> DirFlushStats {
    DirFlushStats {
      flush_cnt: self.flush_cnt.get(),
      sync_data_cnt: self.sync_data_cnt.get(),
      sync_dir_cnt: self.sync_dir_cnt.get(),
      read_dir_cnt: 0,
    }
  }

  /// Returns the number of segment files currently marked dirty on this core.
  #[must_use]
  pub fn dirty_seg_cnt(&self) -> usize {
    self.dirty.borrow().seg_map.len()
  }

  /// Returns `true` when directory entry creation/removal still needs `sync_dir()`.
  #[must_use]
  pub fn is_dir_dirty(&self) -> bool {
    self.dirty.borrow().dir_dirty_seq.is_some()
  }

  fn mark_seg_dirty(&self, seg_idx: u64) -> u64 {
    let mut st = self.dirty.borrow_mut();
    st.write_seq = st.write_seq.saturating_add(1);
    let seq = st.write_seq;
    st.seg_map.insert(seg_idx, seq);
    seq
  }

  fn mark_dir_dirty(&self) -> u64 {
    let mut st = self.dirty.borrow_mut();
    st.write_seq = st.write_seq.saturating_add(1);
    let seq = st.write_seq;
    st.dir_dirty_seq = Some(seq);
    seq
  }

  fn mark_seg_removed(&self, seg_idx: u64) {
    let mut st = self.dirty.borrow_mut();
    st.seg_map.remove(&seg_idx);
    st.write_seq = st.write_seq.saturating_add(1);
    let seq = st.write_seq;
    st.dir_dirty_seq = Some(seq);
  }

  /// Preallocates/extends segment coverage up to `new_cap` (used to test online expansion).
  pub async fn grow_to(&self, new_cap: u64) -> VolResult<()> {
    let align_u64 = u64::from(self.align);
    if !new_cap.is_multiple_of(align_u64) || new_cap < self.cap.get() {
      return Err(VolErr::Unaligned {
        offset: new_cap,
        align: self.align,
      });
    }
    let last_off = new_cap.saturating_sub(1);
    let last_idx = last_off / self.seg_bytes;
    let needed_len = (last_off % self.seg_bytes) + 1;
    let seg_path = seg_file_path(&self.dir, last_idx);
    let f = open_opt()
      .read(true)
      .write(true)
      .create(true)
      .open(&seg_path)
      .await
      .map_err(map_vol_io)?;
    f.preallocate(needed_len.min(self.seg_bytes))
      .await
      .map_err(map_vol_io)?;
    f.sync_data().await.map_err(map_vol_io)?;
    f.close().await.map_err(map_vol_io)?;
    sync_dir(&self.dir).await.map_err(map_vol_io)?;
    Ok(())
  }

  /// Shrinks logical capacity to `target_bytes` and removes unreferenced tail segment files.
  pub async fn shrink_capacity(&self, target_bytes: u64) -> VolResult<()> {
    let align_u64 = u64::from(self.align);
    if !target_bytes.is_multiple_of(align_u64) || target_bytes < align_u64.saturating_mul(2) {
      return Err(VolErr::Unaligned {
        offset: target_bytes,
        align: self.align,
      });
    }
    let old_cap = self.cap.get();
    if target_bytes >= old_cap {
      return Ok(());
    }
    let keep_segs = target_bytes.div_ceil(self.seg_bytes);
    let max_segs = old_cap.div_ceil(self.seg_bytes);
    let seq_before = self.dirty.borrow().write_seq;
    for idx in keep_segs..max_segs {
      let path = seg_file_path(&self.dir, idx);
      match remove_file(&path).await {
        Ok(()) => {
          self.dirty.borrow_mut().seg_map.remove(&idx);
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
          self.dirty.borrow_mut().seg_map.remove(&idx);
        }
        Err(e) => return Err(map_vol_io(e)),
      }
    }
    let rem = target_bytes % self.seg_bytes;
    if rem != 0 && keep_segs > 0 {
      let last_idx = keep_segs - 1;
      let last_path = seg_file_path(&self.dir, last_idx);
      match open_opt().read(true).write(true).open(&last_path).await {
        Ok(f) => {
          let len_res = f.set_len(rem).await;
          let sync_res = if len_res.is_ok() {
            f.sync_data().await
          } else {
            Ok(())
          };
          let close_res = f.close().await;
          len_res.map_err(map_vol_io)?;
          sync_res.map_err(map_vol_io)?;
          close_res.map_err(map_vol_io)?;
          let mut st = self.dirty.borrow_mut();
          if let Some(&cur_seq) = st.seg_map.get(&last_idx)
            && cur_seq <= seq_before
          {
            st.seg_map.remove(&last_idx);
          }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(map_vol_io(e)),
      }
    }
    sync_dir(&self.dir).await.map_err(map_vol_io)?;
    {
      let mut st = self.dirty.borrow_mut();
      if let Some(cur_dir_seq) = st.dir_dirty_seq
        && cur_dir_seq <= seq_before
      {
        st.dir_dirty_seq = None;
      }
    }
    self.cap.set(target_bytes);
    Ok(())
  }

  fn validate_range(&self, offset: u64, len: u64) -> VolResult<()> {
    let align_u64 = u64::from(self.align);
    if !offset.is_multiple_of(align_u64) {
      return Err(VolErr::Unaligned {
        offset,
        align: self.align,
      });
    }
    if !len.is_multiple_of(align_u64) {
      return Err(VolErr::Unaligned {
        offset: len,
        align: self.align,
      });
    }
    let end = offset.checked_add(len).ok_or(VolErr::OutOfBounds {
      end: u64::MAX,
      capacity: self.cap.get(),
    })?;
    if end > self.cap.get() {
      return Err(VolErr::OutOfBounds {
        end,
        capacity: self.cap.get(),
      });
    }
    Ok(())
  }
}

impl VolStore for DirSegVol {
  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.validate_range(offset, buf.len() as u64)?;
    if buf.is_empty() {
      return Ok(0);
    }

    let mut done = 0usize;
    let total = buf.len();
    while done < total {
      let cur_off = offset + done as u64;
      let seg_idx = cur_off / self.seg_bytes;
      let local_off = cur_off % self.seg_bytes;
      let take = ((self.seg_bytes - local_off) as usize).min(total - done);
      let path = seg_file_path(&self.dir, seg_idx);
      let file = match open_opt().read(true).open(&path).await {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => {
          buf[done..done + take].fill(0);
          done += take;
          continue;
        }
        Err(e) => return Err(map_vol_io(e)),
      };
      let st = match file.stat().await {
        Ok(st) => st,
        Err(e) => {
          let _ = file.close().await;
          return Err(map_vol_io(e));
        }
      };
      if local_off >= st.size {
        file.close().await.map_err(map_vol_io)?;
        buf[done..done + take].fill(0);
        done += take;
        continue;
      }
      let avail = ((st.size - local_off) as usize).min(take);
      let tmp = vec![0u8; avail];
      let (res, filled) = file.read_exact_at(tmp, local_off).await;
      let close_res = file.close().await;
      res.map_err(map_vol_io)?;
      close_res.map_err(map_vol_io)?;
      buf[done..done + avail].copy_from_slice(&filled);
      if avail < take {
        buf[done + avail..done + take].fill(0);
      }
      done += take;
    }
    Ok(done)
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.validate_range(offset, data.len() as u64)?;
    if data.is_empty() {
      return Ok(0);
    }

    let mut done = 0usize;
    let total = data.len();
    while done < total {
      let cur_off = offset + done as u64;
      let seg_idx = cur_off / self.seg_bytes;
      let local_off = cur_off % self.seg_bytes;
      let take = ((self.seg_bytes - local_off) as usize).min(total - done);
      let path = seg_file_path(&self.dir, seg_idx);
      let (file, created) = match open_opt().read(true).write(true).open(&path).await {
        Ok(f) => (f, false),
        Err(e) if e.kind() == ErrorKind::NotFound => {
          let f = open_opt()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)
            .await
            .map_err(map_vol_io)?;
          (f, true)
        }
        Err(e) => return Err(map_vol_io(e)),
      };
      if created {
        self.mark_dir_dirty();
      }
      self.mark_seg_dirty(seg_idx);
      let target_file_len = (local_off + take as u64).min(self.seg_bytes);
      if let Err(e) = file.preallocate(target_file_len).await {
        let _ = file.close().await;
        return Err(map_vol_io(e));
      }

      let own = data[done..done + take].to_vec();
      let (res, _) = file.write_all_at(own, local_off).await;
      let close_res = file.close().await;
      res.map_err(map_vol_io)?;
      close_res.map_err(map_vol_io)?;
      self.mark_seg_dirty(seg_idx);
      done += take;
    }
    Ok(done)
  }

  async fn flush(&self) -> VolResult<()> {
    self.flush_cnt.set(self.flush_cnt.get().saturating_add(1));
    let (watermark, todo_li, need_dir_sync) = {
      let st = self.dirty.borrow();
      let watermark = st.write_seq;
      let todo_li: Vec<(u64, u64)> = st
        .seg_map
        .iter()
        .filter(|(_, seq)| **seq <= watermark)
        .map(|(&idx, &seq)| (idx, seq))
        .collect();
      let need_dir = st.dir_dirty_seq.is_some_and(|s| s <= watermark);
      (watermark, todo_li, need_dir)
    };
    if todo_li.is_empty() && !need_dir_sync {
      return Ok(());
    }

    for (seg_idx, snap_seq) in todo_li {
      if !self.dirty.borrow().seg_map.contains_key(&seg_idx) {
        continue;
      }
      let path = seg_file_path(&self.dir, seg_idx);
      let file = match open_opt().read(true).write(true).open(&path).await {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => {
          if !self.dirty.borrow().seg_map.contains_key(&seg_idx) {
            continue;
          }
          return Err(map_vol_io(e));
        }
        Err(e) => return Err(map_vol_io(e)),
      };
      let sync_res = file.sync_data().await;
      let close_res = file.close().await;
      if sync_res.is_ok() {
        self
          .sync_data_cnt
          .set(self.sync_data_cnt.get().saturating_add(1));
      }
      sync_res.map_err(map_vol_io)?;
      close_res.map_err(map_vol_io)?;

      let mut st = self.dirty.borrow_mut();
      if let Some(&cur_seq) = st.seg_map.get(&seg_idx)
        && cur_seq <= snap_seq
      {
        st.seg_map.remove(&seg_idx);
      }
    }

    if need_dir_sync {
      sync_dir(&self.dir).await.map_err(map_vol_io)?;
      self
        .sync_dir_cnt
        .set(self.sync_dir_cnt.get().saturating_add(1));
      let mut st = self.dirty.borrow_mut();
      if let Some(cur_dir_seq) = st.dir_dirty_seq
        && cur_dir_seq <= watermark
      {
        st.dir_dirty_seq = None;
      }
    }
    Ok(())
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.validate_range(offset, len)?;
    if len == 0 {
      return Ok(());
    }

    let mut done = 0u64;
    while done < len {
      let cur_off = offset + done;
      let seg_idx = cur_off / self.seg_bytes;
      let local_off = cur_off % self.seg_bytes;
      let take = (self.seg_bytes - local_off).min(len - done);
      let path = seg_file_path(&self.dir, seg_idx);
      if local_off == 0 && take == self.seg_bytes {
        match remove_file(&path).await {
          Ok(()) => self.mark_seg_removed(seg_idx),
          Err(e) if e.kind() == ErrorKind::NotFound => {
            self.dirty.borrow_mut().seg_map.remove(&seg_idx);
          }
          Err(e) => return Err(map_vol_io(e)),
        }
        done += take;
        continue;
      }

      let file = match open_opt().read(true).write(true).open(&path).await {
        Ok(f) => f,
        Err(e) if e.kind() == ErrorKind::NotFound => {
          done += take;
          continue;
        }
        Err(e) => return Err(map_vol_io(e)),
      };
      self.mark_seg_dirty(seg_idx);
      let discard_res = file.discard_range(local_off, take).await;
      match discard_res {
        Ok(()) => {
          file.close().await.map_err(map_vol_io)?;
        }
        Err(e) if e.kind() == ErrorKind::Unsupported => {
          let zeros = vec![0u8; take as usize];
          let (w_res, _) = file.write_all_at(zeros, local_off).await;
          let close_res = file.close().await;
          w_res.map_err(map_vol_io)?;
          close_res.map_err(map_vol_io)?;
        }
        Err(e) => {
          let _ = file.close().await;
          return Err(map_vol_io(e));
        }
      }
      self.mark_seg_dirty(seg_idx);
      done += take;
    }
    Ok(())
  }

  fn capacity_byte(&self) -> u64 {
    self.cap.get()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    let scanned = scan_max_seg_cap_async(&self.dir, self.seg_bytes).await?;
    let updated = self.cap.get().max(scanned);
    self.cap.set(updated);
    Ok(updated)
  }

  fn align_byte(&self) -> u32 {
    self.align
  }

  fn vol_kind(&self) -> VolKind {
    VolKind::DirSeg
  }
}

impl DirSegVol {
  /// Resolves a contiguous byte span `[offset, offset + len)` to a single segment file path
  /// and byte offset within that file, returning `None` for empty or multi-segment spans.
  #[must_use]
  pub fn resolve_file_span(&self, offset: u64, len: u64) -> Option<(PathBuf, u64)> {
    if len == 0 {
      return None;
    }
    let end = offset.checked_add(len)?;
    let seg_idx = offset / self.seg_bytes;
    let end_seg_idx = (end - 1) / self.seg_bytes;
    if seg_idx != end_seg_idx {
      return None;
    }
    Some((seg_file_path(&self.dir, seg_idx), offset % self.seg_bytes))
  }
}

fn seg_file_path(dir: &Path, idx: u64) -> PathBuf {
  dir.join(format!("seg_{idx:06}.dat"))
}

fn parse_seg_name(name: &str) -> Option<u64> {
  let rest = name.strip_prefix("seg_")?.strip_suffix(".dat")?;
  rest.parse::<u64>().ok()
}

async fn scan_max_seg_cap_async(dir: &Path, seg_bytes: u64) -> VolResult<u64> {
  let entries = read_dir(dir).await.map_err(map_vol_io)?;
  let mut top1: Option<u64> = None;
  let mut top2: Option<u64> = None;
  for entry in entries {
    if entry.is_dir {
      continue;
    }
    if let Some(name) = entry.name_str()
      && let Some(idx) = parse_seg_name(name)
    {
      match top1 {
        None => top1 = Some(idx),
        Some(m1) if idx > m1 => {
          top2 = Some(m1);
          top1 = Some(idx);
        }
        Some(m1) if idx < m1 && top2.is_none_or(|m2| idx > m2) => {
          top2 = Some(idx);
        }
        _ => {}
      }
    }
  }
  let mut max_end = 0u64;
  for idx in [top1, top2].into_iter().flatten() {
    let path = seg_file_path(dir, idx);
    match metadata(&path).await {
      Ok(st) => {
        let end = idx.saturating_mul(seg_bytes).saturating_add(st.size);
        max_end = max_end.max(end);
      }
      Err(e) if e.kind() == ErrorKind::NotFound => {}
      Err(e) => return Err(map_vol_io(e)),
    }
  }
  Ok(max_end)
}
