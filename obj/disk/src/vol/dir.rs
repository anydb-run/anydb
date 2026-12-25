//! Preallocated segment-file directory volume backend (`DirSegVol`).

use std::{
  cell::{Cell, RefCell},
  mem::take,
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_obj::{VolErr, VolKind, VolResult, VolStore};
use hio::{
  ErrorKind,
  fs::{File, create_dir_all, metadata, open_opt, read_dir, remove_file, sync_dir},
};
use hio_buf::{ALIGN_4K, Slice};
use ihash::HashMap;

use crate::vol::{CachedSeg, FdCache, map_vol_io};

/// Default uniform segment size for `DirSegVol` (4 MiB).
pub const DEFAULT_DIR_SEG_BYTES: u64 = 4 * 1024 * 1024;
/// Default initial logical capacity when opening an empty directory volume (64 MiB).
pub const DEFAULT_DIR_INIT_BYTES: u64 = 64 * 1024 * 1024;
/// Maximum number of open segment file descriptors retained by [`DirSegVol`].
pub const DEFAULT_FD_CACHE_CAP: usize = 64;
const SCRATCH_RETAIN_BYTES: usize = 1024 * 1024;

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
  fd_cache: RefCell<FdCache>,
  read_scratch: RefCell<Vec<u8>>,
  write_scratch: RefCell<Vec<u8>>,
  open_cnt: Cell<u64>,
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
      fd_cache: RefCell::new(FdCache::default()),
      read_scratch: RefCell::new(Vec::new()),
      write_scratch: RefCell::new(Vec::new()),
      open_cnt: Cell::new(0),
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

  /// Returns total `open()` calls issued against segment files since opening this volume.
  #[must_use]
  pub fn file_open_cnt(&self) -> u64 {
    self.open_cnt.get()
  }

  /// Returns number of segment file descriptors currently cached open in this volume.
  #[must_use]
  pub fn cached_fd_cnt(&self) -> usize {
    self.fd_cache.borrow().entries.len()
  }

  /// Returns `true` when directory entry creation/removal still needs `sync_dir()`.
  #[must_use]
  pub fn is_dir_dirty(&self) -> bool {
    self.dirty.borrow().dir_dirty_seq.is_some()
  }

  async fn close_evicted(&self, files: Vec<Rc<File>>) {
    for rc in files {
      if let Ok(file) = Rc::try_unwrap(rc) {
        let _ = file.close().await;
      }
    }
  }

  async fn evict_seg_fd(&self, seg_idx: u64) -> VolResult<()> {
    let taken = self.fd_cache.borrow_mut().take(seg_idx);
    if let Some(rc) = taken
      && let Ok(file) = Rc::try_unwrap(rc)
    {
      file.close().await.map_err(map_vol_io)?;
    }
    Ok(())
  }

  async fn acquire_seg_for_read(&self, seg_idx: u64) -> VolResult<Option<(Rc<File>, u64)>> {
    if let Some(hit) = self.fd_cache.borrow_mut().get(seg_idx, false) {
      return Ok(Some(hit));
    }
    let path = seg_file_path(&self.dir, seg_idx);
    let (file, writable) = match open_opt().read(true).write(true).open(&path).await {
      Ok(f) => (f, true),
      Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
      Err(e) if e.kind() == ErrorKind::PermissionDenied => {
        match open_opt().read(true).open(&path).await {
          Ok(f) => (f, false),
          Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
          Err(err) => return Err(map_vol_io(err)),
        }
      }
      Err(e) => return Err(map_vol_io(e)),
    };
    self.open_cnt.set(self.open_cnt.get().saturating_add(1));
    let st = match file.stat().await {
      Ok(st) => st,
      Err(e) => {
        let _ = file.close().await;
        return Err(map_vol_io(e));
      }
    };
    let rc = Rc::new(file);
    let evicted = self.fd_cache.borrow_mut().insert(
      seg_idx,
      CachedSeg {
        file: Rc::clone(&rc),
        writable,
        size_hint: st.size,
      },
      DEFAULT_FD_CACHE_CAP,
    );
    self.close_evicted(evicted).await;
    Ok(Some((rc, st.size)))
  }

  async fn acquire_seg_for_write(&self, seg_idx: u64) -> VolResult<(Rc<File>, u64, bool)> {
    if let Some((file, size_hint)) = self.fd_cache.borrow_mut().get(seg_idx, true) {
      return Ok((file, size_hint, false));
    }
    self.evict_seg_fd(seg_idx).await?;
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
    self.open_cnt.set(self.open_cnt.get().saturating_add(1));
    let size_hint = if created {
      0
    } else {
      match file.stat().await {
        Ok(st) => st.size,
        Err(e) => {
          let _ = file.close().await;
          return Err(map_vol_io(e));
        }
      }
    };
    let rc = Rc::new(file);
    let evicted = self.fd_cache.borrow_mut().insert(
      seg_idx,
      CachedSeg {
        file: Rc::clone(&rc),
        writable: true,
        size_hint,
      },
      DEFAULT_FD_CACHE_CAP,
    );
    self.close_evicted(evicted).await;
    Ok((rc, size_hint, created))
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
    self.evict_seg_fd(last_idx).await?;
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
      self.evict_seg_fd(idx).await?;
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
      self.evict_seg_fd(last_idx).await?;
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
      let take_len = ((self.seg_bytes - local_off) as usize).min(total - done);
      let Some((file, mut known_size)) = self.acquire_seg_for_read(seg_idx).await? else {
        buf[done..done + take_len].fill(0);
        done += take_len;
        continue;
      };
      if local_off.saturating_add(take_len as u64) > known_size {
        let st = file.stat().await.map_err(map_vol_io)?;
        known_size = st.size;
        self
          .fd_cache
          .borrow_mut()
          .set_size_hint(seg_idx, known_size);
      }
      if local_off >= known_size {
        buf[done..done + take_len].fill(0);
        done += take_len;
        continue;
      }
      let avail = ((known_size - local_off) as usize).min(take_len);
      let mut scratch = take(&mut *self.read_scratch.borrow_mut());
      scratch.resize(avail, 0);
      let view = match Slice::new_mut_keep(scratch, 0, avail) {
        Ok(v) => v,
        Err((e, buf_back)) => {
          if buf_back.capacity() <= SCRATCH_RETAIN_BYTES {
            *self.read_scratch.borrow_mut() = buf_back;
          }
          return Err(VolErr::Backend(Box::from(e.to_string())));
        }
      };
      let (res, filled_view) = file.read_exact_at(view, local_off).await;
      let filled = filled_view.into_inner();
      let read_res = match res {
        Ok(()) => Ok((avail, filled)),
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
          let st = file.stat().await.map_err(map_vol_io)?;
          self.fd_cache.borrow_mut().set_size_hint(seg_idx, st.size);
          if local_off >= st.size {
            Ok((0, filled))
          } else {
            let short_avail = ((st.size - local_off) as usize).min(take_len);
            let mut retry_buf = filled;
            retry_buf.resize(short_avail, 0);
            let retry_view = match Slice::new_mut_keep(retry_buf, 0, short_avail) {
              Ok(v) => v,
              Err((err, buf_back)) => {
                if buf_back.capacity() <= SCRATCH_RETAIN_BYTES {
                  *self.read_scratch.borrow_mut() = buf_back;
                }
                return Err(VolErr::Backend(Box::from(err.to_string())));
              }
            };
            let (r2, f2) = file.read_exact_at(retry_view, local_off).await;
            let f2_buf = f2.into_inner();
            r2.map_err(map_vol_io)?;
            Ok((short_avail, f2_buf))
          }
        }
        Err(e) => {
          if filled.capacity() <= SCRATCH_RETAIN_BYTES {
            *self.read_scratch.borrow_mut() = filled;
          }
          Err(map_vol_io(e))
        }
      };
      match read_res {
        Ok((got, filled_buf)) => {
          buf[done..done + got].copy_from_slice(&filled_buf[..got]);
          if got < take_len {
            buf[done + got..done + take_len].fill(0);
          }
          if filled_buf.capacity() <= SCRATCH_RETAIN_BYTES {
            *self.read_scratch.borrow_mut() = filled_buf;
          }
        }
        Err(err) => return Err(err),
      }
      done += take_len;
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
      let take_len = ((self.seg_bytes - local_off) as usize).min(total - done);
      let (file, size_hint, created) = self.acquire_seg_for_write(seg_idx).await?;
      if created {
        self.mark_dir_dirty();
      }
      self.mark_seg_dirty(seg_idx);
      let target_file_len = (local_off + take_len as u64).min(self.seg_bytes);
      if target_file_len > size_hint {
        file
          .preallocate(target_file_len)
          .await
          .map_err(map_vol_io)?;
        self
          .fd_cache
          .borrow_mut()
          .update_size_hint(seg_idx, target_file_len);
      }

      let mut own = take(&mut *self.write_scratch.borrow_mut());
      own.clear();
      own.extend_from_slice(&data[done..done + take_len]);
      let (res, ret_buf) = file.write_all_at(own, local_off).await;
      if ret_buf.capacity() <= SCRATCH_RETAIN_BYTES {
        *self.write_scratch.borrow_mut() = ret_buf;
      }
      res.map_err(map_vol_io)?;
      self.mark_seg_dirty(seg_idx);
      done += take_len;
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
      let cached_opt = self.fd_cache.borrow_mut().get(seg_idx, false);
      if let Some((cached, _)) = cached_opt {
        let sync_res = cached.sync_data().await;
        if sync_res.is_ok() {
          self
            .sync_data_cnt
            .set(self.sync_data_cnt.get().saturating_add(1));
        }
        sync_res.map_err(map_vol_io)?;
      } else {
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
      }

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
        self.evict_seg_fd(seg_idx).await?;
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

      self.evict_seg_fd(seg_idx).await?;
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
          const DISCARD_ZERO_CHUNK: usize = 64 * 1024;
          let chunk_len = (take as usize).min(DISCARD_ZERO_CHUNK);
          let mut zeros = vec![0_u8; chunk_len];
          let (mut rem, mut cur_off, mut w_res) = (take, local_off, Ok(()));
          while rem > 0 {
            let step = (rem as usize).min(DISCARD_ZERO_CHUNK);
            zeros.truncate(step);
            let (res, buf) = file.write_all_at(zeros, cur_off).await;
            zeros = buf;
            if let Err(err) = res {
              w_res = Err(err);
              break;
            }
            cur_off += step as u64;
            rem -= step as u64;
          }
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
