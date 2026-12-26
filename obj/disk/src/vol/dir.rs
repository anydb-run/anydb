//! Preallocated segment-file directory volume backend (`DirSegVol`).

use std::{
  cell::{Cell, RefCell},
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_spi_obj::{VolErr, VolKind, VolResult, VolStore};
use hio::{
  ErrorKind, IoResult,
  fs::{File, create_dir_all, remove_file, sync_dir},
};
use hio_buf::{ALIGN_4K, AlignedBuf, io_align};

pub use crate::vol::DirFlushStats;
use crate::vol::{
  AlignedVolStore, CachedSeg, DirCacheMode, DirtyState, FdCache, SegReadScratchReq,
  close_evicted_files, map_vol_io, open_seg_io_with_mode, read_file_aligned_exact,
  read_seg_with_scratch, scan_max_seg_cap_async, seg_file_path, validate_aligned_buf,
  validate_aligned_range, write_file_aligned_all, write_seg_with_scratch, zero_fill_discard_range,
};

/// Default uniform segment size for `DirSegVol` (4 MiB).
pub const DEFAULT_DIR_SEG_BYTES: u64 = 4 * 1024 * 1024;
/// Default initial logical capacity when opening an empty directory volume (64 MiB).
pub const DEFAULT_DIR_INIT_BYTES: u64 = 64 * 1024 * 1024;
/// Maximum number of open segment file descriptors retained by [`DirSegVol`].
pub const DEFAULT_FD_CACHE_CAP: usize = 64;
const SCRATCH_RETAIN_BYTES: usize = 1024 * 1024;

/// Directory-backed volume composed of sparse/preallocated fixed-stride `seg_XXXXXX.dat` files.
pub struct DirSegVol {
  dir: PathBuf,
  align: u32,
  seg_bytes: u64,
  cap: Cell<u64>,
  cache_mode: DirCacheMode,
  direct_io: Cell<bool>,
  dirty: RefCell<DirtyState>,
  fd_cache: RefCell<FdCache>,
  read_scratch: RefCell<Option<AlignedBuf>>,
  write_scratch: RefCell<Option<AlignedBuf>>,
  open_cnt: Cell<u64>,
  flush_cnt: Cell<u64>,
  sync_data_cnt: Cell<u64>,
  sync_dir_cnt: Cell<u64>,
}

impl DirSegVol {
  /// Opens or creates a directory segment volume at `dir` using [`DirCacheMode::DirectPreferred`].
  pub async fn open(
    dir: impl AsRef<Path>,
    align: u32,
    seg_bytes: u64,
    min_cap_bytes: u64,
  ) -> VolResult<Self> {
    Self::open_with_cache_mode(
      dir,
      align,
      seg_bytes,
      min_cap_bytes,
      DirCacheMode::DirectPreferred,
    )
    .await
  }

  /// Opens or creates a directory segment volume at `dir` with an explicit page-cache policy.
  pub async fn open_with_cache_mode(
    dir: impl AsRef<Path>,
    align: u32,
    seg_bytes: u64,
    min_cap_bytes: u64,
    cache_mode: DirCacheMode,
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

    let host_align = io_align();
    let align_ok_for_direct =
      (align as usize) >= host_align && (align as usize).is_multiple_of(host_align);
    if cache_mode == DirCacheMode::StrictDirect && !align_ok_for_direct {
      return Err(VolErr::Unaligned {
        offset: align_u64,
        align: host_align as u32,
      });
    }
    let direct_io = matches!(
      cache_mode,
      DirCacheMode::StrictDirect | DirCacheMode::DirectPreferred
    ) && align_ok_for_direct;

    let dir_path = dir.as_ref().to_path_buf();
    create_dir_all(&dir_path).await.map_err(map_vol_io)?;

    let scanned = scan_max_seg_cap_async(&dir_path, seg_bytes).await?;
    let init_cap = scanned.max(min_cap_bytes);
    Ok(Self {
      dir: dir_path,
      align,
      seg_bytes,
      cap: Cell::new(init_cap),
      cache_mode,
      direct_io: Cell::new(direct_io),
      dirty: RefCell::new(DirtyState::default()),
      fd_cache: RefCell::new(FdCache::default()),
      read_scratch: RefCell::new(None),
      write_scratch: RefCell::new(None),
      open_cnt: Cell::new(0),
      flush_cnt: Cell::new(0),
      sync_data_cnt: Cell::new(0),
      sync_dir_cnt: Cell::new(0),
    })
  }

  /// Configured page-cache bypass policy.
  #[must_use]
  pub const fn cache_mode(&self) -> DirCacheMode {
    self.cache_mode
  }

  /// Returns `true` when segment opens currently use `O_DIRECT`.
  #[must_use]
  pub fn is_direct_io(&self) -> bool {
    self.direct_io.get()
  }

  async fn open_seg_io(&self, path: &Path, write: bool, create: bool) -> IoResult<File> {
    open_seg_io_with_mode(path, write, create, self.cache_mode, &self.direct_io).await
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
    let (file, writable) = match self.open_seg_io(&path, true, false).await {
      Ok(f) => (f, true),
      Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
      Err(e) if e.kind() == ErrorKind::PermissionDenied => {
        match self.open_seg_io(&path, false, false).await {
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
    close_evicted_files(evicted).await;
    Ok(Some((rc, st.size)))
  }

  async fn acquire_seg_for_write(&self, seg_idx: u64) -> VolResult<(Rc<File>, u64, bool)> {
    if let Some((file, size_hint)) = self.fd_cache.borrow_mut().get(seg_idx, true) {
      return Ok((file, size_hint, false));
    }
    self.evict_seg_fd(seg_idx).await?;
    let path = seg_file_path(&self.dir, seg_idx);
    let (file, created) = match self.open_seg_io(&path, true, false).await {
      Ok(f) => (f, false),
      Err(e) if e.kind() == ErrorKind::NotFound => {
        let f = self
          .open_seg_io(&path, true, true)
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
    close_evicted_files(evicted).await;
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
    let f = self
      .open_seg_io(&seg_path, true, true)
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
      match self.open_seg_io(&last_path, true, false).await {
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

  /// Reads `len` bytes at `offset` directly into `abuf` without bounce copying on aligned hits.
  pub async fn read_aligned(
    &self,
    offset: u64,
    mut abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    if let Err(err) = validate_aligned_range(offset, len as u64, self.align, self.cap.get()) {
      return (Err(err), abuf);
    }
    if len == 0 {
      return (Ok(0), abuf);
    }
    let req_align = (self.align as usize).max(io_align());
    if let Err(err) = validate_aligned_buf(offset, &abuf, len, req_align) {
      return (Err(err), abuf);
    }
    let seg_idx = offset / self.seg_bytes;
    let end_seg_idx = (offset + len as u64 - 1) / self.seg_bytes;
    if seg_idx == end_seg_idx {
      let local_off = offset % self.seg_bytes;
      match self.acquire_seg_for_read(seg_idx).await {
        Ok(None) => {
          abuf.as_mut_slice()[..len].fill(0);
          return (Ok(len), abuf);
        }
        Ok(Some((file, mut known_size))) => {
          if local_off.saturating_add(len as u64) > known_size {
            match file.stat().await {
              Ok(st) => {
                known_size = st.size;
                self
                  .fd_cache
                  .borrow_mut()
                  .set_size_hint(seg_idx, known_size);
              }
              Err(err) => return (Err(map_vol_io(err)), abuf),
            }
          }
          if local_off.saturating_add(len as u64) <= known_size {
            return read_file_aligned_exact(&file, abuf, len, local_off).await;
          }
        }
        Err(err) => return (Err(err), abuf),
      }
    }
    let res = self.read_at(offset, &mut abuf.as_mut_slice()[..len]).await;
    (res, abuf)
  }

  /// Writes `len` bytes from `abuf` at `offset` directly without bounce `copy_from_slice`.
  pub async fn write_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    if let Err(err) = validate_aligned_range(offset, len as u64, self.align, self.cap.get()) {
      return (Err(err), abuf);
    }
    if len == 0 {
      return (Ok(0), abuf);
    }
    let req_align = (self.align as usize).max(io_align());
    if let Err(err) = validate_aligned_buf(offset, &abuf, len, req_align) {
      return (Err(err), abuf);
    }
    let seg_idx = offset / self.seg_bytes;
    let end_seg_idx = (offset + len as u64 - 1) / self.seg_bytes;
    if seg_idx == end_seg_idx {
      let local_off = offset % self.seg_bytes;
      let (file, size_hint, created) = match self.acquire_seg_for_write(seg_idx).await {
        Ok(v) => v,
        Err(err) => return (Err(err), abuf),
      };
      if created {
        self.mark_dir_dirty();
      }
      self.mark_seg_dirty(seg_idx);
      let target_file_len = (local_off + len as u64).min(self.seg_bytes);
      if target_file_len > size_hint {
        if let Err(err) = file.preallocate(target_file_len).await {
          return (Err(map_vol_io(err)), abuf);
        }
        self
          .fd_cache
          .borrow_mut()
          .update_size_hint(seg_idx, target_file_len);
      }
      let (res, ret) = write_file_aligned_all(&file, abuf, len, local_off).await;
      self.mark_seg_dirty(seg_idx);
      return (res, ret);
    }
    let res = self.write_at(offset, &abuf.as_slice()[..len]).await;
    (res, abuf)
  }
}

impl AlignedVolStore for DirSegVol {
  async fn read_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    DirSegVol::read_aligned(self, offset, abuf, len).await
  }

  async fn write_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    DirSegVol::write_aligned(self, offset, abuf, len).await
  }
}

impl VolStore for DirSegVol {
  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    validate_aligned_range(offset, buf.len() as u64, self.align, self.cap.get())?;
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
      let req_align = (self.align as usize).max(io_align());
      read_seg_with_scratch(
        SegReadScratchReq {
          file: &file,
          fd_cache: &self.fd_cache,
          seg_idx,
          local_off,
          known_size,
          take_len,
          align: self.align as usize,
          req_align,
          scratch: &self.read_scratch,
          retain_bytes: SCRATCH_RETAIN_BYTES,
        },
        &mut buf[done..done + take_len],
      )
      .await?;
      done += take_len;
    }
    Ok(done)
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    validate_aligned_range(offset, data.len() as u64, self.align, self.cap.get())?;
    if data.is_empty() {
      return Ok(0);
    }

    let req_align = (self.align as usize).max(io_align());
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

      write_seg_with_scratch(
        &file,
        local_off,
        &data[done..done + take_len],
        req_align,
        &self.write_scratch,
        SCRATCH_RETAIN_BYTES,
      )
      .await?;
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
        let file = match self.open_seg_io(&path, true, false).await {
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
    validate_aligned_range(offset, len, self.align, self.cap.get())?;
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
      let file = match self.open_seg_io(&path, true, false).await {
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
          let req_align = (self.align as usize).max(io_align());
          let z_res = zero_fill_discard_range(&file, local_off, take, req_align).await;
          let close_res = file.close().await;
          z_res?;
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
