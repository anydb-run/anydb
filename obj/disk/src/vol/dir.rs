//! Preallocated segment-file directory volume backend (`DirSegVol`).

use std::{
  cell::{Cell, RefCell},
  path::{Path, PathBuf},
  rc::{Rc, Weak},
};

use anydb_spi_obj::{PinnedDirectFile, VolErr, VolKind, VolResult, VolStore};

mod extra;
pub use extra::PinnedSegFile;
use hio_buf::{AlignedBuf, io_align};
use hio_exec::{ReclaimSlot, WeakReclaim, try_cached_now_ns, try_now_ns};
use hio_fs::{create_dir_all, remove_file, sync_dir};
use hio_trait::{ErrorKind, FileStat, IoResult, ReclaimHook};

pub use crate::vol::DirFlushStats;
use crate::{
  HioFile as File,
  nocow::try_set_nocow,
  store::{SCRATCH_IDLE_DROP_NS, SCRATCH_STEADY_CAP},
  vol::{
    CachedSeg, DirCacheMode, DirtyState, FdCache, SegReadScratchReq, close_evicted_files,
    discard_or_zero_seg, map_vol_io, open_seg_io_with_mode, read_file_aligned_exact,
    read_seg_with_scratch, scan_max_seg_cap_async, seg_file_path, validate_aligned_buf,
    validate_aligned_range, validate_dir_vol_open, write_file_aligned_all, write_seg_with_scratch,
  },
};

/// Default uniform segment size for `DirSegVol` (4 MiB).
pub const DEFAULT_DIR_SEG_BYTES: u64 = 4 * 1024 * 1024;
/// Default initial logical capacity when opening an empty directory volume (256 MiB).
pub const DEFAULT_DIR_INIT_BYTES: u64 = 256 * 1024 * 1024;
/// Minimum initial usable segment count provisioned for directory-backed stores.
pub const DEFAULT_DIR_INIT_SEGS: u64 = 16;
/// Maximum number of open segment file descriptors retained by [`DirSegVol`].
pub const DEFAULT_FD_CACHE_CAP: usize = 64;
const SCRATCH_RETAIN_BYTES: usize = SCRATCH_STEADY_CAP;

struct DirScratchReclaim {
  slots: [Weak<RefCell<Option<AlignedBuf>>>; 2],
  last_used_ns: [Cell<Option<u64>>; 2],
  reclaim: ReclaimSlot,
}

impl DirScratchReclaim {
  fn new(read: &Rc<RefCell<Option<AlignedBuf>>>, write: &Rc<RefCell<Option<AlignedBuf>>>) -> Rc<Self> {
    let this = Rc::new(Self {
      slots: [Rc::downgrade(read), Rc::downgrade(write)],
      last_used_ns: [const { Cell::new(None) }; 2],
      reclaim: ReclaimSlot::new(),
    });
    let _ = this.reclaim.arm(Rc::new(WeakReclaim::new(&this)));
    this
  }

  #[inline]
  fn mark_used(self: &Rc<Self>, idx: usize) {
    let now_ns = try_cached_now_ns().or_else(|| try_now_ns().ok()).unwrap_or(0);
    self.last_used_ns[idx].set(Some(now_ns));
    if !self.reclaim.is_armed() {
      let _ = self.reclaim.arm(Rc::new(WeakReclaim::new(self)));
    }
  }
}

impl ReclaimHook for DirScratchReclaim {
  fn on_reclaim(&self, now_ns: u64) {
    for (weak, last_used) in self.slots.iter().zip(self.last_used_ns.iter()) {
      let Some(cell) = weak.upgrade() else { last_used.set(None); continue; };
      let Ok(mut guard) = cell.try_borrow_mut() else { continue; };
      let Some(buf) = guard.as_ref() else { last_used.set(None); continue; };
      let expired = last_used.get().is_some_and(|p| now_ns.saturating_sub(p) >= SCRATCH_IDLE_DROP_NS);
      if buf.cap() > SCRATCH_RETAIN_BYTES || expired {
        *guard = None;
        last_used.set(None);
      } else if last_used.get().is_none() {
        last_used.set(Some(now_ns));
      }
    }
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    self.slots.iter().any(|w| w.upgrade().is_some_and(|c| c.try_borrow().is_ok_and(|g| g.is_some())))
  }
}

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
  read_scratch: Rc<RefCell<Option<AlignedBuf>>>,
  write_scratch: Rc<RefCell<Option<AlignedBuf>>>,
  scratch_reclaim: Rc<DirScratchReclaim>,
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
    let (align, direct_io) = validate_dir_vol_open(align, seg_bytes, min_cap_bytes, cache_mode)?;

    let dir_path = dir.as_ref().to_path_buf();
    create_dir_all(&*hio::current_driver(), &dir_path)
      .await
      .map_err(map_vol_io)?;

    let scanned = scan_max_seg_cap_async(&dir_path, seg_bytes).await?;
    let init_cap = scanned.max(min_cap_bytes);
    let read_scratch = Rc::new(RefCell::new(None));
    let write_scratch = Rc::new(RefCell::new(None));
    let scratch_reclaim = DirScratchReclaim::new(&read_scratch, &write_scratch);
    Ok(Self {
      dir: dir_path,
      align,
      seg_bytes,
      cap: Cell::new(init_cap),
      cache_mode,
      direct_io: Cell::new(direct_io),
      dirty: RefCell::new(DirtyState::default()),
      fd_cache: RefCell::new(FdCache::with_capacity(DEFAULT_FD_CACHE_CAP)),
      read_scratch,
      write_scratch,
      scratch_reclaim,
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
    self.fd_cache.borrow().len()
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
    );
    close_evicted_files(evicted).await?;
    Ok(Some((rc, st.size)))
  }

  #[inline]
  fn seg_target_len(&self, seg_idx: u64) -> u64 {
    self
      .cap
      .get()
      .saturating_sub(seg_idx.saturating_mul(self.seg_bytes))
      .min(self.seg_bytes)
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
      try_set_nocow(&file);
      let seg_cap = self.seg_target_len(seg_idx);
      if seg_cap > 0
        && let Err(err) = file.preallocate(seg_cap).await
      {
        let _ = file.close().await;
        let _ = remove_file(&*hio::current_driver(), &path).await;
        return Err(map_vol_io(err));
      }
      seg_cap
    } else {
      match file.stat().await {
        Ok(st) => {
          if st.size == 0 {
            try_set_nocow(&file);
          }
          st.size
        }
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
    );
    close_evicted_files(evicted).await?;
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

  /// Validates `stat_res`, applies `FS_NOCOW_FL` when empty, preallocates, syncs, and closes `file`.
  pub async fn finalize_grow_seg(
    file: File,
    stat_res: IoResult<FileStat>,
    prealloc_len: u64,
  ) -> VolResult<()> {
    match stat_res {
      Ok(st) => {
        if st.size == 0 {
          try_set_nocow(&file);
        }
      }
      Err(err) => {
        let _ = file.close().await;
        return Err(map_vol_io(err));
      }
    }
    if let Err(err) = file.preallocate(prealloc_len).await {
      let _ = file.close().await;
      return Err(map_vol_io(err));
    }
    if let Err(err) = file.sync_data().await {
      let _ = file.close().await;
      return Err(map_vol_io(err));
    }
    file.close().await.map_err(map_vol_io)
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
    let stat_res = f.stat().await;
    Self::finalize_grow_seg(f, stat_res, needed_len.min(self.seg_bytes)).await?;
    sync_dir(&*hio::current_driver(), &self.dir)
      .await
      .map_err(map_vol_io)?;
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
        let prealloc_len = self.seg_target_len(seg_idx).max(target_file_len);
        if let Err(err) = file.preallocate(prealloc_len).await {
          return (Err(map_vol_io(err)), abuf);
        }
        self
          .fd_cache
          .borrow_mut()
          .update_size_hint(seg_idx, prealloc_len);
      }
      let (res, ret) = write_file_aligned_all(&file, abuf, len, local_off).await;
      self.mark_seg_dirty(seg_idx);
      return (res, ret);
    }
    let res = self.write_at(offset, &abuf.as_slice()[..len]).await;
    (res, abuf)
  }
}

impl VolStore for DirSegVol {
  type PinnedFile = PinnedSegFile;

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
      self.scratch_reclaim.mark_used(0);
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
        let prealloc_len = self.seg_target_len(seg_idx).max(target_file_len);
        file.preallocate(prealloc_len).await.map_err(map_vol_io)?;
        self
          .fd_cache
          .borrow_mut()
          .update_size_hint(seg_idx, prealloc_len);
      }

      self.scratch_reclaim.mark_used(1);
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
      sync_dir(&*hio::current_driver(), &self.dir)
        .await
        .map_err(map_vol_io)?;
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
        match remove_file(&*hio::current_driver(), &path).await {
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
      // DiskObjStore segments shifted by 512 KiB SUPERBLOCK_GUARD_SIZE use in-place
      // discard_or_zero_seg, whose read isolation relies on SegPinGuard lifetime and
      // reclaim pin draining (LR2_18).
      discard_or_zero_seg(file, local_off, take, self.align).await?;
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

  async fn resolve_pinned_file_span(
    &self,
    offset: u64,
    len: u64,
  ) -> VolResult<Option<(PinnedDirectFile<Self::PinnedFile>, u64)>> {
    let Some((file, off)) = Self::resolve_pinned_file_span(self, offset, len).await? else {
      return Ok(None);
    };
    let seg_path = seg_file_path(&self.dir, offset / self.seg_bytes);
    let pinned = PinnedDirectFile::new(Rc::new(PinnedSegFile::new(file, seg_path)));
    Ok(Some((pinned, off)))
  }
}

#[cfg(test)]
mod tests {
  use hio_exec::{CoreContext, RECLAIM_INTERVAL_NS};

  use super::*;

  #[test]
  fn dir_scratch_reclaim_releases_burst_and_idle_after_60s() {
    let ctx = CoreContext::with_now_ns(RECLAIM_INTERVAL_NS);
    let _guard = ctx.enter();
    let (read, write) = (Rc::new(RefCell::new(None)), Rc::new(RefCell::new(None)));
    let reclaim = DirScratchReclaim::new(&read, &write);
    assert!(!reclaim.has_reclaim());
    *read.borrow_mut() = Some(AlignedBuf::try_with_zeroed_align(128 * 1024, 4096).expect("buf"));
    *write.borrow_mut() = Some(AlignedBuf::try_with_zeroed_align(32 * 1024, 4096).expect("buf"));
    reclaim.mark_used(1);
    assert!(reclaim.has_reclaim());
    ctx.advance_time(2 * RECLAIM_INTERVAL_NS);
    assert!(read.borrow().is_none() && write.borrow().is_some() && reclaim.has_reclaim());
    ctx.advance_time(RECLAIM_INTERVAL_NS + SCRATCH_IDLE_DROP_NS);
    assert!(write.borrow().is_none() && !reclaim.has_reclaim());
  }
}
