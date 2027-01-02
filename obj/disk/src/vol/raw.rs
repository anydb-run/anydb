//! Direct-I/O raw block device volume backend (`RawBlockVol`) using 16 KiB aligned buffers.

use std::{
  cell::{Cell, RefCell},
  path::{Path, PathBuf},
};
#[cfg(target_os = "linux")]
use std::{
  fs::metadata,
  os::unix::fs::{FileTypeExt, MetadataExt},
};

use anydb_spi_obj::{UnsupportedPinned, VolErr, VolKind, VolResult, VolStore};
use hio_buf::{ALIGN_4K, ALIGN_16K, AlignedBuf};
use hio_fs::OpenOpt;
use hio_trait::{ErrorKind, FileStat};

use crate::{
  HioFile as File,
  vol::{
    AlignedVolStore, map_vol_io, read_file_aligned_exact, validate_aligned_buf,
    validate_aligned_range, write_file_aligned_all,
  },
};

const POOL_SLOT_CNT: usize = 4;
const POOL_SLOT_BYTES: usize = 64 * 1024;

/// I/O path and buffer-pool observability counters for [`RawBlockVol`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RawIoStats {
  /// Number of non-empty `read_at` calls issued through the bounce pool.
  pub read_at_cnt: u64,
  /// Number of non-empty `read_aligned` calls issued directly with caller buffers.
  pub read_aligned_cnt: u64,
  /// Total bytes read across `read_at` and `read_aligned`.
  pub read_bytes: u64,
  /// Number of bounce-pool misses that fell back to fresh aligned allocation.
  pub pool_miss_alloc_cnt: u64,
}

/// Direct-I/O block volume backed by a raw block device (or image file in portable tests).
pub struct RawBlockVol {
  path: PathBuf,
  file: File,
  read_pool: RefCell<Vec<AlignedBuf>>,
  write_pool: RefCell<Vec<AlignedBuf>>,
  align: u32,
  cap: Cell<u64>,
  direct_io: bool,
  is_block_dev: bool,
  read_at_cnt: Cell<u64>,
  read_aligned_cnt: Cell<u64>,
  read_bytes: Cell<u64>,
  pool_miss_alloc_cnt: Cell<u64>,
}

impl RawBlockVol {
  /// Opens a raw block device (or image file), probing logical sector size and capacity.
  ///
  /// Uses `O_DIRECT` when supported by the kernel/device and falls back to `no_cache` on
  /// filesystems or platforms (such as macOS regular test files) without `O_DIRECT`.
  pub async fn open(path: impl AsRef<Path>) -> VolResult<Self> {
    let path_buf = path.as_ref().to_path_buf();

    let (file, direct_io, direct_err) = match OpenOpt::new(crate::current_driver_vol()?)
      .read(true)
      .write(true)
      .direct(true)
      .open(&path_buf)
      .await
    {
      Ok(f) => (f, true, None),
      Err(err) if matches!(err.kind(), ErrorKind::Unsupported | ErrorKind::InvalidInput) => {
        match OpenOpt::new(crate::current_driver_vol()?)
          .read(true)
          .write(true)
          .no_cache(true)
          .open(&path_buf)
          .await
        {
          Ok(f) => (f, false, Some(err)),
          Err(err2)
            if matches!(
              err2.kind(),
              ErrorKind::Unsupported | ErrorKind::InvalidInput
            ) =>
          {
            let f = OpenOpt::new(crate::current_driver_vol()?)
              .read(true)
              .write(true)
              .open(&path_buf)
              .await
              .map_err(map_vol_io)?;
            (f, false, Some(err))
          }
          Err(e) => return Err(map_vol_io(e)),
        }
      }
      Err(e) => return Err(map_vol_io(e)),
    };

    let (cap, is_block_dev) = match probe_capacity(&file).await {
      Ok(v) => v,
      Err(err) => {
        let _ = file.close().await;
        return Err(err);
      }
    };
    if !direct_io && is_block_dev {
      let _ = file.close().await;
      return Err(match direct_err {
        Some(err) => map_vol_io(err),
        None => VolErr::Unsupported(Box::from("block device requires O_DIRECT")),
      });
    }
    let sector = match probe_sector_align(&file).await {
      Ok(sz) => sz,
      Err(err) => {
        let _ = file.close().await;
        return Err(err);
      }
    };
    let align = sector.max(ALIGN_4K as u32);
    let align_u64 = u64::from(align);
    let usable_cap = (cap / align_u64) * align_u64;
    if usable_cap < align_u64.saturating_mul(2) {
      let _ = file.close().await;
      return Err(VolErr::OutOfBounds {
        end: align_u64.saturating_mul(2),
        capacity: usable_cap,
      });
    }

    Self::from_open_file(path_buf, file, align, usable_cap, direct_io, is_block_dev).await
  }

  /// Opens strictly with `O_DIRECT` without silent buffered fallback (production Linux LV guard).
  pub async fn open_strict_direct(path: impl AsRef<Path>) -> VolResult<Self> {
    let path_buf = path.as_ref().to_path_buf();
    let file = OpenOpt::new(crate::current_driver_vol()?)
      .read(true)
      .write(true)
      .direct(true)
      .open(&path_buf)
      .await
      .map_err(map_vol_io)?;
    let (cap, is_block_dev) = match probe_capacity(&file).await {
      Ok(v) => v,
      Err(err) => {
        let _ = file.close().await;
        return Err(err);
      }
    };
    let sector = match probe_sector_align(&file).await {
      Ok(sz) => sz,
      Err(err) => {
        let _ = file.close().await;
        return Err(err);
      }
    };
    let align = sector.max(ALIGN_16K as u32);
    let align_u64 = u64::from(align);
    let usable_cap = (cap / align_u64) * align_u64;
    if usable_cap < align_u64.saturating_mul(2) {
      let _ = file.close().await;
      return Err(VolErr::OutOfBounds {
        end: align_u64.saturating_mul(2),
        capacity: usable_cap,
      });
    }
    Self::from_open_file(path_buf, file, align, usable_cap, true, is_block_dev).await
  }

  // A new device must never use the buffered or regular-file fallback. Keep the
  // exclusive open description for all reads and the eventual mount.
  #[cfg(target_os = "linux")]
  pub(crate) async fn open_new_block(path: &Path, dev: u64, capacity: u64) -> VolResult<Self> {
    let driver = crate::current_driver_vol()?;
    let raw = driver.open_block_exclusive(path, dev).map_err(map_vol_io)?;
    let file = File::from_raw(driver, raw);
    let sector = match file.logical_sector_byte().await {
      Ok(sz) => sz,
      Err(err) => {
        let _ = file.close().await;
        return Err(map_vol_io(err));
      }
    };
    if !sector.is_power_of_two() || !(512..=ALIGN_16K as u32).contains(&sector) {
      let _ = file.close().await;
      return Err(VolErr::Unsupported(
        "invalid block device sector size".into(),
      ));
    }
    let align = sector.max(ALIGN_4K as u32);
    let blk_cap = match file.block_size_byte().await {
      Ok(b) => b,
      Err(err) => {
        let _ = file.close().await;
        return Err(map_vol_io(err));
      }
    };
    if !capacity.is_multiple_of(u64::from(align)) || blk_cap != capacity {
      let _ = file.close().await;
      return Err(VolErr::Backend("unexpected block device capacity".into()));
    }
    Self::from_open_file(path.to_path_buf(), file, align, capacity, true, true).await
  }

  #[cfg(not(target_os = "linux"))]
  pub(crate) async fn open_new_block(_path: &Path, _dev: u64, _capacity: u64) -> VolResult<Self> {
    Err(VolErr::Unsupported(
      "raw device initialization requires Linux".into(),
    ))
  }

  // An alias may have moved while a different device was being scanned.
  // The mount always consumes the original handle, never this path.
  #[cfg(target_os = "linux")]
  pub(crate) async fn verify_new_block(&self, dev: u64) -> VolResult<()> {
    let named = metadata(&self.path).map_err(map_vol_io)?;
    if !named.file_type().is_block_device()
      || named.rdev() != dev
      || self.file.block_size_byte().await.map_err(map_vol_io)? != self.cap.get()
    {
      return Err(VolErr::Backend(
        "raw block device identity or size changed".into(),
      ));
    }
    Ok(())
  }

  #[cfg(not(target_os = "linux"))]
  pub(crate) async fn verify_new_block(&self, _dev: u64) -> VolResult<()> {
    Err(VolErr::Unsupported(
      "raw device initialization requires Linux".into(),
    ))
  }

  async fn from_open_file(
    path: PathBuf,
    file: File,
    align: u32,
    capacity: u64,
    direct_io: bool,
    is_block_dev: bool,
  ) -> VolResult<Self> {
    let read_pool = match alloc_16k_pool() {
      Ok(pool) => RefCell::new(pool),
      Err(err) => {
        let _ = file.close().await;
        return Err(err);
      }
    };
    let write_pool = match alloc_16k_pool() {
      Ok(pool) => RefCell::new(pool),
      Err(err) => {
        let _ = file.close().await;
        return Err(err);
      }
    };
    Ok(Self {
      path,
      file,
      read_pool,
      write_pool,
      align,
      cap: Cell::new(capacity),
      direct_io,
      is_block_dev,
      read_at_cnt: Cell::new(0),
      read_aligned_cnt: Cell::new(0),
      read_bytes: Cell::new(0),
      pool_miss_alloc_cnt: Cell::new(0),
    })
  }

  /// Path to the opened block device or backing image.
  #[must_use]
  pub fn path(&self) -> &Path {
    &self.path
  }

  // Check the opened descriptor, not the path or the capacity probe. Some
  // drivers also return a block size for regular files.
  pub(crate) async fn opened_stat(&self) -> VolResult<FileStat> {
    self.file.stat().await.map_err(map_vol_io)
  }

  /// Returns `true` if opened with `O_DIRECT`.
  #[must_use]
  pub const fn is_direct_io(&self) -> bool {
    self.direct_io
  }

  /// Returns available cached aligned buffers in the read pool.
  #[must_use]
  pub fn read_pool_len(&self) -> usize {
    self.read_pool.borrow().len()
  }

  /// Returns available cached aligned buffers in the write pool.
  #[must_use]
  pub fn write_pool_len(&self) -> usize {
    self.write_pool.borrow().len()
  }

  /// Returns I/O path and bounce-pool miss counters recorded on this volume handle.
  #[must_use]
  pub fn io_stats(&self) -> RawIoStats {
    RawIoStats {
      read_at_cnt: self.read_at_cnt.get(),
      read_aligned_cnt: self.read_aligned_cnt.get(),
      read_bytes: self.read_bytes.get(),
      pool_miss_alloc_cnt: self.pool_miss_alloc_cnt.get(),
    }
  }

  fn req_align_byte(&self) -> usize {
    ALIGN_16K.max(self.align as usize)
  }

  /// Reads `len` bytes at `offset` directly into `abuf` without bounce `copy_from_slice`.
  pub async fn read_aligned(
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
    if let Err(err) = validate_aligned_buf(offset, &abuf, len, self.req_align_byte()) {
      return (Err(err), abuf);
    }
    self
      .read_aligned_cnt
      .set(self.read_aligned_cnt.get().saturating_add(1));
    let (res, out) = read_file_aligned_exact(&self.file, abuf, len, offset).await;
    if let Ok(n) = res {
      self
        .read_bytes
        .set(self.read_bytes.get().saturating_add(n as u64));
    }
    (res, out)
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
    if let Err(err) = validate_aligned_buf(offset, &abuf, len, self.req_align_byte()) {
      return (Err(err), abuf);
    }
    write_file_aligned_all(&self.file, abuf, len, offset).await
  }
}

impl AlignedVolStore for RawBlockVol {
  async fn read_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    RawBlockVol::read_aligned(self, offset, abuf, len).await
  }

  async fn write_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    RawBlockVol::write_aligned(self, offset, abuf, len).await
  }
}

impl VolStore for RawBlockVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    validate_aligned_range(offset, buf.len() as u64, self.align, self.cap.get())?;
    if buf.is_empty() {
      return Ok(0);
    }

    let req_align = self.req_align_byte();
    let mut guard = PooledBufGuard::borrow(
      &self.read_pool,
      buf.len(),
      req_align,
      &self.pool_miss_alloc_cnt,
    )?;
    let Some(abuf) = guard.take() else {
      return Err(VolErr::Backend(Box::from("missing pooled read buffer")));
    };
    self
      .read_at_cnt
      .set(self.read_at_cnt.get().saturating_add(1));
    let (res, inner) = read_file_aligned_exact(&self.file, abuf, buf.len(), offset).await;
    if let Ok(n) = res {
      self
        .read_bytes
        .set(self.read_bytes.get().saturating_add(n as u64));
      let Some(src) = inner.as_slice().get(..buf.len()) else {
        guard.restore(inner);
        return Err(VolErr::Backend(Box::from(
          "short aligned read buffer returned from io driver",
        )));
      };
      buf.copy_from_slice(src);
    }
    guard.restore(inner);
    res
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    validate_aligned_range(offset, data.len() as u64, self.align, self.cap.get())?;
    if data.is_empty() {
      return Ok(0);
    }

    let req_align = self.req_align_byte();
    let mut guard = PooledBufGuard::borrow(
      &self.write_pool,
      data.len(),
      req_align,
      &self.pool_miss_alloc_cnt,
    )?;
    {
      let Some(abuf) = guard.buf_mut() else {
        return Err(VolErr::Backend(Box::from("missing pooled write buffer")));
      };
      let Some(dst) = abuf.as_mut_slice().get_mut(..data.len()) else {
        return Err(VolErr::Backend(Box::from(
          "aligned write buffer shorter than payload",
        )));
      };
      dst.copy_from_slice(data);
    }
    let Some(abuf) = guard.take() else {
      return Err(VolErr::Backend(Box::from("missing pooled write buffer")));
    };
    let (res, inner) = write_file_aligned_all(&self.file, abuf, data.len(), offset).await;
    guard.restore(inner);
    res
  }

  async fn flush(&self) -> VolResult<()> {
    self.file.sync_data().await.map_err(map_vol_io)
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    validate_aligned_range(offset, len, self.align, self.cap.get())?;
    if len == 0 {
      return Ok(());
    }
    self
      .file
      .discard_range(offset, len)
      .await
      .map_err(map_vol_io)
  }

  fn capacity_byte(&self) -> u64 {
    self.cap.get()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    let raw_cap = if self.is_block_dev {
      self.file.block_size_byte().await.map_err(map_vol_io)?
    } else {
      self.file.stat().await.map_err(map_vol_io)?.size
    };
    let align_u64 = u64::from(self.align);
    let usable = (raw_cap / align_u64) * align_u64;
    self.cap.set(usable);
    Ok(usable)
  }

  fn align_byte(&self) -> u32 {
    self.align
  }

  fn vol_kind(&self) -> VolKind {
    VolKind::RawBlock
  }
}

struct PooledBufGuard<'a> {
  pool: &'a RefCell<Vec<AlignedBuf>>,
  buf: Option<AlignedBuf>,
}

impl<'a> PooledBufGuard<'a> {
  fn borrow(
    pool: &'a RefCell<Vec<AlignedBuf>>,
    len: usize,
    req_align: usize,
    miss_cnt: &Cell<u64>,
  ) -> VolResult<Self> {
    let poolable = len <= POOL_SLOT_BYTES && req_align <= ALIGN_16K;
    if poolable {
      let mut slots = pool.borrow_mut();
      if let Some(pos) = slots
        .iter()
        .position(|buf| buf.cap() >= len && buf.align() >= req_align)
      {
        return Ok(Self {
          pool,
          buf: Some(slots.swap_remove(pos)),
        });
      }
    }
    miss_cnt.set(miss_cnt.get().saturating_add(1));
    // Allocate full-size pool slots on poolable misses so cancelled ops are
    // replenished by completing requests without poisoning the pool with short buffers.
    let (alloc_len, alloc_align) = if poolable {
      (POOL_SLOT_BYTES, ALIGN_16K)
    } else {
      (len, req_align)
    };
    let buf = AlignedBuf::try_with_zeroed_align(alloc_len, alloc_align)
      .map_err(|e| VolErr::Backend(Box::from(e.to_string())))?;
    Ok(Self {
      pool,
      buf: Some(buf),
    })
  }

  fn buf_mut(&mut self) -> Option<&mut AlignedBuf> {
    self.buf.as_mut()
  }

  fn take(&mut self) -> Option<AlignedBuf> {
    self.buf.take()
  }

  fn restore(&mut self, buf: AlignedBuf) {
    self.buf = Some(buf);
  }
}

impl Drop for PooledBufGuard<'_> {
  fn drop(&mut self) {
    if let Some(buf) = self.buf.take()
      && buf.cap() == POOL_SLOT_BYTES
      && buf.align() == ALIGN_16K
    {
      let mut slots = self.pool.borrow_mut();
      if slots.len() < POOL_SLOT_CNT {
        slots.push(buf);
      }
    }
  }
}

fn alloc_16k_pool() -> VolResult<Vec<AlignedBuf>> {
  let mut pool = Vec::with_capacity(POOL_SLOT_CNT);
  for _ in 0..POOL_SLOT_CNT {
    let b = AlignedBuf::try_with_zeroed_align(POOL_SLOT_BYTES, ALIGN_16K)
      .map_err(|e| VolErr::Backend(Box::from(e.to_string())))?;
    pool.push(b);
  }
  Ok(pool)
}

async fn probe_capacity(file: &File) -> VolResult<(u64, bool)> {
  let st = file.stat().await.map_err(map_vol_io)?;
  if st.is_file {
    return Ok((st.size, false));
  }
  #[cfg(unix)]
  {
    // S_IFMT (0o170000) == S_IFBLK (0o060000)
    if (st.mode & 0o170000) != 0o060000 {
      return Err(VolErr::Unsupported(Box::from(
        "raw volume requires a block device or regular file",
      )));
    }
  }
  #[cfg(not(unix))]
  {
    if st.is_dir {
      return Err(VolErr::Unsupported(Box::from(
        "raw volume requires a block device or regular file",
      )));
    }
  }
  let bytes = file.block_size_byte().await.map_err(map_vol_io)?;
  Ok((bytes, true))
}

async fn probe_sector_align(file: &File) -> VolResult<u32> {
  let sz = file.logical_sector_byte().await.map_err(map_vol_io)?;
  if sz == 0 || !sz.is_power_of_two() {
    return Err(VolErr::Unsupported(
      "invalid block device sector size".into(),
    ));
  }
  Ok(sz.clamp(ALIGN_4K as u32, ALIGN_16K as u32))
}
