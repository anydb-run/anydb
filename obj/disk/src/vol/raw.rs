//! Direct-I/O raw block device volume backend (`RawBlockVol`) using 16 KiB aligned buffers.

use std::{
  cell::{Cell, RefCell},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{VolErr, VolKind, VolResult, VolStore};
use hio::{
  ErrorKind,
  fs::{File, open_opt},
};
use hio_buf::{ALIGN_4K, ALIGN_16K, AlignedBuf, Slice};

use crate::vol::map_vol_io;

const POOL_SLOT_CNT: usize = 4;
const POOL_SLOT_BYTES: usize = 64 * 1024;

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
}

impl RawBlockVol {
  /// Opens a raw block device (or image file), probing logical sector size and capacity.
  ///
  /// Uses `O_DIRECT` when supported by the kernel/device and falls back to `no_cache` on
  /// filesystems or platforms (such as macOS regular test files) without `O_DIRECT`.
  pub async fn open(path: impl AsRef<Path>) -> VolResult<Self> {
    let path_buf = path.as_ref().to_path_buf();

    let (file, direct_io) = match open_opt()
      .read(true)
      .write(true)
      .direct(true)
      .open(&path_buf)
      .await
    {
      Ok(f) => (f, true),
      Err(err) if matches!(err.kind(), ErrorKind::Unsupported | ErrorKind::InvalidInput) => {
        match open_opt()
          .read(true)
          .write(true)
          .no_cache(true)
          .open(&path_buf)
          .await
        {
          Ok(f) => (f, false),
          Err(err2)
            if matches!(
              err2.kind(),
              ErrorKind::Unsupported | ErrorKind::InvalidInput
            ) =>
          {
            let f = open_opt()
              .read(true)
              .write(true)
              .open(&path_buf)
              .await
              .map_err(map_vol_io)?;
            (f, false)
          }
          Err(e) => return Err(map_vol_io(e)),
        }
      }
      Err(e) => return Err(map_vol_io(e)),
    };

    let (cap, is_block_dev) = probe_capacity(&file).await?;
    let sector = probe_sector_align(&file).await;
    let align = sector.max(ALIGN_4K as u32);
    let align_u64 = u64::from(align);
    let usable_cap = (cap / align_u64) * align_u64;
    if usable_cap < align_u64.saturating_mul(2) {
      return Err(VolErr::OutOfBounds {
        end: align_u64.saturating_mul(2),
        capacity: usable_cap,
      });
    }

    let read_pool = alloc_16k_pool()?;
    let write_pool = alloc_16k_pool()?;
    Ok(Self {
      path: path_buf,
      file,
      read_pool: RefCell::new(read_pool),
      write_pool: RefCell::new(write_pool),
      align,
      cap: Cell::new(usable_cap),
      direct_io,
      is_block_dev,
    })
  }

  /// Opens strictly with `O_DIRECT` without silent buffered fallback (production Linux LV guard).
  pub async fn open_strict_direct(path: impl AsRef<Path>) -> VolResult<Self> {
    let path_buf = path.as_ref().to_path_buf();
    let file = open_opt()
      .read(true)
      .write(true)
      .direct(true)
      .open(&path_buf)
      .await
      .map_err(map_vol_io)?;
    let (cap, is_block_dev) = probe_capacity(&file).await?;
    let sector = probe_sector_align(&file).await;
    let align = sector.max(ALIGN_16K as u32);
    let align_u64 = u64::from(align);
    let usable_cap = (cap / align_u64) * align_u64;
    let read_pool = alloc_16k_pool()?;
    let write_pool = alloc_16k_pool()?;
    Ok(Self {
      path: path_buf,
      file,
      read_pool: RefCell::new(read_pool),
      write_pool: RefCell::new(write_pool),
      align,
      cap: Cell::new(usable_cap),
      direct_io: true,
      is_block_dev,
    })
  }

  /// Path to the opened block device or backing image.
  #[must_use]
  pub fn path(&self) -> &Path {
    &self.path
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

  /// Discards `[target_bytes .. current_cap)` when shrinking a volume.
  pub async fn discard_tail(&self, target_bytes: u64) -> VolResult<()> {
    let cur = self.cap.get();
    if target_bytes >= cur {
      return Ok(());
    }
    let align_u64 = u64::from(self.align);
    if !target_bytes.is_multiple_of(align_u64) {
      return Err(VolErr::Unaligned {
        offset: target_bytes,
        align: self.align,
      });
    }
    self.discard(target_bytes, cur - target_bytes).await?;
    self.cap.set(target_bytes);
    Ok(())
  }

  /// Returns the required minimum buffer alignment in bytes for aligned I/O.
  #[must_use]
  pub fn req_align_byte(&self) -> usize {
    ALIGN_16K.max(self.align as usize)
  }

  /// Borrows a pooled aligned buffer with `cap() >= len` and device-compatible alignment.
  pub fn borrow_aligned_buf(&self, len: usize) -> VolResult<AlignedBuf> {
    let req_align = self.req_align_byte();
    if len <= POOL_SLOT_BYTES && req_align <= ALIGN_16K {
      let mut slots = self.read_pool.borrow_mut();
      if let Some(pos) = slots
        .iter()
        .position(|buf| buf.cap() >= len && buf.align() >= req_align)
      {
        return Ok(slots.swap_remove(pos));
      }
    }
    AlignedBuf::try_with_zeroed_align(len.max(1), req_align)
      .map_err(|e| VolErr::Backend(Box::from(e.to_string())))
  }

  /// Returns an aligned buffer to the internal read pool when it meets pool slot bounds.
  pub fn recycle_aligned_buf(&self, buf: AlignedBuf) {
    let req_align = self.req_align_byte();
    if buf.cap() >= POOL_SLOT_BYTES && buf.align() >= req_align {
      let mut slots = self.read_pool.borrow_mut();
      if slots.len() < POOL_SLOT_CNT {
        slots.push(buf);
      }
    }
  }

  async fn read_into_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    let view = match Slice::new_mut_keep(abuf, 0, len) {
      Ok(view) => view,
      Err((err, abuf)) => return (Err(VolErr::Backend(Box::from(err.to_string()))), abuf),
    };
    let (res, slice) = self.file.read_exact_at(view, offset).await;
    let inner = slice.into_inner();
    match res {
      Ok(()) => (Ok(len), inner),
      Err(err) => (Err(map_vol_io(err)), inner),
    }
  }

  async fn write_from_aligned(
    &self,
    offset: u64,
    abuf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    let view = match Slice::new_keep(abuf, 0, len) {
      Ok(view) => view,
      Err((err, abuf)) => return (Err(VolErr::Backend(Box::from(err.to_string()))), abuf),
    };
    let (res, ret) = self.file.write_all_at(view, offset).await;
    match res {
      Ok(()) => (Ok(len), ret.into_inner()),
      Err(err) => (Err(map_vol_io(err)), ret.into_inner()),
    }
  }

  /// Zero-copy direct-I/O read into caller-owned [`AlignedBuf`] (`buf.cap() >= len`).
  pub async fn read_aligned_at(
    &self,
    offset: u64,
    buf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    if let Err(err) = self.validate_range(offset, len as u64) {
      return (Err(err), buf);
    }
    if len == 0 {
      return (Ok(0), buf);
    }
    let req_align = self.req_align_byte();
    if buf.align() < req_align {
      return (
        Err(VolErr::Unaligned {
          offset: 0,
          align: req_align as u32,
        }),
        buf,
      );
    }
    if buf.cap() < len {
      return (
        Err(VolErr::Backend(Box::from(
          "aligned read buffer capacity shorter than requested length",
        ))),
        buf,
      );
    }
    self.read_into_aligned(offset, buf, len).await
  }

  /// Zero-copy direct-I/O write from caller-owned [`AlignedBuf`] (`buf.cap() >= len`).
  pub async fn write_aligned_at(
    &self,
    offset: u64,
    buf: AlignedBuf,
    len: usize,
  ) -> (VolResult<usize>, AlignedBuf) {
    if let Err(err) = self.validate_range(offset, len as u64) {
      return (Err(err), buf);
    }
    if len == 0 {
      return (Ok(0), buf);
    }
    let req_align = self.req_align_byte();
    if buf.align() < req_align {
      return (
        Err(VolErr::Unaligned {
          offset: 0,
          align: req_align as u32,
        }),
        buf,
      );
    }
    if buf.cap() < len {
      return (
        Err(VolErr::Backend(Box::from(
          "aligned write buffer capacity shorter than payload length",
        ))),
        buf,
      );
    }
    self.write_from_aligned(offset, buf, len).await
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

impl VolStore for RawBlockVol {
  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.validate_range(offset, buf.len() as u64)?;
    if buf.is_empty() {
      return Ok(0);
    }

    let req_align = self.req_align_byte();
    let mut guard = PooledBufGuard::borrow(&self.read_pool, buf.len(), req_align)?;
    let Some(abuf) = guard.take() else {
      return Err(VolErr::Backend(Box::from("missing pooled read buffer")));
    };
    let (res, inner) = self.read_into_aligned(offset, abuf, buf.len()).await;
    if res.is_ok() {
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
    self.validate_range(offset, data.len() as u64)?;
    if data.is_empty() {
      return Ok(0);
    }

    let req_align = self.req_align_byte();
    let mut guard = PooledBufGuard::borrow(&self.write_pool, data.len(), req_align)?;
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
    let (res, inner) = self.write_from_aligned(offset, abuf, data.len()).await;
    guard.restore(inner);
    res
  }

  async fn flush(&self) -> VolResult<()> {
    self.file.sync_data().await.map_err(map_vol_io)
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.validate_range(offset, len)?;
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
      match self.file.block_size_byte().await {
        Ok(b) => b,
        Err(e) if e.kind() == ErrorKind::Unsupported => {
          self.file.stat().await.map_err(map_vol_io)?.size
        }
        Err(e) => return Err(map_vol_io(e)),
      }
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
  from_pool: bool,
}

impl<'a> PooledBufGuard<'a> {
  fn borrow(pool: &'a RefCell<Vec<AlignedBuf>>, len: usize, req_align: usize) -> VolResult<Self> {
    if len <= POOL_SLOT_BYTES && req_align <= ALIGN_16K {
      let mut slots = pool.borrow_mut();
      if let Some(pos) = slots
        .iter()
        .position(|buf| buf.cap() >= len && buf.align() >= req_align)
      {
        return Ok(Self {
          pool,
          buf: Some(slots.swap_remove(pos)),
          from_pool: true,
        });
      }
    }
    let buf = AlignedBuf::try_with_zeroed_align(len, req_align)
      .map_err(|e| VolErr::Backend(Box::from(e.to_string())))?;
    Ok(Self {
      pool,
      buf: Some(buf),
      from_pool: false,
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
    if self.from_pool
      && let Some(buf) = self.buf.take()
    {
      self.pool.borrow_mut().push(buf);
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
  match file.block_size_byte().await {
    Ok(bytes) => Ok((bytes, true)),
    Err(e) if e.kind() == ErrorKind::Unsupported => {
      let st = file.stat().await.map_err(map_vol_io)?;
      Ok((st.size, false))
    }
    Err(e) => Err(map_vol_io(e)),
  }
}

async fn probe_sector_align(file: &File) -> u32 {
  match file.logical_sector_byte().await {
    Ok(sz) if sz > 0 && sz.is_power_of_two() => sz.clamp(ALIGN_4K as u32, ALIGN_16K as u32),
    _ => ALIGN_16K as u32,
  }
}
