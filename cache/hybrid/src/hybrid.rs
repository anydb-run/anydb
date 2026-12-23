//! Thin AnyDB adapter over `hio_cache::HybridCache` and `RegionCache`.

use std::{rc::Rc, str::from_utf8};

use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, RangeSpec};
use hio_cache::{
  AdmissionPicker, CacheHint, CacheStats, DiskCacheResult, HybridCache as HioHybridCache,
  HybridCfg, HybridResult, RangeLoader, RegionCache, RegionCfg,
};
use hio_trait::FsExtDriver;

use crate::key::BlockKey;

/// Opens a [`RegionCache`] bound to the caller-supplied `driver`.
pub async fn open_region_cache<D: FsExtDriver>(
  driver: Rc<D>,
  cfg: RegionCfg,
) -> DiskCacheResult<RegionCache<D>> {
  RegionCache::open(driver, cfg).await
}

/// [`RangeLoader`] adapter bridging [`anydb_spi_obj::ObjStore`] to `hio_cache`.
#[derive(Clone)]
pub struct ObjRangeLoader<O>(pub O);

impl<O: ObjStore> RangeLoader for ObjRangeLoader<O> {
  type Err = ObjErr;

  async fn range_read(&self, key: &[u8], off: u64, len: usize) -> Result<Vec<u8>, Self::Err> {
    let raw = from_utf8(key).map_err(|_| ObjErr::InvalidKey)?;
    let obj_key = ObjKey::parse(raw)?;
    let len = u32::try_from(len).map_err(|_| ObjErr::InvalidRange)?;
    self.0.range_read(&obj_key, RangeSpec { off, len }).await
  }
}

/// Per-core `!Send` two-tier cache over `ObjStore` with exact `range_read` refill.
pub struct HybridCache<O, D: FsExtDriver> {
  inner: HioHybridCache<ObjRangeLoader<O>, D>,
}

impl<O, D: FsExtDriver> Clone for HybridCache<O, D> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
    }
  }
}

impl<O: ObjStore, D: FsExtDriver> HybridCache<O, D> {
  /// Constructs a hybrid cache combining memory `S3Fifo`, disk `RegionCache`, and `obj`.
  pub fn new(mem_max_byte: usize, disk: RegionCache<D>, obj: O) -> Self {
    Self {
      inner: HioHybridCache::new(mem_max_byte, disk, ObjRangeLoader(obj)),
    }
  }

  /// Constructs a hybrid cache with explicit Foyer-aligned configuration and admission picker.
  pub fn with_cfg(
    cfg: HybridCfg,
    disk: RegionCache<D>,
    obj: O,
    admission: Rc<dyn AdmissionPicker>,
  ) -> Self {
    Self {
      inner: HioHybridCache::with_cfg(cfg, disk, ObjRangeLoader(obj), admission),
    }
  }

  /// Snapshot of hit, fetch, coalescing, admission, and background write counters.
  #[inline]
  pub fn stats(&self) -> CacheStats {
    self.inner.stats()
  }

  /// Underlying NVMe [`RegionCache`] reference.
  #[inline]
  pub fn disk(&self) -> &RegionCache<D> {
    self.inner.disk()
  }

  /// Resizes the in-memory `S3Fifo` budget, evicting cold entries immediately if shrunk.
  #[inline]
  pub fn set_mem_max_byte(&self, max_byte: usize) {
    self.inner.set_mem_max_byte(max_byte);
  }

  /// Waits until all writes queued before this call reach disk, propagating I/O errors.
  #[inline]
  pub async fn try_drain_writes(&self) -> DiskCacheResult<usize> {
    self.inner.try_drain_writes().await
  }

  /// Drains pending async NVMe writes and flushes the underlying `RegionCache`.
  #[inline]
  pub async fn drain_writes(&self) -> usize {
    self.inner.drain_writes().await
  }

  /// Fetches an exact SST block, returning an owned `Vec<u8>`.
  #[inline]
  pub async fn fetch_block(&self, obj_key: &ObjKey, key: BlockKey) -> HybridResult<Vec<u8>> {
    self
      .inner
      .fetch_block(obj_key.as_str().as_bytes(), key.to_hio())
      .await
  }

  /// Fetches an exact SST block with explicit [`CacheHint`], returning an owned `Vec<u8>`.
  #[inline]
  pub async fn fetch_block_with(
    &self,
    obj_key: &ObjKey,
    key: BlockKey,
    hint: CacheHint,
  ) -> HybridResult<Vec<u8>> {
    self
      .inner
      .fetch_block_with(obj_key.as_str().as_bytes(), key.to_hio(), hint)
      .await
  }

  /// Fetches an exact SST block as a zero-copy `Rc<[u8]>`.
  #[inline]
  pub async fn fetch_block_rc(&self, obj_key: &ObjKey, key: BlockKey) -> HybridResult<Rc<[u8]>> {
    self
      .inner
      .fetch_block_rc(obj_key.as_str().as_bytes(), key.to_hio())
      .await
  }

  /// Fetches an exact SST block with explicit [`CacheHint`] as a zero-copy `Rc<[u8]>`.
  #[inline]
  pub async fn fetch_block_rc_with(
    &self,
    obj_key: &ObjKey,
    key: BlockKey,
    hint: CacheHint,
  ) -> HybridResult<Rc<[u8]>> {
    self
      .inner
      .fetch_block_rc_with(obj_key.as_str().as_bytes(), key.to_hio(), hint)
      .await
  }
}
