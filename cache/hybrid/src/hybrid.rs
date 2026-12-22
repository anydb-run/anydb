//! Thin AnyDB adapter over `hio::cache::PlatHybridCache`.

use std::{rc::Rc, str::from_utf8};

use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, RangeSpec};
use hio::cache::{PlatHybridCache, PlatRegionCache};
use hio_cache::{
  AdmissionPicker, CacheHint, CacheStats, DiskCacheErr, DiskCacheResult, HybridCfg, HybridResult,
  RangeLoader, RegionCfg,
};

use crate::key::BlockKey;

/// Opens a [`PlatRegionCache`] bound to the active `hio` runtime driver.
pub async fn open_region_cache(cfg: RegionCfg) -> DiskCacheResult<PlatRegionCache> {
  let driver = hio::try_current_driver().ok_or(DiskCacheErr::InvalidCfg)?;
  PlatRegionCache::open(driver, cfg).await
}

/// [`RangeLoader`] adapter bridging [`anydb_spi_obj::ObjStore`] to `hio::cache`.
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
#[derive(Clone)]
pub struct HybridCache<O> {
  inner: PlatHybridCache<ObjRangeLoader<O>>,
}

impl<O: ObjStore> HybridCache<O> {
  /// Constructs a hybrid cache combining memory `S3Fifo`, disk `RegionCache`, and `obj`.
  pub fn new(mem_max_byte: usize, disk: PlatRegionCache, obj: O) -> Self {
    Self {
      inner: PlatHybridCache::new(mem_max_byte, disk, ObjRangeLoader(obj)),
    }
  }

  /// Constructs a hybrid cache with explicit Foyer-aligned configuration and admission picker.
  pub fn with_cfg(
    cfg: HybridCfg,
    disk: PlatRegionCache,
    obj: O,
    admission: Rc<dyn AdmissionPicker>,
  ) -> Self {
    Self {
      inner: PlatHybridCache::with_cfg(cfg, disk, ObjRangeLoader(obj), admission),
    }
  }

  /// Snapshot of hit, fetch, coalescing, admission, and background write counters.
  #[inline]
  pub fn stats(&self) -> CacheStats {
    self.inner.stats()
  }

  /// Underlying NVMe [`PlatRegionCache`] reference.
  #[inline]
  pub fn disk(&self) -> &PlatRegionCache {
    self.inner.disk()
  }

  /// Resizes the in-memory `S3Fifo` budget, evicting cold entries immediately if shrunk.
  #[inline]
  pub fn set_mem_max_byte(&self, max_byte: usize) {
    self.inner.set_mem_max_byte(max_byte);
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
