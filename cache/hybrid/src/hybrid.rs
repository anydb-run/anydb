//! Thin AnyDB adapter over `hio_cache::HybridCache` and `RegionCache`.

use std::{rc::Rc, str::from_utf8};

use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, RangeSpec};
use hio_cache::{
  AdmissionPicker, AlwaysAdmit, CacheStats, DiskCacheResult, HybridCache as HioHybridCache,
  HybridCfg, RangeLoader, RegionCache, RegionCfg,
};
use hio_trait::FsExtDriver;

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

/// Per-core `!Send` two-tier cache over `ObjStore` with zero-copy `AlignedBuf`
/// ownership and unified [`anydb_spi_cache::BlockCache`] singleflight support.
pub struct HybridCache<O, D: FsExtDriver, A: AdmissionPicker = Rc<dyn AdmissionPicker>> {
  pub(crate) inner: HioHybridCache<ObjRangeLoader<O>, D, A>,
}

impl<O, D: FsExtDriver, A: AdmissionPicker> Clone for HybridCache<O, D, A> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
    }
  }
}

impl<O: ObjStore, D: FsExtDriver> HybridCache<O, D, Rc<dyn AdmissionPicker>> {
  /// Constructs a hybrid cache combining memory `S3Fifo`, disk `RegionCache`, and `obj`.
  pub fn new(mem_max_byte: usize, disk: RegionCache<D>, obj: O) -> Self {
    Self::with_cfg(
      HybridCfg::new(mem_max_byte),
      disk,
      obj,
      Rc::new(AlwaysAdmit),
    )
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
}

impl<O: ObjStore, D: FsExtDriver, A: AdmissionPicker + 'static> HybridCache<O, D, A> {
  /// Constructs a hybrid cache with explicit configuration and static zero-vtable admission.
  pub fn with_static_cfg(
    cfg: HybridCfg,
    disk: RegionCache<D>,
    obj: O,
    admission: A,
  ) -> Self {
    Self {
      inner: HioHybridCache::with_cfg(cfg, disk, ObjRangeLoader(obj), admission),
    }
  }

  /// Snapshot of hit, fetch, coalescing, admission, and background write counters.
  #[must_use]
  pub fn stats(&self) -> CacheStats {
    self.inner.stats()
  }

  /// Underlying NVMe [`RegionCache`] reference.
  #[must_use]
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

  /// Number of keys currently tracked in active singleflight metadata.
  #[must_use]
  pub fn tracked_flight_cnt(&self) -> usize {
    self.inner.tracked_flight_cnt()
  }
}
