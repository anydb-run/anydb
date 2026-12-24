//! Thin AnyDB adapter over `hio_cache::HybridCache` and `RegionCache`.

use core::cell::RefCell;
use std::{rc::Rc, str::from_utf8};

use anydb_spi_cache::{BlockKey as SpiBlockKey, CacheResult};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, RangeSpec};
use hio_cache::{
  AdmissionPicker, CacheStats, DiskCacheResult, HybridCache as HioHybridCache, HybridCfg,
  RangeLoader, RegionCache, RegionCfg,
};
use hio_ctrl::SingleFlight;
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashMapExt};

use crate::spi::HybridBlock;

pub(crate) type FlightKey = (SpiBlockKey, u64);
pub(crate) type FlightSlot = Rc<RefCell<Option<CacheResult<HybridBlock>>>>;

pub(crate) struct KeyFlightState {
  pub(crate) cur_gen: u64,
  pub(crate) active_cnt: usize,
}

pub(crate) struct FlightEntry {
  pub(crate) slot: FlightSlot,
  pub(crate) invalidated: bool,
}

pub(crate) struct SpiState {
  pub(crate) key_flights: HashMap<SpiBlockKey, KeyFlightState>,
  pub(crate) active_flights: HashMap<FlightKey, FlightEntry>,
  pub(crate) next_gen: u64,
  pub(crate) hits: u64,
  pub(crate) misses: u64,
  pub(crate) admit_reject_cnt: u64,
  pub(crate) singleflight_join_cnt: u64,
}

impl SpiState {
  fn new() -> Self {
    Self {
      key_flights: HashMap::new(),
      active_flights: HashMap::new(),
      next_gen: 0,
      hits: 0,
      misses: 0,
      admit_reject_cnt: 0,
      singleflight_join_cnt: 0,
    }
  }
}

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
pub struct HybridCache<O, D: FsExtDriver> {
  pub(crate) inner: HioHybridCache<ObjRangeLoader<O>, D>,
  pub(crate) spi: Rc<RefCell<SpiState>>,
  pub(crate) flight: Rc<SingleFlight<FlightKey>>,
}

impl<O, D: FsExtDriver> Clone for HybridCache<O, D> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      spi: Rc::clone(&self.spi),
      flight: Rc::clone(&self.flight),
    }
  }
}

impl<O: ObjStore, D: FsExtDriver> HybridCache<O, D> {
  /// Constructs a hybrid cache combining memory `S3Fifo`, disk `RegionCache`, and `obj`.
  pub fn new(mem_max_byte: usize, disk: RegionCache<D>, obj: O) -> Self {
    Self {
      inner: HioHybridCache::new(mem_max_byte, disk, ObjRangeLoader(obj)),
      spi: Rc::new(RefCell::new(SpiState::new())),
      flight: Rc::new(SingleFlight::new()),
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
      spi: Rc::new(RefCell::new(SpiState::new())),
      flight: Rc::new(SingleFlight::new()),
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

  /// Drains pending async NVMe writes and flushes the underlying `RegionCache`.
  #[inline]
  pub async fn drain_writes(&self) -> usize {
    self.inner.drain_writes().await
  }

  /// Number of keys currently tracked in active singleflight metadata.
  #[must_use]
  pub fn tracked_flight_cnt(&self) -> usize {
    let spi = self.spi.borrow();
    spi.key_flights.len().max(spi.active_flights.len())
  }
}
