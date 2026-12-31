//! Per-core `!Send` unified I/O resource context (`CoreIoCtx`).
//!
//! Bundles one core's [`IoSched`] (`fs`), optional registered [`FixedBufPool`]
//! (`ext`), and [`NetCore`] (`net`) handle under a single `Rc` so every
//! storage, cache, and network consumer on that core shares one hard budget.

#[cfg(feature = "net")]
use core::cell::RefCell;
#[cfg(feature = "fs")]
use core::num::NonZeroU64;
use std::rc::Rc;

#[cfg(feature = "ext")]
use hio_buf::io_align;
#[cfg(feature = "ext")]
use hio_fs::FixedBufPool;
#[cfg(feature = "fs")]
use hio_fs::{DEFAULT_MAX_INFLIGHT_COST, IoClass, IoClassCfg, IoOpKind, IoPermitFut, IoSched};
#[cfg(feature = "net")]
use hio_net::NetBufPoolCfg;
#[cfg(feature = "ext")]
use hio_trait::FsExtDriver;

use super::PlatDriver;
#[cfg(feature = "net")]
use crate::net::NetCore;

/// Configuration for a core's unified [`CoreIoCtx`].
#[derive(Debug, Clone)]
pub struct CoreIoCtxCfg {
  /// Maximum weighted in-flight cost shared by `LATENCY`, `STREAMING`, and `BACKGROUND`.
  #[cfg(feature = "fs")]
  pub sched_max_cost: u64,
  /// Optional override for [`IoClass::LATENCY`].
  #[cfg(feature = "fs")]
  pub latency_cfg: Option<IoClassCfg>,
  /// Optional override for [`IoClass::STREAMING`].
  #[cfg(feature = "fs")]
  pub streaming_cfg: Option<IoClassCfg>,
  /// Optional override for [`IoClass::BACKGROUND`].
  #[cfg(feature = "fs")]
  pub background_cfg: Option<IoClassCfg>,
  /// Optional registered fixed-buffer slot count (`0` disables eager allocation).
  #[cfg(feature = "ext")]
  pub fixed_buf_slots: usize,
  /// Block size in bytes for each fixed buffer slot (rounded up to `io_align().max(4096)`).
  #[cfg(feature = "ext")]
  pub fixed_buf_block_size: usize,
  /// Optional managed receive buffer pool configuration for [`NetCore`].
  #[cfg(feature = "net")]
  pub net_buf_pool: Option<NetBufPoolCfg>,
}

impl Default for CoreIoCtxCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl CoreIoCtxCfg {
  /// Builds default per-core I/O resource settings.
  #[inline]
  pub const fn new() -> Self {
    Self {
      #[cfg(feature = "fs")]
      sched_max_cost: DEFAULT_MAX_INFLIGHT_COST,
      #[cfg(feature = "fs")]
      latency_cfg: None,
      #[cfg(feature = "fs")]
      streaming_cfg: None,
      #[cfg(feature = "fs")]
      background_cfg: None,
      #[cfg(feature = "ext")]
      fixed_buf_slots: 0,
      #[cfg(feature = "ext")]
      fixed_buf_block_size: 4096,
      #[cfg(feature = "net")]
      net_buf_pool: None,
    }
  }

  /// Sets the shared weighted in-flight budget for [`IoSched`].
  #[cfg(feature = "fs")]
  #[inline]
  pub const fn with_sched_max_cost(mut self, max_cost: u64) -> Self {
    self.sched_max_cost = max_cost;
    self
  }

  /// Sets an explicit [`IoClassCfg`] for `LATENCY`, `STREAMING`, or `BACKGROUND`.
  #[cfg(feature = "fs")]
  #[inline]
  pub fn with_class_cfg(mut self, class: IoClass, cfg: IoClassCfg) -> Self {
    match class {
      IoClass::LATENCY => self.latency_cfg = Some(cfg),
      IoClass::STREAMING => self.streaming_cfg = Some(cfg),
      IoClass::BACKGROUND => self.background_cfg = Some(cfg),
      _ => {}
    }
    self
  }

  /// Enables per-core registered fixed buffers with `slots` blocks of `block_size` bytes.
  #[cfg(feature = "ext")]
  #[inline]
  pub const fn with_fixed_buf(mut self, slots: usize, block_size: usize) -> Self {
    self.fixed_buf_slots = slots;
    self.fixed_buf_block_size = block_size;
    self
  }

  /// Configures the per-core managed receive buffer pool used by [`NetCore`].
  #[cfg(feature = "net")]
  #[inline]
  pub const fn with_net_buf_pool(mut self, cfg: NetBufPoolCfg) -> Self {
    self.net_buf_pool = Some(cfg);
    self
  }
}

#[cfg(feature = "ext")]
#[inline]
const fn round_up(val: usize, align: usize) -> usize {
  if align <= 1 {
    return val;
  }
  let rem = val & (align - 1);
  if rem == 0 { val } else { val + (align - rem) }
}

struct CoreIoInner {
  driver: Rc<PlatDriver>,
  #[cfg(feature = "fs")]
  io_sched: Rc<IoSched>,
  #[cfg(feature = "ext")]
  fixed_pool: Option<FixedBufPool<PlatDriver>>,
  #[cfg(feature = "net")]
  net_buf_pool: Option<NetBufPoolCfg>,
  #[cfg(feature = "net")]
  net_core: RefCell<Option<NetCore>>,
}

/// Per-core `!Send` handle owning one core's shared I/O scheduler and buffer pools.
///
/// Cloning increments only a single-threaded `Rc` count, so every consumer on a
/// core draws from the same hard budget without locks or atomics.
#[derive(Clone)]
pub struct CoreIoCtx {
  inner: Rc<CoreIoInner>,
}

impl CoreIoCtx {
  /// Constructs a new unified context bound to `driver`.
  pub fn new(driver: Rc<PlatDriver>, cfg: &CoreIoCtxCfg) -> Self {
    let _ = cfg;
    #[cfg(feature = "fs")]
    let io_sched = {
      let sched =
        NonZeroU64::new(cfg.sched_max_cost).map_or_else(IoSched::with_default, IoSched::new);
      if let Some(c) = cfg.latency_cfg {
        sched.set_class_cfg(IoClass::LATENCY, c);
      }
      if let Some(c) = cfg.streaming_cfg {
        sched.set_class_cfg(IoClass::STREAMING, c);
      }
      if let Some(c) = cfg.background_cfg {
        sched.set_class_cfg(IoClass::BACKGROUND, c);
      }
      Rc::new(sched)
    };
    #[cfg(feature = "ext")]
    let fixed_pool = if cfg.fixed_buf_slots > 0 && driver.fixed_buf() {
      let align = io_align().max(4096);
      let block_size = round_up(cfg.fixed_buf_block_size.max(align), align);
      FixedBufPool::new(Rc::clone(&driver), cfg.fixed_buf_slots, block_size).ok()
    } else {
      None
    };
    Self {
      inner: Rc::new(CoreIoInner {
        driver,
        #[cfg(feature = "fs")]
        io_sched,
        #[cfg(feature = "ext")]
        fixed_pool,
        #[cfg(feature = "net")]
        net_buf_pool: cfg.net_buf_pool,
        #[cfg(feature = "net")]
        net_core: RefCell::new(None),
      }),
    }
  }

  /// Borrows the underlying platform driver owned by this core.
  #[inline]
  pub fn driver(&self) -> &Rc<PlatDriver> {
    &self.inner.driver
  }

  /// Reports whether `other` shares the exact same underlying per-core resources.
  #[inline]
  pub fn ptr_eq(&self, other: &Self) -> bool {
    Rc::ptr_eq(&self.inner, &other.inner)
  }

  /// Borrows this core's shared [`IoSched`].
  #[cfg(feature = "fs")]
  #[inline]
  pub fn io_sched(&self) -> &Rc<IoSched> {
    &self.inner.io_sched
  }

  /// Acquires admission from the shared per-core [`IoSched`].
  ///
  /// Dropping the returned future or permit returns 100% of its cost quota.
  #[cfg(feature = "fs")]
  #[inline]
  pub fn acquire_io(&self, class: IoClass, kind: IoOpKind, byte_cnt: usize) -> IoPermitFut<'_> {
    self.inner.io_sched.acquire(class, kind, byte_cnt)
  }

  /// Borrows this core's optional registered [`FixedBufPool`].
  #[cfg(feature = "ext")]
  #[inline]
  pub fn fixed_pool(&self) -> Option<&FixedBufPool<PlatDriver>> {
    self.inner.fixed_pool.as_ref()
  }

  /// Returns this core's shared [`NetCore`] handle, reusing the runtime cache when active.
  #[cfg(feature = "net")]
  #[inline]
  pub fn net_core(&self) -> NetCore {
    if let Some(active) = super::try_current_net_core()
      && Rc::ptr_eq(active.driver_rc(), &self.inner.driver)
    {
      return active;
    }
    let mut slot = self.inner.net_core.borrow_mut();
    slot
      .get_or_insert_with(|| match self.inner.net_buf_pool {
        Some(cfg) => NetCore::with_pool_cfg(Rc::clone(&self.inner.driver), cfg),
        None => NetCore::new(Rc::clone(&self.inner.driver)),
      })
      .clone()
  }
}
