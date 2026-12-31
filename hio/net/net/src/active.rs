//! Thread-local network-core cache shared by every fine-grained hio crate.
//!
//! A core thread may drive several subsystems on one platform driver. Keeping
//! the [`NetCore`] of the active driver here lets them all share one buffer
//! pool instead of each crate caching its own copy. Entries are keyed by the
//! active driver identity, so a different driver on the same thread never
//! observes a stale core.

use core::{any::Any, cell::RefCell};
use std::rc::{Rc, Weak};

use hio_exec::try_current_driver;
use hio_trait::NetDriver;

use crate::{NetBufPoolCfg, NetCore};

/// Driver-bound identity of a cached entry.
type DriverKey = Weak<dyn Any>;

/// Cache belonging to the driver active on this thread.
///
/// The payload is type-erased because `hio_net` does not know the platform
/// driver type compiled by its callers; every lookup checks the concrete type
/// before cloning the stored [`NetCore`].
pub struct NetCoreCache {
  /// Driver the entry was built for, used to reject stale entries.
  driver: Option<DriverKey>,
  /// Stored core, type-erased to `NetCore<D>`.
  core: Option<Box<dyn Any>>,
  /// Buffer-pool configuration used when the stored core is created lazily.
  pool_cfg: Option<NetBufPoolCfg>,
}

impl NetCoreCache {
  /// Creates an empty cache.
  #[inline]
  pub const fn new() -> Self {
    Self {
      driver: None,
      core: None,
      pool_cfg: None,
    }
  }

  /// Creates an empty cache whose first core uses `pool_cfg`.
  #[inline]
  pub const fn with_pool_cfg(pool_cfg: Option<NetBufPoolCfg>) -> Self {
    Self {
      driver: None,
      core: None,
      pool_cfg,
    }
  }

  /// Whether the cached core belongs to `driver`, or the cache holds no core.
  fn owned_by(&self, driver: &Rc<dyn Any>) -> bool {
    match &self.driver {
      Some(weak) => weak
        .upgrade()
        .is_some_and(|cached| Rc::ptr_eq(&cached, driver)),
      None => true,
    }
  }
}

impl Default for NetCoreCache {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

thread_local! {
  /// Network core cached for the active driver on this core thread.
  static NET_CORE: RefCell<NetCoreCache> = const { RefCell::new(NetCoreCache::new()) };
}

/// Installs `cache` as the thread-local network-core cache and returns the
/// previous one.
#[inline]
pub fn swap_active_net_core_cache(cache: NetCoreCache) -> NetCoreCache {
  NET_CORE.with(|slot| slot.replace(cache))
}

/// Resets the thread-local cache when it belongs to `driver`, and installs
/// `pool_cfg` when no core has been built yet.
///
/// Called by a runtime that installs an active driver so a later lazy lookup
/// sees the runtime's pool configuration while sequential runs of the same
/// driver keep their existing core.
#[inline]
pub fn ensure_active_net_core_cache<D: NetDriver + 'static>(pool_cfg: Option<NetBufPoolCfg>) {
  let Some(driver) = try_current_driver::<D>() else {
    return;
  };
  let driver_any: Rc<dyn Any> = Rc::clone(&driver) as Rc<dyn Any>;
  NET_CORE.with(|slot| {
    let mut slot = slot.borrow_mut();
    if !slot.owned_by(&driver_any) {
      *slot = NetCoreCache::new();
    }
    if slot.core.is_none() {
      slot.driver = Some(Rc::downgrade(&driver_any));
      slot.pool_cfg = pool_cfg;
    }
  });
}

/// Drops the thread-local cache when it belongs to `driver`.
///
/// The cache keeps the driver alive through its [`NetCore`], so an owning
/// runtime must call this before its driver is dropped. A cache built from a
/// different driver is left untouched.
#[inline]
pub fn release_active_net_core<D: NetDriver + 'static>(driver: &Rc<D>) {
  let driver_any: Rc<dyn Any> = Rc::clone(driver) as Rc<dyn Any>;
  NET_CORE.with(|slot| {
    let mut slot = slot.borrow_mut();
    if slot.owned_by(&driver_any) {
      *slot = NetCoreCache::new();
    }
  });
}

/// Returns the [`NetCore`] of the active driver on this thread.
///
/// The core is created lazily on the first call for a driver and shared by
/// every later caller on the same core thread, including other fine-grained
/// crates. `None` means no driver of type `D` is active.
#[inline]
pub fn try_current_net_core<D: NetDriver + 'static>() -> Option<NetCore<D>> {
  let driver = try_current_driver::<D>()?;
  let driver_any: Rc<dyn Any> = Rc::clone(&driver) as Rc<dyn Any>;
  Some(NET_CORE.with(|slot| {
    let mut slot = slot.borrow_mut();
    let owned = slot.owned_by(&driver_any);
    if owned
      && let Some(core) = slot
        .core
        .as_ref()
        .and_then(|core| core.downcast_ref::<NetCore<D>>())
    {
      return core.clone();
    }
    let pool_cfg = if owned { slot.pool_cfg } else { None };
    let core = match pool_cfg {
      Some(cfg) => NetCore::with_pool_cfg(Rc::clone(&driver), cfg),
      None => NetCore::new(Rc::clone(&driver)),
    };
    *slot = NetCoreCache {
      driver: Some(Rc::downgrade(&driver_any)),
      core: Some(Box::new(core.clone())),
      pool_cfg,
    };
    core
  }))
}
