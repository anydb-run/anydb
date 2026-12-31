//! Thread-local resolver cache shared by every fine-grained hio crate.
//!
//! A core thread may drive several subsystems on one platform driver. Keeping
//! the [`Resolver`] of the active driver here lets them all share one answer
//! cache and one parsed system configuration instead of each crate caching its
//! own copy. Entries are keyed by the active driver identity, so a different
//! driver on the same thread never observes a stale resolver.

use core::{any::Any, cell::RefCell};
use std::rc::{Rc, Weak};

use hio_exec::try_current_driver;
use hio_trait::UdpDriver;

use crate::{DnsCfg, Resolver, load_system_cfg};

/// Driver-bound identity of a cached resolver.
type DriverKey = Weak<dyn Any>;

/// Cache belonging to the driver active on this thread.
///
/// The payload is type-erased because `hio_dns` does not know the platform
/// driver type compiled by its callers; every lookup checks the concrete type
/// before cloning the stored [`Resolver`].
pub struct ResolverCache {
  /// Driver the entry was built for, used to reject stale entries.
  driver: Option<DriverKey>,
  /// Stored resolver, type-erased to `Resolver<D>`.
  resolver: Option<Box<dyn Any>>,
}

impl ResolverCache {
  /// Creates an empty cache.
  #[inline]
  pub const fn new() -> Self {
    Self {
      driver: None,
      resolver: None,
    }
  }

  /// Whether the cached resolver belongs to `driver`, or the cache is empty.
  fn owned_by(&self, driver: &Rc<dyn Any>) -> bool {
    match &self.driver {
      Some(weak) => weak
        .upgrade()
        .is_some_and(|cached| Rc::ptr_eq(&cached, driver)),
      None => true,
    }
  }
}

impl Default for ResolverCache {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

thread_local! {
  /// Resolver cached for the active driver on this core thread.
  static RESOLVER: RefCell<ResolverCache> = const { RefCell::new(ResolverCache::new()) };
}

/// Installs `cache` as the thread-local resolver cache and returns the
/// previous one.
#[inline]
pub fn swap_active_resolver_cache(cache: ResolverCache) -> ResolverCache {
  RESOLVER.with(|slot| slot.replace(cache))
}

/// Drops a cached resolver built for a different driver than the active one.
///
/// Called by a runtime while entering a driver so a cache left by another
/// runtime does not keep that driver alive.
#[inline]
pub fn ensure_active_resolver_cache<D: UdpDriver + 'static>() {
  let Some(driver) = try_current_driver::<D>() else {
    return;
  };
  let driver_any: Rc<dyn Any> = Rc::clone(&driver) as Rc<dyn Any>;
  RESOLVER.with(|slot| {
    let mut slot = slot.borrow_mut();
    if slot.resolver.is_some() && !slot.owned_by(&driver_any) {
      *slot = ResolverCache::new();
    }
  });
}

/// Drops the thread-local cache when it belongs to `driver`.
///
/// The cache keeps the driver alive through its resolver, so an owning runtime
/// must call this before its driver is dropped. A cache built from a different
/// driver is left untouched.
#[inline]
pub fn release_active_resolver<D: UdpDriver + 'static>(driver: &Rc<D>) {
  let driver_any: Rc<dyn Any> = Rc::clone(driver) as Rc<dyn Any>;
  RESOLVER.with(|slot| {
    let mut slot = slot.borrow_mut();
    if slot.resolver.is_none() || slot.owned_by(&driver_any) {
      *slot = ResolverCache::new();
    }
  });
}

/// Returns the [`Resolver`] of the active driver on this thread.
///
/// The resolver wraps the shared [`hio_net::NetCore`] of the active driver and parses
/// the host's system configuration once. It is created lazily on the first call
/// for a driver and shared by every later caller on the same core thread,
/// including other fine-grained crates. `None` means no driver of type `D` is
/// active.
#[inline]
pub fn try_current_resolver<D: UdpDriver + 'static>() -> Option<Resolver<D>> {
  let core = hio_net::try_current_net_core::<D>()?;
  let driver: Rc<D> = Rc::clone(core.driver_rc());
  let driver_any: Rc<dyn Any> = driver as Rc<dyn Any>;
  Some(RESOLVER.with(|slot| {
    let mut slot = slot.borrow_mut();
    let owned = slot.owned_by(&driver_any);
    if owned
      && let Some(resolver) = slot
        .resolver
        .as_ref()
        .and_then(|resolver| resolver.downcast_ref::<Resolver<D>>())
    {
      return resolver.clone();
    }
    let mut cfg = DnsCfg::new();
    load_system_cfg(&mut cfg);
    let resolver = Resolver::new(core, cfg);
    *slot = ResolverCache {
      driver: Some(Rc::downgrade(&driver_any)),
      resolver: Some(Box::new(resolver.clone())),
    };
    resolver
  }))
}
