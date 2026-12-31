//! Thread-local active driver shared by fine-grained hio crates.
//!
//! The facade runtime installs its platform driver around `block_on`, and fine
//! crates read it back without depending on the facade.

use core::{any::Any, mem};
use std::{cell::RefCell, rc::Rc};

thread_local! {
  /// Active driver handle installed for free I/O calls on this core thread.
  static CURRENT_DRIVER: RefCell<Option<Rc<dyn Any>>> = const { RefCell::new(None) };
}

/// Installs `driver` and returns the previously installed handle.
#[inline]
pub fn swap_current_driver(driver: Option<Rc<dyn Any>>) -> Option<Rc<dyn Any>> {
  CURRENT_DRIVER.with(|slot| mem::replace(&mut *slot.borrow_mut(), driver))
}

/// Returns the active driver when it matches concrete type `D`.
#[inline]
pub fn try_current_driver<D: 'static>() -> Option<Rc<D>> {
  CURRENT_DRIVER.with(|slot| {
    slot
      .borrow()
      .as_ref()
      .and_then(|driver| Rc::clone(driver).downcast::<D>().ok())
  })
}
