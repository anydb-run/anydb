//! Bounded module scope of one `serve` call or pinned worker core.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::cpu::GroupCache;

/// Lifecycle scope shared by the listeners of one event loop.
pub struct ModuleScope {
  /// One policy reader for all engines and listeners on this worker.
  pub(super) group_cache: RefCell<Option<Rc<GroupCache>>>,
}

impl Default for ModuleScope {
  fn default() -> Self {
    Self::new()
  }
}

impl ModuleScope {
  /// Creates an empty scope.
  pub fn new() -> Self {
    Self {
      group_cache: RefCell::new(None),
    }
  }
}
