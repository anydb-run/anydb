//! Bounded module scope of one `serve` call or pinned worker core.

/// Lifecycle scope shared by the listeners of one event loop.
pub struct ModuleScope;

impl Default for ModuleScope {
  fn default() -> Self {
    Self::new()
  }
}

impl ModuleScope {
  /// Creates an empty scope.
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}
