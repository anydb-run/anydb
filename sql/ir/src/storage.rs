//! Typed schema options that MariaDB attaches to a table definition.
//!
//! `AUTO_INCREMENT` and `ENGINE=` used to be re-derived from rendered SQL text
//! after parsing. Keeping them typed lets the binder copy the storage engine
//! and the identity seed without scanning the statement again.

use crate::Ident;

/// `AUTO_INCREMENT` seed and step of a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AutoIncrement {
  /// First value handed to the identity column.
  pub start: u64,
  /// Value added for every later row.
  pub increment: u64,
}

impl Default for AutoIncrement {
  fn default() -> Self {
    Self {
      start: 1,
      increment: 1,
    }
  }
}

impl AutoIncrement {
  /// Builds a seed and step pair.
  pub const fn new(start: u64, increment: u64) -> Self {
    Self { start, increment }
  }
}

/// Storage options declared by `CREATE TABLE ... ENGINE= ... AUTO_INCREMENT=`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StorageOption {
  /// Declared storage engine; `None` keeps the server default.
  pub engine: Option<Ident>,
  /// Declared identity seed and step.
  pub auto_increment: Option<AutoIncrement>,
}

impl StorageOption {
  /// Records the storage engine.
  #[must_use]
  pub fn with_engine(mut self, engine: Ident) -> Self {
    self.engine = Some(engine);
    self
  }

  /// Records the identity seed and step.
  #[must_use]
  pub const fn with_auto_increment(mut self, auto_increment: AutoIncrement) -> Self {
    self.auto_increment = Some(auto_increment);
    self
  }

  /// Whether neither option was declared.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.engine.is_none() && self.auto_increment.is_none()
  }
}
