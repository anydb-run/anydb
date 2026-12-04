//! Persistence boundary for encoded usage rows.

use core::{cell::RefCell, future::Future};

use crate::{bucket::UsageRow, error::Result};

/// Writes encoded usage rows to their target keyspaces.
pub trait UsageStore {
  /// Writes every row, routing engine rows to `<prefix>_<engine>` and rollup
  /// rows to `<prefix>_sys`.
  fn put_li(&self, row_li: &[UsageRow]) -> impl Future<Output = Result<()>>;
}

/// In-core usage row buffer used by tests and single-core tools.
#[derive(Debug, Default)]
pub struct MemoryUsageStore {
  row_li: RefCell<Vec<UsageRow>>,
}

impl MemoryUsageStore {
  /// Creates an empty store.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Copies the buffered rows.
  #[must_use]
  pub fn row_li(&self) -> Vec<UsageRow> {
    self.row_li.borrow().clone()
  }

  /// Number of buffered rows.
  #[must_use]
  pub fn len(&self) -> usize {
    self.row_li.borrow().len()
  }

  /// Whether no row was buffered.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.row_li.borrow().is_empty()
  }
}

impl UsageStore for MemoryUsageStore {
  async fn put_li(&self, row_li: &[UsageRow]) -> Result<()> {
    self.row_li.borrow_mut().extend_from_slice(row_li);
    Ok(())
  }
}
