//! Shared aggregate support: exact averages over an arbitrary-precision
//! numeric state, plus the state type itself.

use std::mem::take;

use pgrx::{AnyNumeric, PostgresType};
use serde::{Deserialize, Serialize};

use crate::error;

/// Running count and sum for the `avg` aggregates.
#[derive(Debug, Default, Serialize, Deserialize, PostgresType)]
pub struct AvgState {
  /// Number of non-null input values.
  pub count: i64,
  /// Exact sum of the values seen so far.
  pub sum: AnyNumeric,
}

impl AvgState {
  /// Adds one value to the running state.
  pub fn push(&mut self, value: AnyNumeric) {
    self.count = self
      .count
      .checked_add(1)
      .unwrap_or_else(|| error::out_of_range());
    self.sum = take(&mut self.sum) + value;
  }
}

/// Finalizes an `avg` aggregate; an empty input yields SQL NULL.
#[pgrx::pg_extern(immutable, parallel_safe)]
fn avg_final(state: Option<AvgState>) -> Option<AnyNumeric> {
  state.and_then(|state| {
    if state.count == 0 {
      None
    } else {
      Some(state.sum / AnyNumeric::from(state.count))
    }
  })
}
