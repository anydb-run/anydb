//! Fired-trigger accessor shared by the dispatch and transition tests.

use crate::support::MockHost;

impl MockHost {
  /// Names of the triggers that fired, in order.
  pub fn fired_name_li(&self) -> Vec<&str> {
    self.call_li.iter().map(|(name, _)| name.as_str()).collect()
  }
}
