//! Bounded usage observation view shared with the admin endpoint.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_usage::UsageView;

/// Creates an empty bounded observation view with zero pending billing maps.
///
/// Replaces the legacy frame-by-frame loopback rollup task on worker core 0 so
/// business SQL execution never pays for node-wide usage aggregation.
#[must_use]
pub(crate) fn new_usage_view() -> Rc<RefCell<UsageView>> {
  Rc::new(RefCell::new(UsageView::new()))
}
