//! Hot plan types stay compact enough for cache-resident plans.

use core::mem::size_of;

use anydb_plan::{Error, ir::PlanNode};

#[test]
fn plan_node_stays_within_one_cache_line_slice() {
  assert!(
    size_of::<PlanNode>() <= 32,
    "PlanNode grew to {} bytes",
    size_of::<PlanNode>()
  );
}

#[test]
fn plan_error_is_small_enough_for_a_result() {
  assert!(
    size_of::<Error>() <= 24,
    "plan Error grew to {} bytes",
    size_of::<Error>()
  );
}
