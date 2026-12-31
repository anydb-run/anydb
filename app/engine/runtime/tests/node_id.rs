//! Cluster-global compute-node identifier allocation.

use std::error;

use anydb_net::PID_NODE_MASK;
use anydb_runtime::runtime::unique_node_id;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn generated_node_ids_span_the_global_space_and_stay_pid_usable() -> TestResult {
  let mut id_li = Vec::new();
  for _ in 0..1_024 {
    let node_id = unique_node_id()?;
    assert_ne!(node_id, 0, "a zero node id is invalid");
    assert_ne!(
      node_id & PID_NODE_MASK,
      0,
      "a wire pid with a zero node field can never be valid"
    );
    id_li.push(node_id);
  }

  // A twelve-bit allocator collides inside a batch this size with near
  // certainty; a global allocator does not.
  id_li.sort_unstable();
  id_li.dedup();
  assert_eq!(id_li.len(), 1_024, "allocated node ids must be distinct");

  let wide_cnt = id_li.iter().filter(|id| **id > PID_NODE_MASK).count();
  assert!(
    wide_cnt > 1_000,
    "node ids must use the global space, not only the twelve-bit pid field"
  );
  Ok(())
}
