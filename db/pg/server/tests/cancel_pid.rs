//! Backend process-id allocation and routing.

use anydb_net::CancelHub;
use anydb_pg_server::{PID_NODE_MASK, PidAlloc, is_local_pid, pid_node_id};

#[test]
fn embeds_node_id_in_positive_31_bit_pids() {
  let (hub, _port_li) = CancelHub::new(4);
  for core in 0..4 {
    let mut alloc = PidAlloc::new(core, 7);
    for _ in 0..16 {
      let pid = alloc.next(Some(&hub), |_| false);
      assert!(pid > 0, "pid {pid} must be positive");
      assert!(pid <= i32::MAX as u32, "pid {pid} must fit a signed int4");
      assert_eq!(hub.owner_of(pid), core);
      assert_eq!(pid_node_id(4, pid), Some(7));
      assert!(is_local_pid(4, 7, pid));
      assert!(!is_local_pid(4, 8, pid));
    }
  }
}

#[test]
fn nodes_allocate_disjoint_pid_spaces() {
  let (hub, _port_li) = CancelHub::new(1);
  let mut node_a = PidAlloc::new(0, 1);
  let mut node_b = PidAlloc::new(0, 2);
  let pid_a = node_a.next(Some(&hub), |_| false);
  let pid_b = node_b.next(Some(&hub), |_| false);
  assert_ne!(pid_a, pid_b);
  assert!(is_local_pid(1, 1, pid_a));
  assert!(!is_local_pid(1, 1, pid_b));
  assert_eq!(hub.owner_of(pid_a), 0);
  assert_eq!(hub.owner_of(pid_b), 0);
}

#[test]
fn allocates_without_a_hub() {
  let mut alloc = PidAlloc::new(0, 5);
  let pid = alloc.next(None, |_| false);
  assert!(pid > 0 && pid <= i32::MAX as u32);
  assert_eq!(pid_node_id(1, pid), Some(5));
  assert!(is_local_pid(1, 5, pid));
}

#[test]
fn node_id_wraps_to_the_wire_field() {
  assert_eq!(PID_NODE_MASK, 1023);
  assert_eq!(pid_node_id(1, 0), None);
  assert_eq!(pid_node_id(1, i32::MAX as u32 + 1), None);
  let (hub, _port_li) = CancelHub::new(1);
  let mut alloc = PidAlloc::new(0, 1025);
  let pid = alloc.next(Some(&hub), |_| false);
  assert_eq!(pid_node_id(1, pid), Some(1));
  assert!(is_local_pid(1, 1, pid));
  assert!(!is_local_pid(1, 2, pid));
}
