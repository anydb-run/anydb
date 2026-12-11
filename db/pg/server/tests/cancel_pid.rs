//! Backend process-id allocation and the frozen wire field layout.

use anydb_net::{
  CancelHub, PID_NODE_MASK, PID_SEQ_MASK, encode_pid, is_local_pid, pid_core, pid_node_id,
};
use anydb_pg_server::PidAlloc;

#[test]
fn embeds_node_and_core_in_positive_31_bit_pids() {
  let (hub, _port_li) = CancelHub::new(4);
  for core in 0..4 {
    let mut alloc = PidAlloc::new(core, 7);
    for _ in 0..16 {
      let pid = alloc.next(|_| false).expect("pid");
      assert!(pid > 0, "pid {pid} must be positive");
      assert!(pid <= i32::MAX as u32, "pid {pid} must fit a signed int4");
      assert_eq!(hub.owner_of(pid), core);
      assert_eq!(pid_node_id(pid), 7);
      assert_eq!(pid_core(pid), core);
      assert!(is_local_pid(7, pid));
      assert!(!is_local_pid(8, pid));
    }
  }
}

#[test]
fn heterogeneous_core_counts_decode_the_same_pid() {
  // A pid allocated on core six of an eight-core node is still decoded by a
  // four-core hub: the owner lives in its own field instead of a modulo of the
  // receiver's width.
  let (small, _small_port_li) = CancelHub::new(4);
  let (large, _large_port_li) = CancelHub::new(8);
  let mut alloc = PidAlloc::new(6, 9);
  let pid = alloc.next(|_| false).expect("pid");
  assert_eq!(pid_core(pid), 6);
  assert_eq!(pid_node_id(pid), 9);
  assert_eq!(small.owner_of(pid), 6);
  assert_eq!(large.owner_of(pid), 6);
  assert!(is_local_pid(9, pid));
  assert!(!is_local_pid(10, pid));
}

#[test]
fn nodes_allocate_disjoint_pid_spaces() {
  let mut node_a = PidAlloc::new(0, 1);
  let mut node_b = PidAlloc::new(0, 2);
  let pid_a = node_a.next(|_| false).expect("pid");
  let pid_b = node_b.next(|_| false).expect("pid");
  assert_ne!(pid_a, pid_b);
  assert!(is_local_pid(1, pid_a));
  assert!(!is_local_pid(1, pid_b));
  assert_eq!(pid_node_id(pid_a), 1);
  assert_eq!(pid_node_id(pid_b), 2);
}

#[test]
fn never_issues_the_broadcast_sequence() {
  let mut alloc = PidAlloc::new(1, 4);
  for _ in 0..(PID_SEQ_MASK + 1) {
    let pid = alloc.next(|_| false).expect("pid");
    assert_ne!(pid, encode_pid(4, 1, 0), "sequence zero is reserved");
  }
}

#[test]
fn exhaustion_reports_instead_of_reusing_a_live_pid() {
  let mut alloc = PidAlloc::new(0, 3);
  assert!(alloc.next(|_| true).is_none());
}

#[test]
fn node_id_wraps_to_the_wire_field() {
  assert_eq!(PID_NODE_MASK, 4095);
  let mut alloc = PidAlloc::new(0, 4097);
  let pid = alloc.next(|_| false).expect("pid");
  assert_eq!(pid_node_id(pid), 1);
  assert!(is_local_pid(1, pid));
  assert!(!is_local_pid(2, pid));
}
