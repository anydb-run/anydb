//! Backend process-id allocation and the frozen wire field layout.

use anydb_net::{
  CancelHub, PID_NODE_MASK, PID_SEQ_MASK, encode_pid, is_local_pid, is_valid_session_pid, pid_core,
  pid_is_broadcast, pid_node_id,
};
use anydb_pg_server::PidAlloc;

#[test]
fn embeds_node_and_core_in_positive_31_bit_pids() {
  let (hub, _port_li) = CancelHub::new(4).expect("valid core count");
  for core in 0..4 {
    let mut alloc = PidAlloc::new(core, 7).expect("valid pid allocator");
    for _ in 0..16 {
      let pid = alloc.next(|_| false).expect("pid");
      assert!(pid > 0, "pid {pid} must be positive");
      assert!(pid <= i32::MAX as u32, "pid {pid} must fit a signed int4");
      assert_eq!(hub.owner_of(pid), core);
      assert_eq!(pid_node_id(pid), 7);
      assert_eq!(pid_core(pid), core);
      assert!(is_local_pid(7, pid));
      assert!(!is_local_pid(8, pid));
      assert!(is_valid_session_pid(pid));
    }
  }
}

#[test]
fn heterogeneous_core_counts_decode_the_same_pid() {
  // A pid allocated on core six of an eight-core node is still decoded by a
  // four-core hub: the owner lives in its own field instead of a modulo of the
  // receiver's width.
  let (small, _small_port_li) = CancelHub::new(4).expect("valid core count");
  let (large, _large_port_li) = CancelHub::new(8).expect("valid core count");
  let mut alloc = PidAlloc::new(6, 9).expect("valid pid allocator");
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
  let mut node_a = PidAlloc::new(0, 1).expect("valid pid allocator");
  let mut node_b = PidAlloc::new(0, 2).expect("valid pid allocator");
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
  let mut alloc = PidAlloc::new(1, 4).expect("valid pid allocator");
  for _ in 0..(PID_SEQ_MASK + 1) {
    let pid = alloc.next(|_| false).expect("pid");
    assert_ne!(pid, encode_pid(4, 1, 0), "sequence zero is reserved");
    assert!(!pid_is_broadcast(pid));
  }
}

#[test]
fn exhaustion_reports_instead_of_reusing_a_live_pid() {
  let mut alloc = PidAlloc::new(0, 3).expect("valid pid allocator");
  assert!(alloc.next(|_| true).is_none());
}

#[test]
fn rejects_node_and_core_outside_the_wire_fields() {
  assert_eq!(PID_NODE_MASK, 4095);
  for node in [0, 4096, 4097, u32::MAX] {
    assert!(
      PidAlloc::new(0, node).is_err(),
      "node id {node} must be rejected instead of truncated"
    );
  }
  for core in [64, 65, usize::MAX] {
    assert!(
      PidAlloc::new(core, 1).is_err(),
      "core {core} must be rejected instead of truncated"
    );
  }
}

#[test]
fn rejects_hub_width_outside_the_wire_core_field() {
  assert_eq!(anydb_net::PID_CORE_CNT, 64);
  assert!(CancelHub::new(0).is_err());
  assert!(CancelHub::new(65).is_err());
  assert!(CancelHub::new(64).is_ok());
}

#[test]
fn rejects_invalid_wire_pids() {
  let node = 5;
  let session = encode_pid(node, 6, 1);
  let broadcast = encode_pid(node, 0, 0);
  assert!(is_valid_session_pid(session));
  assert!(!is_valid_session_pid(broadcast));
  // A negative wire value, a zero node field and a zero pid never name a
  // session.
  assert!(!is_valid_session_pid(u32::MAX));
  assert!(!is_valid_session_pid(encode_pid(0, 1, 1)));
  assert!(!is_valid_session_pid(0));
  assert!(pid_is_broadcast(broadcast));
  assert!(!pid_is_broadcast(session));
  assert!(!pid_is_broadcast(u32::MAX));
}
