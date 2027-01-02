//! Frozen wire pid layout: node/core/sequence round trips and capacity.

use anydb_net::{
  CancelHub, PID_CORE_BITS, PID_CORE_CNT, PID_CORE_MASK, PID_NODE_BITS, PID_NODE_MASK,
  PID_SEQ_BITS, PID_SEQ_MASK, encode_pid, is_local_pid, is_valid_session_pid, pid_core,
  pid_is_broadcast, pid_node_id,
};
use hio_conn::Error;

#[test]
fn one_core_outgrows_the_legacy_sequence_field() {
  // The legacy layout gave each core 8,191 sequences, which capped a 64-core
  // machine at 524,224 sessions. The wider sequence lifts a single core well
  // past that ceiling before any other core contributes.
  assert_eq!(PID_SEQ_BITS, 17);
  assert_eq!(PID_SEQ_MASK, 131_071);
  let pid = encode_pid(1, 0, PID_SEQ_MASK);
  assert!(pid > 0, "pid {pid} must stay positive");
  assert!(pid <= i32::MAX as u32, "pid {pid} must fit a signed int4");
  assert_eq!(pid_node_id(pid), 1);
  assert_eq!(pid_core(pid), 0);
  assert!(is_valid_session_pid(pid));
}

#[test]
fn one_node_addresses_a_million_sessions() {
  let per_node = PID_CORE_CNT * (PID_SEQ_MASK as usize + 1);
  assert!(
    per_node >= 1_000_000,
    "one node addresses {per_node} sessions"
  );
  let widest = encode_pid(PID_NODE_MASK, PID_CORE_MASK as usize, PID_SEQ_MASK);
  assert!(widest <= i32::MAX as u32);
  assert_eq!(
    PID_NODE_BITS + PID_CORE_BITS + PID_SEQ_BITS,
    31,
    "the three fields must fill the positive 31-bit wire domain"
  );
}

#[test]
fn every_field_round_trips_across_the_width() {
  for node in [1, 2, PID_NODE_MASK] {
    for core in [0_usize, 1, PID_CORE_MASK as usize] {
      for seq in [1_u32, 2, PID_SEQ_MASK] {
        let pid = encode_pid(node, core, seq);
        assert_eq!(pid_node_id(pid), node);
        assert_eq!(pid_core(pid), core);
        assert!(is_local_pid(node, pid));
        let other = if node == PID_NODE_MASK { 1 } else { node + 1 };
        assert!(!is_local_pid(other, pid));
        assert!(is_valid_session_pid(pid));
        assert!(!pid_is_broadcast(pid));
      }
    }
  }
}

#[test]
fn hub_accepts_the_widest_core_field() {
  let (hub, _port_li) = CancelHub::new(PID_CORE_CNT).expect("widest hub");
  assert_eq!(hub.core_cnt(), PID_CORE_CNT);
  let pid = hub
    .pid_for(PID_CORE_MASK as usize, 1)
    .expect("valid core index");
  assert_eq!(hub.owner_of(pid), PID_CORE_MASK as usize);
  assert!(matches!(
    CancelHub::new(PID_CORE_CNT + 1),
    Err(Error::State(
      "cancel hub core count is outside the pid core field"
    ))
  ));
}

#[test]
fn broadcast_and_zero_node_stay_reserved() {
  let broadcast = encode_pid(PID_NODE_MASK, 0, 0);
  assert!(pid_is_broadcast(broadcast));
  assert!(!is_valid_session_pid(broadcast));
  assert!(!is_valid_session_pid(encode_pid(0, 1, 1)));
  assert!(!is_valid_session_pid(0));
  assert!(!is_valid_session_pid(u32::MAX));
}
