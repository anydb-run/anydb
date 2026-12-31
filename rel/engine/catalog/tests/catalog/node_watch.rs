//! Control-plane node lease tracking and cancel-signal liveness.

use anydb_base::{LeaseOwnerId, NodeId, Tso};
use anydb_catalog::{
  CancelAuth, CancelReason, CancelSignal, Error, NodeLease, NodeLeaseWatch,
  decode_live_cancel_signal, node_lease_key,
};

fn node() -> NodeId {
  NodeId::new(7).expect("non-zero node id")
}

fn lease(applied_control_ts: u64) -> NodeLease {
  NodeLease {
    node_id: node(),
    owner_id: LeaseOwnerId::new([7; 16]),
    expire_ts_ms: 1_000,
    applied_control_ts,
    oldest_active_start_ts: 1,
  }
}

fn cancel_signal(expire_ts_ms: u64) -> CancelSignal {
  CancelSignal {
    origin_id: LeaseOwnerId::new([9; 16]),
    expire_ts_ms,
    pid: 42,
    reason: CancelReason::Cancel,
    auth: CancelAuth::Trusted,
  }
}

#[test]
fn watch_publishes_only_the_newest_commit() {
  let (watch, mut rx) = NodeLeaseWatch::new(7);
  let key = node_lease_key(7);
  assert!(
    watch
      .apply_change(&key, Some(&lease(1).encode()), Tso::new(10))
      .expect("first")
  );
  assert!(
    watch
      .apply_change(&key, Some(&lease(2).encode()), Tso::new(12))
      .expect("second")
  );

  let newest = rx.borrow_and_update();
  assert!(newest.has_changed());
  assert_eq!(
    newest.version(),
    2,
    "receiver observes the latest watch version"
  );
  assert_eq!(newest.version, Tso::new(12));
  assert_eq!(newest.lease.expect("lease").applied_control_ts, 2);
  assert_eq!(watch.version(), 12);

  let stale = watch
    .apply_change(&key, Some(&lease(3).encode()), Tso::new(11))
    .expect("stale");
  assert!(!stale, "an older commit must not roll the state back");
  assert_eq!(watch.version(), 12);
}

#[test]
fn watch_ignores_other_keys_and_tracks_deletes() {
  let (watch, mut rx) = NodeLeaseWatch::new(7);
  let key = node_lease_key(7);
  assert!(
    !watch
      .apply_change(&node_lease_key(8), Some(&lease(1).encode()), Tso::new(10))
      .expect("other node")
  );
  assert!(
    watch
      .apply_change(&key, Some(&lease(1).encode()), Tso::new(10))
      .expect("put")
  );
  assert!(
    watch
      .apply_change(&key, None, Tso::new(11))
      .expect("delete")
  );
  let state = rx.borrow_and_update();
  assert!(state.lease.is_none());
  assert_eq!(state.version, Tso::new(11));
}

#[test]
fn watch_rejects_an_after_image_for_another_node() {
  let (watch, _rx) = NodeLeaseWatch::new(7);
  let mut foreign = lease(1);
  foreign.node_id = NodeId::new(8).expect("non-zero node id");
  assert!(matches!(
    watch.apply_change(&node_lease_key(7), Some(&foreign.encode()), Tso::new(10)),
    Err(Error::CorruptValue)
  ));
}

#[test]
fn live_cancel_signal_drops_an_expired_row() {
  let expected = cancel_signal(100);
  let raw = expected.encode();
  assert_eq!(
    decode_live_cancel_signal(&raw, 99).expect("live"),
    Some(expected)
  );
  assert!(
    decode_live_cancel_signal(&raw, 100)
      .expect("expired")
      .is_none()
  );
  assert!(matches!(
    decode_live_cancel_signal(&raw[..10], 0),
    Err(Error::CorruptValue)
  ));
}

#[test]
fn apply_lease_updates_state_directly_and_rejects_foreign_node() {
  let (watch, mut rx) = NodeLeaseWatch::new(7);
  let own = lease(1);
  assert!(
    watch
      .apply_lease(Some(own), Tso::new(10))
      .expect("apply own lease")
  );
  let state = rx.borrow_and_update();
  assert_eq!(state.lease, Some(own));
  assert_eq!(state.version, Tso::new(10));

  assert!(
    !watch
      .apply_lease(Some(own), Tso::new(10))
      .expect("stale version ignored")
  );

  let mut foreign = lease(2);
  foreign.node_id = NodeId::new(8).expect("non-zero node id");
  assert!(matches!(
    watch.apply_lease(Some(foreign), Tso::new(11)),
    Err(Error::CorruptValue)
  ));
}
