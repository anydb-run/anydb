//! Unit tests for the bounded early-outcome ring in `WitnessLeaseHost`.

use anydb_cluster_consensus::lease_sm::host::{EarlyOutcomeRing, TicketOutcome};
use anydb_spi_cluster::ValueKey as SpiValueKey;
use anydb_spi_type::NodeId;

fn key(seq: u64) -> SpiValueKey {
  SpiValueKey {
    origin: NodeId(1),
    incarnation: 0,
    seq,
  }
}

#[test]
fn stale_order_entries_do_not_evict_newer_outcomes() {
  let mut ring = EarlyOutcomeRing::default();
  let outcome: TicketOutcome = Ok(Ok(None));
  let k1 = key(1);
  let k2 = key(2);
  let k3 = key(3);
  ring.insert(k1, outcome.clone(), 2);
  ring.insert(k2, outcome.clone(), 2);
  assert!(ring.take(k1).is_some());
  ring.insert(k1, outcome.clone(), 2);
  ring.insert(k3, outcome, 2);
  assert!(ring.take(k2).is_none());
  assert!(ring.take(k1).is_some());
  assert!(ring.take(k3).is_some());
  assert!(ring.is_empty());
  assert!(ring.order_len() <= 4);
}

#[test]
fn repeated_take_and_insert_keeps_ring_bounded() {
  let mut ring = EarlyOutcomeRing::default();
  let outcome: TicketOutcome = Ok(Ok(None));
  let k1 = key(1);
  let k2 = key(2);
  ring.insert(k2, outcome.clone(), 2);
  for _ in 0..64 {
    assert!(ring.take(k1).is_none());
    ring.insert(k1, outcome.clone(), 2);
    assert!(ring.len() <= 2);
    assert!(ring.order_len() <= 4);
    assert!(ring.take(k1).is_some());
  }
  assert!(ring.take(k2).is_some());
}
