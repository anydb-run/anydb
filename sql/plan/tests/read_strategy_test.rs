//! Locking and writing statements must keep linearizable reads.

use anydb_plan::opt::{ReadStrategy, ReplicaRead, StaleRead};

#[test]
fn write_read_only_clears_every_relaxing_hint() {
  let strategy = ReadStrategy::cop_cache()
    .with_replica_read(ReplicaRead::Follower)
    .with_stale_read(StaleRead::MaxTs)
    .with_rc_check_ts(true)
    .with_read_only(false);
  assert_eq!(strategy.replica_read, ReplicaRead::Leader);
  assert_eq!(strategy.stale_read, StaleRead::None);
  assert!(!strategy.is_cop_cache());
  assert!(!strategy.rc_check_ts);
  assert!(strategy.is_consistent());
}

#[test]
fn a_relaxing_hint_applied_after_a_write_is_inconsistent() {
  let strategy = ReadStrategy::store_batch()
    .with_read_only(false)
    .with_stale_read(StaleRead::At(42));
  assert!(!strategy.is_consistent());
}
