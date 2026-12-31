//! The zero-RPC proof path under the cluster-global epoch semantics: the epoch
//! watermark never proves or evicts another table's proof, and one org's
//! invalidation never validates or rejects another org's fence.

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, SchemaId, TableId};
use anydb_catalog::{CatalogInvalidation, Error, NodeLease, Result, SchemaFence, SchemaValidator};

/// Capacity of the per-table proof cache.
const PROOF_CAP: u64 = 16_384;

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

fn fence_of(org: u64, db: u64, schema: u64, table: u64, version: u64) -> SchemaFence {
  SchemaFence {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(schema),
    table_id: TableId::new(table),
    version,
  }
}

/// Builds a live validator whose lease reports the given applied epoch.
fn live_validator(applied_control_ts: u64) -> Result<SchemaValidator> {
  let node_id = NodeId::new(7).ok_or(Error::CorruptValue)?;
  let me = owner(1);
  let validator = SchemaValidator::new(node_id, me);
  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 1_000,
    applied_control_ts,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  Ok(validator)
}

#[test]
fn one_org_epoch_advance_never_proves_or_evicts_another_orgs_proof() -> Result<()> {
  let validator = live_validator(9)?;
  let me = owner(1);
  let proof_a = fence_of(1, 2, 3, 10, 3);
  assert!(validator.record_table_verified(me, &proof_a, 10, 1_000));

  // Org 7 publishes its change as epoch 11; the targeted invalidation
  // carries that cluster epoch but names only org 7's table.
  validator.apply_invalidation(CatalogInvalidation::Table {
    org_id: 7,
    db_id: 8,
    schema_id: 3,
    table_id: 11,
    new_epoch: 11,
  });
  assert_eq!(validator.epoch_floor(), 11);
  // A foreign epoch advance must not evict another org's proof.
  validator.check(&proof_a, 10)?;

  // No proof exists for the invalidated table itself, and the epoch scalar is
  // a different counter than a table version, so the watermark can never
  // accept it: the check falls back to the durable read, and the miss reports
  // the watermark only as a diagnostic, never as an accepted table version.
  let unproved = fence_of(7, 8, 3, 11, 3);
  assert!(
    matches!(
      validator.check(&unproved, 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 3,
        actual: 11,
      }) if table_id == TableId::new(11)
    ),
    "the cluster epoch watermark must never prove a table version"
  );
  // A sibling fence of the same org plans another version: its miss echoes
  // that planned version against the same watermark, so the epoch floor is
  // never repurposed as one shared table proof.
  let sibling = fence_of(7, 8, 3, 12, 4);
  assert!(
    matches!(
      validator.check(&sibling, 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 4,
        actual: 11,
      }) if table_id == TableId::new(12)
    ),
    "another table's miss must carry its own planned version"
  );
  Ok(())
}

#[test]
fn the_epoch_watermark_never_lowers_and_never_proves_a_table() -> Result<()> {
  let validator = live_validator(9)?;

  // A lagging heartbeat of the same node never lowers the watermark.
  let lagging = NodeLease {
    node_id: NodeId::new(7).ok_or(Error::CorruptValue)?,
    owner_id: owner(1),
    expire_ts_ms: 1_000,
    applied_control_ts: 4,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lagging, 10));
  assert_eq!(validator.applied_ver(), 9);

  // Another node's epoch never advances this validator.
  let foreign = NodeLease {
    node_id: NodeId::new(8).ok_or(Error::CorruptValue)?,
    owner_id: owner(1),
    expire_ts_ms: 1_000,
    applied_control_ts: 99,
    oldest_active_start_ts: 0,
  };
  assert!(!validator.observe_lease(&foreign, 10));
  assert_eq!(validator.applied_ver(), 9);

  // A proof-less fence at exactly the watermark still falls back: equality of
  // the two scalars proves nothing, and the miss reports both of them.
  let fenced = fence_of(1, 2, 3, 10, 9);
  assert!(
    matches!(
      validator.check(&fenced, 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 9,
        actual: 9,
      }) if table_id == TableId::new(10)
    ),
    "a fence version equal to the watermark must still fall back"
  );
  // A sibling fence with a lagging planned version is judged on its own
  // version while the diagnostic stays the shared watermark.
  let lagging_peer = fence_of(1, 2, 3, 11, 4);
  assert!(
    matches!(
      validator.check(&lagging_peer, 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 4,
        actual: 9,
      }) if table_id == TableId::new(11)
    ),
    "another table's miss must carry its own planned version"
  );
  assert!(validator.record_table_verified(owner(1), &fenced, 10, 1_000));
  validator.check(&fenced, 10)?;
  Ok(())
}

#[test]
fn a_full_epoch_invalidation_expires_the_local_proof_window() -> Result<()> {
  let validator = live_validator(9)?;
  let me = owner(1);
  let proof = fence_of(1, 2, 3, 10, 3);
  assert!(validator.record_table_verified(me, &proof, 10, 1_000));

  validator.apply_invalidation(CatalogInvalidation::All { new_epoch: 12 });
  assert_eq!(validator.epoch_floor(), 12);
  assert!(
    !validator.lease_live(10),
    "a full wipe must renew the lease proof before any fence may skip again"
  );
  assert!(matches!(
    validator.check(&proof, 10),
    Err(Error::SchemaLeaseExpired { .. })
  ));

  // A fresh heartbeat restores the window but not the cleared proof, so the
  // next commit of the same statement still verifies durably.
  let fresh = NodeLease {
    node_id: NodeId::new(7).ok_or(Error::CorruptValue)?,
    owner_id: owner(1),
    expire_ts_ms: 2_000,
    applied_control_ts: 12,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&fresh, 10));
  // The restored window re-arms the fence error: the proof stayed cleared by
  // the full wipe, so the miss now reports the fresh watermark instead of the
  // expired lease.
  assert!(
    matches!(
      validator.check(&proof, 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 3,
        actual: 12,
      }) if table_id == TableId::new(10)
    ),
    "a fresh heartbeat restores the window but not the cleared proof"
  );
  // Another org's fence misses against the same fresh watermark with its
  // own planned version, so the full wipe favours no org.
  let foreign = fence_of(7, 8, 3, 11, 5);
  assert!(
    matches!(
      validator.check(&foreign, 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 5,
        actual: 12,
      }) if table_id == TableId::new(11)
    ),
    "another org's miss must carry its own planned version"
  );
  Ok(())
}

#[test]
fn the_proof_cache_keeps_one_entry_per_table() -> Result<()> {
  let validator = live_validator(9)?;
  let me = owner(1);
  // Two orgs whose tables carry the same descriptor version: a proof of
  // one table never validates a sibling table that holds no proof of its own.
  assert!(validator.record_table_verified(me, &fence_of(1, 2, 3, 10, 3), 10, 1_000));
  assert!(validator.record_table_verified(me, &fence_of(7, 8, 3, 11, 3), 10, 1_000));
  validator.check(&fence_of(1, 2, 3, 10, 3), 10)?;
  validator.check(&fence_of(7, 8, 3, 11, 3), 10)?;
  assert!(
    matches!(
      validator.check(&fence_of(1, 2, 3, 12, 3), 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 3,
        actual: 9,
      }) if table_id == TableId::new(12)
    ),
    "a sibling table without its own proof must fall back"
  );

  // Overflowing with a wave of unvisited proofs keeps visited entries resident
  // under SIEVE scan resistance and evicts the oldest unvisited entry instead.
  for table_id in 12..=PROOF_CAP + 12 {
    assert!(validator.record_table_verified(me, &fence_of(1, 2, 3, table_id, 1), 10, 1_000));
  }
  assert_eq!(validator.proof_cnt(), PROOF_CAP as usize);
  validator.check(&fence_of(7, 8, 3, 11, 3), 10)?;
  assert!(
    matches!(
      validator.check(&fence_of(1, 2, 3, 12, 1), 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 1,
        actual: 9,
      }) if table_id == TableId::new(12)
    ),
    "an unvisited cold proof is evicted once the cache is full"
  );
  Ok(())
}
