//! Per-table schema proofs, their cross-dimension boundary and bounded
//! eviction.

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, SchemaId, TableId};
use anydb_catalog::{Error, NodeLease, Result, SchemaFence, SchemaValidator};

/// Capacity of the per-table proof cache.
const PROOF_CAP: u64 = 16_384;

fn owner(byte: u8) -> LeaseOwnerId {
  LeaseOwnerId::new([byte; 16])
}

fn fence(table_id: u64, version: u64) -> SchemaFence {
  SchemaFence {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(table_id),
    version,
  }
}

fn live_validator() -> Result<SchemaValidator> {
  let node_id = NodeId::new(7).ok_or(Error::CorruptValue)?;
  let me = owner(1);
  let validator = SchemaValidator::new(node_id, me);
  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 1_000,
    applied_control_ts: 9,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  Ok(validator)
}

#[test]
fn a_node_watermark_never_proves_or_rejects_a_table_version() -> Result<()> {
  let validator = live_validator()?;
  let me = owner(1);

  // The node-wide watermark equals the planned version, but no per-table proof
  // exists yet, so the check must fall back instead of accepting it.
  assert!(matches!(
    validator.check(&fence(1, 9), 10),
    Err(Error::SchemaFence {
      table_id,
      expected: 9,
      actual: 9,
    }) if table_id == TableId::new(1)
  ));

  // A proof below the node watermark is still a valid table proof and must not
  // be rejected by the cross-dimension comparison.
  assert!(validator.record_table_verified(me, &fence(1, 2), 10, 1_000));
  validator.check(&fence(1, 2), 10)?;
  assert!(matches!(
    validator.check(&fence(1, 9), 10),
    Err(Error::SchemaFence {
      table_id,
      expected: 9,
      actual: 2,
    }) if table_id == TableId::new(1)
  ));
  Ok(())
}

#[test]
fn the_proof_cache_evicts_one_entry_instead_of_clearing_every_table() -> Result<()> {
  let validator = live_validator()?;
  let me = owner(1);
  for table_id in 1..=PROOF_CAP {
    assert!(validator.record_table_verified(me, &fence(table_id, 1), 10, 1_000));
  }
  // Touch the oldest proof so the next insertion evicts table 2, not table 1.
  validator.check(&fence(1, 1), 10)?;
  assert!(validator.record_table_verified(me, &fence(PROOF_CAP + 1, 1), 10, 1_000));

  validator.check(&fence(1, 1), 10)?;
  assert!(
    matches!(
      validator.check(&fence(2, 1), 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 1,
        actual: 9,
      }) if table_id == TableId::new(2)
    ),
    "only the least recently used proof is evicted"
  );
  validator.check(&fence(PROOF_CAP + 1, 1), 10)?;
  Ok(())
}
