//! Regression tests for `R2L8_04`: bounded `SchemaValidator` secondary indexes
//! (`(org)`, `(org, db)`, `(org, db, schema)`) and O(K) scoped invalidation.

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, SchemaId, TableId};
use anydb_catalog::{CatalogInvalidation, Error, NodeLease, Result, SchemaFence, SchemaValidator};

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

fn live_validator() -> Result<SchemaValidator> {
  let node_id = NodeId::new(7).ok_or(Error::CorruptValue)?;
  let me = owner(1);
  let validator = SchemaValidator::new(node_id, me);
  let lease = NodeLease {
    node_id,
    owner_id: me,
    expire_ts_ms: 10_000,
    applied_control_ts: 1,
    oldest_active_start_ts: 0,
  };
  assert!(validator.observe_lease(&lease, 10));
  Ok(validator)
}

#[test]
fn r2l8_04_full_16384_cache_scoped_invalidation_keeps_unrelated_orgs_and_zero_leaks() -> Result<()>
{
  let validator = live_validator()?;
  let me = owner(1);

  // Fill all 16,384 slots across 128 orgs x 2 dbs x 2 schemas x 32 tables = 16,384 proofs.
  for org in 1..=128_u64 {
    for db in 1..=2_u64 {
      for schema in 1..=2_u64 {
        for table in 1..=32_u64 {
          let f = fence_of(org, db, schema, table, 1);
          assert!(validator.record_table_verified(me, &f, 10, 10_000));
        }
      }
    }
  }
  assert_eq!(validator.proof_cnt(), PROOF_CAP as usize);
  assert_eq!(validator.index_bucket_counts(), (128, 256, 512));
  assert_eq!(validator.index_entry_counts(), (16_384, 16_384, 16_384));

  // 1. Schema invalidation evicts only (org=1, db=1, schema=1) = 32 proofs.
  validator.apply_invalidation(CatalogInvalidation::schema(1, 1, 1));
  assert_eq!(validator.proof_cnt(), 16_384 - 32);
  assert_eq!(validator.index_bucket_counts(), (128, 256, 511));
  assert_eq!(validator.index_entry_counts(), (16_352, 16_352, 16_352));
  for table in 1..=32_u64 {
    let tid = TableId::new(table);
    assert!(matches!(
      validator.check(&fence_of(1, 1, 1, table, 1), 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 1,
        actual: 1,
      }) if table_id == tid
    ));
    validator.check(&fence_of(1, 1, 2, table, 1), 10)?;
    validator.check(&fence_of(2, 1, 1, table, 1), 10)?;
  }

  // 2. Database invalidation evicts only (org=1, db=1) remaining 32 proofs and drops its db/schema buckets.
  validator.apply_invalidation(CatalogInvalidation::database(1, 1));
  assert_eq!(validator.proof_cnt(), 16_384 - 64);
  assert_eq!(validator.index_bucket_counts(), (128, 255, 510));
  assert_eq!(validator.index_entry_counts(), (16_320, 16_320, 16_320));
  for table in 1..=32_u64 {
    let tid = TableId::new(table);
    assert!(matches!(
      validator.check(&fence_of(1, 1, 2, table, 1), 10),
      Err(Error::SchemaFence {
        table_id,
        expected: 1,
        actual: 2,
      }) if table_id == tid
    ));
    validator.check(&fence_of(1, 2, 1, table, 1), 10)?;
    validator.check(&fence_of(128, 2, 2, table, 1), 10)?;
  }

  // 3. Org invalidation evicts remaining (org=1, db=2) = 64 proofs and removes all org=1 buckets.
  validator.apply_invalidation(CatalogInvalidation::org(1));
  assert_eq!(validator.proof_cnt(), 16_384 - 128);
  assert_eq!(validator.index_bucket_counts(), (127, 254, 508));
  assert_eq!(validator.index_entry_counts(), (16_256, 16_256, 16_256));
  for db in 1..=2_u64 {
    for schema in 1..=2_u64 {
      for table in 1..=32_u64 {
        let tid = TableId::new(table);
        assert!(matches!(
          validator.check(&fence_of(1, db, schema, table, 1), 10),
          Err(Error::SchemaFence {
            table_id,
            expected: 1,
            actual: 3,
          }) if table_id == tid
        ));
      }
    }
  }
  for org in 2..=128_u64 {
    validator.check(&fence_of(org, 1, 1, 1, 1), 10)?;
    validator.check(&fence_of(org, 2, 2, 32, 1), 10)?;
  }
  Ok(())
}

#[test]
fn r2l8_04_lru_eviction_table_invalidation_and_expire_leave_zero_empty_buckets() -> Result<()> {
  let validator = live_validator()?;
  let me = owner(1);

  // Entry #1 lives in singleton org=999, db=1, schema=1, table=1.
  let doomed = fence_of(999, 1, 1, 1, 7);
  assert!(validator.record_table_verified(me, &doomed, 10, 10_000));

  // Fill remaining 16,383 slots under org=1000..=16_382 (each singleton org/db/schema).
  for idx in 0..(PROOF_CAP - 1) {
    let f = fence_of(1_000 + idx, 1, 1, 1, 1);
    assert!(validator.record_table_verified(me, &f, 10, 10_000));
  }
  assert_eq!(validator.proof_cnt(), PROOF_CAP as usize);
  assert_eq!(validator.index_bucket_counts(), (16_384, 16_384, 16_384));

  // Inserting one more singleton org evicts org=999 via LRU and must untrack its buckets immediately.
  let overflow = fence_of(50_000, 1, 1, 1, 1);
  assert!(validator.record_table_verified(me, &overflow, 10, 10_000));
  assert_eq!(validator.proof_cnt(), PROOF_CAP as usize);
  assert_eq!(validator.index_bucket_counts(), (16_384, 16_384, 16_384));
  assert_eq!(validator.index_entry_counts(), (16_384, 16_384, 16_384));
  assert!(matches!(
    validator.check(&doomed, 10),
    Err(Error::SchemaFence {
      table_id,
      expected: 7,
      actual: 1,
    }) if table_id == TableId::new(1)
  ));

  // Re-updating an existing proof keeps bucket/entry counts unchanged.
  let overflow_v2 = fence_of(50_000, 1, 1, 1, 2);
  assert!(validator.record_table_verified(me, &overflow_v2, 10, 10_000));
  assert_eq!(validator.proof_cnt(), PROOF_CAP as usize);
  assert_eq!(validator.index_bucket_counts(), (16_384, 16_384, 16_384));
  assert_eq!(validator.index_entry_counts(), (16_384, 16_384, 16_384));
  validator.check(&overflow_v2, 10)?;

  // Targeted table invalidation removes singleton buckets cleanly.
  validator.apply_invalidation(CatalogInvalidation::from_table(
    anydb_catalog::TableKey::new(
      OrgId::new(50_000),
      DatabaseId::new(1),
      SchemaId::new(1),
      TableId::new(1),
    ),
    12,
  ));
  assert_eq!(validator.proof_cnt(), PROOF_CAP as usize - 1);
  assert_eq!(validator.index_bucket_counts(), (16_383, 16_383, 16_383));
  assert_eq!(validator.index_entry_counts(), (16_383, 16_383, 16_383));

  // Lease expiration clears both the proof LRU and all secondary buckets.
  validator.expire_lease();
  assert_eq!(validator.proof_cnt(), 0);
  assert_eq!(validator.index_bucket_counts(), (0, 0, 0));
  assert_eq!(validator.index_entry_counts(), (0, 0, 0));
  Ok(())
}
