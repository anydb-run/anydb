//! Zero-RPC local schema validator lifecycle.

use std::{error, time::Instant};

use anydb::{AnyDbConfig, EngineCtx};
use anydb_base::{DatabaseId, SchemaId, TableId, TenantId};
use anydb_catalog::{CatalogInvalidation, SchemaFence};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sample_fence(version: u64) -> SchemaFence {
  SchemaFence {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(42),
    version,
  }
}

fn mock_engine() -> Result<EngineCtx, Box<dyn error::Error>> {
  Ok(EngineCtx::new_mock(&AnyDbConfig::default())?)
}

#[test]
fn validator_is_cold_until_a_fence_is_verified() -> TestResult {
  let engine = mock_engine()?;
  let fence = sample_fence(7);
  assert!(
    !engine.is_schema_fence_fresh(&fence, Instant::now()),
    "an unproven fence must fall back to the durable check"
  );
  Ok(())
}

#[test]
fn verified_fence_stays_live_without_a_remote_read() -> TestResult {
  let engine = mock_engine()?;
  let fence = sample_fence(7);
  engine.record_schema_fence_verified(&fence, Instant::now());
  assert!(engine.is_schema_fence_fresh(&fence, Instant::now()));
  assert!(
    engine.schema_validator_live(),
    "the local proof lease must stay live"
  );
  // A different planned version is always rejected, so a stale plan cannot
  // silently commit against the proof.
  assert!(!engine.is_schema_fence_fresh(&sample_fence(6), Instant::now()));
  Ok(())
}

#[test]
fn invalidation_raises_the_floor_without_expiring_the_lease() -> TestResult {
  let engine = mock_engine()?;
  let fence = sample_fence(7);
  engine.record_schema_fence_verified(&fence, Instant::now());
  assert!(engine.is_schema_fence_fresh(&fence, Instant::now()));

  let _ = engine.apply_invalidation(CatalogInvalidation::Table {
    tenant_id: fence.tenant_id.get(),
    db_id: fence.db_id.get(),
    schema_id: fence.schema_id.get(),
    table_id: fence.table_id.get(),
    new_epoch: 64,
  });
  assert!(
    !engine.is_schema_fence_fresh(&fence, Instant::now()),
    "the invalidation floor rejects a proof below it"
  );
  assert!(
    engine.schema_validator_live(),
    "routine DDL and invalidation must never expire the lease"
  );
  Ok(())
}
