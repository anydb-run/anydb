//! Schema-fence lease gating and invalidation-driven lease clearing.

use std::{error, time::Instant};

use anydb::{AnyDbConfig, EngineCtx, engine::SCHEMA_FENCE_LEASE};
use anydb_base::{DatabaseId, SchemaId, TableId, TenantId};
use anydb_catalog::{CatalogInvalidation, SchemaFence};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sample_fence() -> SchemaFence {
  SchemaFence {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(42),
    version: 7,
  }
}

fn mock_engine() -> Result<EngineCtx, Box<dyn error::Error>> {
  Ok(EngineCtx::new_mock(&AnyDbConfig::default())?)
}

#[test]
fn schema_fence_lease_holds_and_expires() -> TestResult {
  let engine = mock_engine()?;
  let start = Instant::now();
  engine.seed_schema_fence_lease(42, 7, start);
  assert!(engine.schema_fence_lease_fresh(42, 7, start + SCHEMA_FENCE_LEASE / 2));
  assert!(!engine.schema_fence_lease_fresh(42, 7, start + SCHEMA_FENCE_LEASE));
  Ok(())
}

#[test]
fn mock_cluster_never_uses_the_schema_fence_lease() -> TestResult {
  let engine = mock_engine()?;
  let fence = sample_fence();
  let now = Instant::now();
  engine.seed_schema_fence_lease(fence.table_id.get(), fence.version, now);
  assert!(!engine.schema_fence_checked_fresh(&fence, now));
  Ok(())
}

#[test]
fn invalidation_and_local_ddl_clear_the_schema_fence_lease() -> TestResult {
  let engine = mock_engine()?;
  let fence = sample_fence();
  engine.seed_schema_fence_lease(fence.table_id.get(), fence.version, Instant::now());
  let _ = engine.apply_invalidation(CatalogInvalidation::Table {
    tenant_id: fence.tenant_id.get(),
    db_id: fence.db_id.get(),
    schema_id: fence.schema_id.get(),
    table_id: fence.table_id.get(),
    new_epoch: 2,
  });
  assert_eq!(engine.schema_fence_lease_cnt(), 0);

  engine.seed_schema_fence_lease(fence.table_id.get(), fence.version, Instant::now());
  let _ = engine.bump_catalog_epoch();
  assert_eq!(engine.schema_fence_lease_cnt(), 0);
  Ok(())
}
