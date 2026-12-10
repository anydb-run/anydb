//! Cross-core invalidation fallback and bounded tombstone retention.

mod support;
use std::time::Instant;

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{CatalogInvalidation, SchemaFence};
use anydb_cdc::InvalidationKey;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EngineCtx, RuntimeInvalidation};
use anydb_runtime::AnyDbConfig;
use anydb_tenant::{EnabledEngineSet, TenantMeta};
use hio::{
  MockRuntime,
  chan::{MAsyncRx, mpmc},
};

type TestResult = Result<(), String>;

fn engine() -> Result<EngineCtx<MockTiKvClient>, String> {
  support::mock_engine(&AnyDbConfig::default()).map_err(|err| err.to_string())
}

fn recv(rx: &mut MAsyncRx<mpmc::Ring<CatalogInvalidation>>) -> Result<CatalogInvalidation, String> {
  match rx.try_recv() {
    Ok(msg) => Ok(msg),
    Err(_) => Err(String::from("expected a queued invalidation")),
  }
}

#[test]
fn full_invalidation_ring_degrades_to_a_full_wipe() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let (tx, mut rx) = mpmc::bounded_async::<CatalogInvalidation>(1);
    engine.set_invalidation_tx(tx);
    let tenant_id = TenantId::new(1);

    // Fill the one-slot ring, then fail the next targeted send.
    engine.bump_catalog_epoch(tenant_id, DatabaseId::new(1), None);
    engine.bump_catalog_epoch(tenant_id, DatabaseId::new(2), None);
    match recv(&mut rx)? {
      CatalogInvalidation::Database { db_id, .. } => assert_eq!(db_id, 1),
      other => return Err(format!("unexpected first invalidation: {other:?}")),
    }

    // The overflow marker makes the next forward publish a full wipe first.
    engine.bump_catalog_epoch(tenant_id, DatabaseId::new(3), None);
    match recv(&mut rx)? {
      CatalogInvalidation::All { .. } => {}
      other => return Err(format!("overflow must degrade to All, got {other:?}")),
    }
    Ok(())
  }))
}

#[test]
fn inactive_drop_tombstones_stay_bounded() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let tenant_id = TenantId::new(9);
    for db_id in 1..=4_097_u64 {
      let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::DatabaseDropped {
          tenant_id,
          db_id: DatabaseId::new(db_id),
        },
        Tso::new(db_id + 1),
      ));
    }
    assert_eq!(
      engine.db_tombstone_cnt(),
      4_096,
      "the oldest inactive tombstone must be evicted at the cap"
    );
    Ok(())
  }))
}

#[test]
fn tenant_mutation_forwards_a_tenant_invalidation() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let (tx, mut rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    engine.set_invalidation_tx(tx);
    let tenant_id = TenantId::new(7);
    let tenant = TenantMeta {
      tenant_id,
      name: "tenant".into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    };
    engine
      .update_tenant(&tenant)
      .await
      .map_err(|err| err.to_string())?;
    match recv(&mut rx)? {
      CatalogInvalidation::Tenant {
        tenant_id: forwarded,
      } => {
        assert_eq!(forwarded, tenant_id.get());
      }
      other => return Err(format!("expected a tenant invalidation, got {other:?}")),
    }
    Ok(())
  }))
}

#[test]
fn catalog_tenant_invalidation_maps_to_the_tenant_key() {
  let msg = RuntimeInvalidation::from(CatalogInvalidation::tenant(7));
  assert_eq!(
    msg.key,
    InvalidationKey::Tenant {
      tenant_id: TenantId::new(7)
    }
  );
}

#[test]
fn tenant_invalidation_drives_the_schema_proof() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let fence = SchemaFence {
      tenant_id: TenantId::new(5),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(42),
      version: 2,
    };
    engine.record_schema_fence_verified(&fence, Instant::now());
    assert!(engine.is_schema_fence_fresh(&fence, Instant::now()));
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::Tenant {
        tenant_id: fence.tenant_id,
      },
      Tso::new(1),
    ));
    assert!(
      !engine.is_schema_fence_fresh(&fence, Instant::now()),
      "a tenant invalidation must evict the tenant's cached table proofs"
    );
    Ok(())
  }))
}

#[test]
fn recreated_database_survives_the_tombstone_cap() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = engine()?;
    let (tenant, db, role) = engine
      .seed(
        "tombstone_tenant",
        "postgres",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| err.to_string())?;
    let tenant_id = tenant.tenant_id;
    let db_id = db.db_id;
    let drop_ts = engine
      .catalog
      .delete_database_ts(tenant_id, db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| err.to_string())?;
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { tenant_id, db_id },
      drop_ts,
    ));

    // Same-name recreation: the new generation keeps a non-zero existence
    // fence while the old drop timestamp survives as a stale tombstone value.
    engine
      .create_database_budget(
        tenant_id,
        db.name.as_str(),
        role.role_id,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| err.to_string())?;
    engine.mark_db_stale(tenant_id, db_id, 0, None);
    assert!(
      engine
        .dir
        .borrow()
        .database_meta(tenant_id, db_id)
        .is_some()
    );

    // Fill the map past the cap with pure tombstones whose timestamps are all
    // newer than the recreated database's stale drop timestamp. The live
    // recreated entry occupies one of the 4096 retained slots.
    for offset in 1..=4_096_u64 {
      let other = DatabaseId::new(100_000 + offset);
      let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
        InvalidationKey::DatabaseDropped {
          tenant_id,
          db_id: other,
        },
        Tso::new(drop_ts.get().saturating_add(offset)),
      ));
    }
    assert_eq!(
      engine.db_tombstone_cnt(),
      4_095,
      "the cap must trim only pure tombstones"
    );
    assert!(
      engine
        .dir
        .borrow()
        .database_meta(tenant_id, db_id)
        .is_some(),
      "the recreated active database must not be trimmed as a tombstone"
    );

    // The stale drop of the previous generation stays causally older than the
    // recreation, so it must not evict the recreated database.
    let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
      InvalidationKey::DatabaseDropped { tenant_id, db_id },
      drop_ts,
    ));
    assert!(
      engine
        .dir
        .borrow()
        .database_meta(tenant_id, db_id)
        .is_some(),
      "a stale drop must not evict the recreated database"
    );
    Ok(())
  }))
}
