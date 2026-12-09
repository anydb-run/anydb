//! Cross-core invalidation fallback and bounded tombstone retention.

#![cfg(feature = "mock")]

use anydb_base::{DatabaseId, TenantId, TimeoutCeiling, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::InvalidationKey;
use anydb_pg_engine::{EngineCtx, RuntimeInvalidation};
use anydb_runtime::AnyDbConfig;
use anydb_tenant::{EnabledEngineSet, TenantMeta};
use hio::{
  MockRuntime,
  chan::{MAsyncRx, mpmc},
};

type TestResult = Result<(), String>;

fn engine() -> Result<EngineCtx, String> {
  EngineCtx::new_mock(&AnyDbConfig::default()).map_err(|err| err.to_string())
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
