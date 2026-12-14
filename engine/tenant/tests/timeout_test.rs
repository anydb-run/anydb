//! Four-layer timeout clamping for every protocol engine.

use anydb_base::{EffectiveTimeout, EngineKind, TenantId, TimeoutCeiling, TimeoutCfg};
use anydb_tenant::{EnabledEngineSet, TenantMeta, TenantSnapshot};

fn ceiling(
  statement_ms: u64,
  transaction_ms: u64,
  idle_in_txn_ms: u64,
  lock_ms: u64,
  idle_session_ms: u64,
  lock_ttl_cap_ms: u64,
) -> TimeoutCeiling {
  TimeoutCeiling {
    statement_ms,
    transaction_ms,
    idle_in_txn_ms,
    lock_ms,
    idle_session_ms,
    lock_ttl_cap_ms,
  }
}

fn snapshot() -> TenantSnapshot {
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id: TenantId::new(7),
      name: "acme".into(),
      timeout_ceiling: ceiling(30_000, 300_000, 60_000, 5_000, 1_800_000, 60_000),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    },
    ..TenantSnapshot::default()
  }
}

#[test]
fn smallest_nonzero_layer_wins_for_every_engine() {
  let snapshot = snapshot();
  let database = ceiling(10_000, 0, 0, 8_000, 0, 0);
  let role = ceiling(0, 20_000, 30_000, 0, 900_000, 120_000);
  let session = TimeoutCfg {
    statement_ms: 0,
    transaction_ms: 0,
    idle_in_txn_ms: 0,
    lock_ms: 2_000,
    idle_session_ms: 0,
  };
  let expected = EffectiveTimeout {
    statement_ms: 10_000,
    transaction_ms: 20_000,
    idle_in_txn_ms: 30_000,
    lock_ms: 2_000,
    idle_session_ms: 900_000,
    lock_ttl_cap_ms: 60_000,
  };
  for engine in EngineKind::ALL {
    assert_eq!(
      snapshot
        .resolve_timeout(engine, session, database, role)
        .expect("engine is enabled"),
      expected,
      "{engine} must clamp identically"
    );
  }
}

#[test]
fn zero_and_max_session_value_cannot_bypass_a_tenant_ceiling() {
  let snapshot = snapshot();
  let database = TimeoutCeiling::default();
  let role = TimeoutCeiling::default();
  for session_ms in [0_u64, u64::MAX] {
    let session = TimeoutCfg {
      statement_ms: session_ms,
      transaction_ms: session_ms,
      idle_in_txn_ms: session_ms,
      lock_ms: session_ms,
      idle_session_ms: session_ms,
    };
    for engine in EngineKind::ALL {
      let effective = snapshot
        .resolve_timeout(engine, session, database, role)
        .expect("engine is enabled");
      assert_eq!(effective.statement_ms, 30_000);
      assert_eq!(effective.transaction_ms, 300_000);
      assert_eq!(effective.idle_in_txn_ms, 60_000);
      assert_eq!(effective.lock_ms, 5_000);
      assert_eq!(effective.idle_session_ms, 1_800_000);
    }
  }
}

#[test]
fn unlimited_tenant_leaves_the_smallest_requested_value() {
  let mut snapshot = snapshot();
  snapshot.meta.timeout_ceiling = TimeoutCeiling::default();
  let database = ceiling(0, 0, 0, 0, 4_000, 0);
  let role = ceiling(0, 0, 0, 3_000, 0, 0);
  let session = TimeoutCfg {
    statement_ms: 7_000,
    ..TimeoutCfg::default()
  };
  for engine in EngineKind::ALL {
    let effective = snapshot
      .resolve_timeout(engine, session, database, role)
      .expect("engine is enabled");
    assert_eq!(effective.statement_ms, 7_000);
    assert_eq!(effective.lock_ms, 3_000);
    assert_eq!(effective.idle_session_ms, 4_000);
  }
}

#[test]
fn disabled_engine_never_receives_a_budget() {
  let mut snapshot = snapshot();
  snapshot.meta.enabled_engine_set = EnabledEngineSet::NONE;
  snapshot.meta.enabled_engine_set.insert(EngineKind::Valkey);
  for engine in EngineKind::ALL {
    let result = snapshot.resolve_timeout(
      engine,
      TimeoutCfg::default(),
      TimeoutCeiling::default(),
      TimeoutCeiling::default(),
    );
    if engine == EngineKind::Valkey {
      assert!(result.is_ok());
    } else {
      assert!(result.is_err());
    }
  }
}
