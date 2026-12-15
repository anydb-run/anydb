//! Compact session overlay boundary and validation tests.

use anydb_base::{DatabaseId, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling};
use anydb_engine_spi::SessionIdentity;
use anydb_mariadb_server::{MAX_USERLAND_OVERLAY_BYTE, MariaDbSession, Prepared};
use hipstr::LocalHipStr;

/// Builds one database-scoped session identity.
fn identity() -> SessionIdentity {
  SessionIdentity {
    user_id: None,
    engine: EngineKind::MariaDb,
    tenant_id: TenantId::new(1),
    tenant_name: LocalHipStr::from("acme"),
    db_id: DatabaseId::new(1),
    db_name: LocalHipStr::from("appdb"),
    role_id: RoleId::new(7),
    role_name: LocalHipStr::from("alice"),
    scope: RoleScope::DatabaseScoped,
    is_superuser: false,
    can_replicate: false,
    require_tls: false,
    tenant_ceiling: TimeoutCeiling::default(),
    db_ceiling: TimeoutCeiling::default(),
    role_ceiling: TimeoutCeiling::default(),
  }
}

/// Builds one prepared statement carrying `sql_len` bytes of SQL.
fn prepared(sql_len: usize) -> Prepared {
  Prepared {
    sql: vec![b'x'; sql_len],
    param_cnt: 0,
    param_type: Vec::new(),
  }
}

/// Length of the header written before the prepared-statement list.
fn overlay_base_len() -> usize {
  MariaDbSession::new(identity(), 0, None)
    .encode_overlay()
    .expect("empty payload")
    .len()
}

/// SQL length of one prepared entry that ends exactly at the byte limit.
fn exact_sql_len() -> usize {
  // id (4) + param_count (2) + type length prefix (4) + sql length prefix (4).
  MAX_USERLAND_OVERLAY_BYTE - overlay_base_len() - 14
}

#[test]
fn overlay_accepts_exactly_the_byte_limit() {
  let sql_len = exact_sql_len();
  let mut session = MariaDbSession::new(identity(), 0, None);
  session.insert_prepared(1, prepared(sql_len));
  let payload = session.encode_overlay().expect("payload fits");
  assert_eq!(payload.len(), MAX_USERLAND_OVERLAY_BYTE);

  let mut restored = MariaDbSession::new(identity(), 0, None);
  restored.restore_overlay(&payload).expect("round trip");
  assert_eq!(
    restored.prepared(1).map(|entry| entry.sql.len()),
    Some(sql_len)
  );
}

#[test]
fn overlay_rejects_one_byte_over_the_limit() {
  let mut session = MariaDbSession::new(identity(), 0, None);
  session.insert_prepared(1, prepared(exact_sql_len() + 1));
  assert!(session.encode_overlay().is_none());
}

#[test]
fn overlay_restore_validates_every_index_range() {
  let session = MariaDbSession::new(identity(), 0, None);
  let payload = session.encode_overlay().expect("empty payload");
  // autocommit, max_execution_time_ms, sql_mode and isolation_code come first;
  // the six checked indices then occupy offsets 12 through 17.
  for offset in [12_usize, 13, 14, 15, 16, 17] {
    let mut bad = payload.clone();
    bad[offset] = 200;
    let mut restored = MariaDbSession::new(identity(), 0, None);
    assert!(
      restored.restore_overlay(&bad).is_err(),
      "index at offset {offset} must be rejected"
    );
  }
}
