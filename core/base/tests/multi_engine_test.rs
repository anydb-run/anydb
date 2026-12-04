//! Integration tests for shared multi-engine primitives in `anydb_base`.

use anydb_base::{
  AuthCredential, CredentialKind, DatabaseId, EngineKind, KeyspaceLayout, KeyspaceSlot, RoleId,
  TenantId, UsageSlice,
};

#[test]
fn engine_kind_aliases_and_keyspace_layout() -> Result<(), anydb_base::Error> {
  assert_eq!(EngineKind::from_name("PostgreSQL"), Some(EngineKind::Pg));
  assert_eq!(EngineKind::from_name("mysql"), Some(EngineKind::MariaDb));
  assert_eq!(EngineKind::from_name("IvorySQL"), Some(EngineKind::Oracle));
  assert_eq!(EngineKind::from_name("Redis"), Some(EngineKind::Valkey));
  assert_eq!(EngineKind::from_name("unknown"), None);

  assert_eq!(EngineKind::Pg.default_port(), 5432);
  assert_eq!(EngineKind::MariaDb.default_port(), 3306);
  assert_eq!(EngineKind::Oracle.default_port(), 1521);
  assert_eq!(EngineKind::Valkey.default_port(), 6379);
  assert!(!EngineKind::Valkey.is_sql());
  assert!(EngineKind::Oracle.is_sql());

  assert!(KeyspaceLayout::new("").is_err());
  assert!(KeyspaceLayout::new("bad/prefix").is_err());
  let layout = KeyspaceLayout::new("prod_a")?;
  assert_eq!(layout.sys_name().as_str(), "prod_a_sys");
  assert_eq!(
    layout.engine_name(EngineKind::MariaDb).as_str(),
    "prod_a_mariadb"
  );
  assert_eq!(
    layout
      .name_for(KeyspaceSlot::Engine(EngineKind::Valkey))
      .as_str(),
    "prod_a_valkey"
  );
  Ok(())
}

#[test]
fn credential_debug_never_leaks_secret_bytes() {
  let secret = b"top_secret_verifier_payload".to_vec();
  let cred = AuthCredential::ScramSha256(secret);
  assert!(cred.is_enabled());
  assert_eq!(cred.kind(), CredentialKind::ScramSha256);
  let dbg = format!("{cred:?}");
  assert!(!dbg.contains("top_secret_verifier_payload"));
  assert!(dbg.contains("ScramSha256"));
}

#[test]
fn usage_slice_tracks_tenant_db_role_and_merges() {
  let mut a = UsageSlice::new(
    EngineKind::Valkey,
    7,
    TenantId::new(100),
    DatabaseId::new(42),
    RoleId::new(9),
  );
  assert!(a.is_zero());
  assert_eq!(a.engine(), Some(EngineKind::Valkey));

  a.sql_cpu_us = 150;
  a.read_op_cnt = 10;
  a.logical_byte_delta = -64;

  let mut b = UsageSlice::new(
    EngineKind::Valkey,
    7,
    TenantId::new(100),
    DatabaseId::new(42),
    RoleId::new(9),
  );
  b.tikv_cpu_us = 320;
  b.write_op_cnt = 4;
  b.net_byte_cnt = 2048;
  b.logical_byte_delta = 512;

  a.merge(b);
  assert!(!a.is_zero());
  assert_eq!(a.sql_cpu_us, 150);
  assert_eq!(a.tikv_cpu_us, 320);
  assert_eq!(a.read_op_cnt, 10);
  assert_eq!(a.write_op_cnt, 4);
  assert_eq!(a.net_byte_cnt, 2048);
  assert_eq!(a.logical_byte_delta, 448);
}
