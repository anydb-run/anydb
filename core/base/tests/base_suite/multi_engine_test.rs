//! Integration tests for shared multi-engine primitives in `anydb_base`.

use anydb_base::{
  AuthCredential, CredentialKind, EngineKind, KeyspaceLayout, KeyspaceSlot, RawUsageDelta,
};

#[test]
fn engine_kind_alias_and_keyspace_layout() -> Result<(), anydb_base::Error> {
  assert_eq!(EngineKind::from_name("PostgreSQL"), Some(EngineKind::Pg));
  assert_eq!(EngineKind::from_name("mysql"), Some(EngineKind::MariaDb));
  assert_eq!(EngineKind::from_name("IvorySQL"), Some(EngineKind::Oracle));
  assert_eq!(EngineKind::from_name("Redis"), Some(EngineKind::Valkey));
  assert_eq!(EngineKind::from_name("unknown"), None);

  assert_eq!(EngineKind::Pg.default_port(), 5432);
  assert_eq!(EngineKind::MariaDb.default_port(), 3306);
  assert_eq!(EngineKind::Oracle.default_port(), 1521);
  assert_eq!(EngineKind::Valkey.default_port(), 6379);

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
fn credential_debug_never_leaks_secret_byte() {
  let secret = b"top_secret_verifier_payload".to_vec();
  let cred = AuthCredential::ScramSha256(secret);
  assert_ne!(cred.kind(), CredentialKind::None);
  assert_eq!(cred.kind(), CredentialKind::ScramSha256);
  let dbg = format!("{cred:?}");
  assert!(!dbg.contains("top_secret_verifier_payload"));
  assert!(dbg.contains("ScramSha256"));
}

#[test]
fn raw_usage_delta_accumulates_scalar_counters() {
  let mut a = RawUsageDelta::new(10, 4, 2048);
  assert!(!a.is_zero());
  a.add(RawUsageDelta::new(1, 2, -512));
  assert_eq!(a.read_row_cnt, 11);
  assert_eq!(a.write_row_cnt, 6);
  assert_eq!(a.storage_byte_delta, 1536);
}
