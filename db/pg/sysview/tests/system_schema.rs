//! System schema name and id resolution shared by the planner and scan providers.

use anydb_base::SchemaId;
use anydb_pg_sysview::{
  INFORMATION_SCHEMA, INFORMATION_SCHEMA_ID, PG_CATALOG, PG_CATALOG_SCHEMA_ID, PgSysViewProvider,
  system_schema_name_of, system_schema_name_of_id, system_schema_of,
};
use anydb_sql_dialect::SysViewProviderSpi;

const CASE_LI: [(&str, SchemaId, &str); 2] = [
  (PG_CATALOG, PG_CATALOG_SCHEMA_ID, "Pg_Catalog"),
  (
    INFORMATION_SCHEMA,
    INFORMATION_SCHEMA_ID,
    "InFoRmAtIoN_ScHeMa",
  ),
];

fn assert_provider<S: SysViewProviderSpi>() {
  for (canonical, id, mixed) in CASE_LI {
    for input in [canonical, mixed] {
      assert!(S::is_system_schema(input));
      assert_eq!(S::system_schema_of(input), Some(id));
      assert_eq!(S::system_schema_name_of(input), Some(canonical));
    }
    assert!(S::is_system_schema(&canonical.to_ascii_uppercase()));
    assert_eq!(
      S::system_schema_of(&canonical.to_ascii_uppercase()),
      Some(id)
    );
    assert_eq!(
      S::system_schema_name_of(&canonical.to_ascii_uppercase()),
      Some(canonical)
    );
    assert_eq!(S::system_schema_name_of_id(id), Some(canonical));
  }
  for unknown in ["public", "anydb", "pg_catalog ", ""] {
    assert!(!S::is_system_schema(unknown));
    assert_eq!(S::system_schema_of(unknown), None);
    assert_eq!(S::system_schema_name_of(unknown), None);
  }
  for unknown_id in [
    SchemaId::new(1),
    SchemaId::new(u64::MAX - 1),
    SchemaId::new(u64::MAX - 2),
  ] {
    assert_eq!(S::system_schema_name_of_id(unknown_id), None);
  }
}

#[test]
fn mapping_roundtrip_and_unknown_input() {
  for (canonical, id, mixed) in CASE_LI {
    for input in [canonical, mixed] {
      assert_eq!(system_schema_of(input), Some(id));
      assert_eq!(system_schema_name_of(input), Some(canonical));
      let roundtrip = system_schema_name_of(input).expect("canonical name");
      assert_eq!(roundtrip, canonical);
      assert_eq!(system_schema_of(roundtrip), Some(id));
    }
    assert_eq!(system_schema_name_of_id(id), Some(canonical));
  }
  for unknown in ["public", "anydb", "pg_catalog ", ""] {
    assert_eq!(system_schema_of(unknown), None);
    assert_eq!(system_schema_name_of(unknown), None);
  }
  for unknown_id in [
    SchemaId::new(1),
    SchemaId::new(u64::MAX - 1),
    SchemaId::new(u64::MAX - 2),
  ] {
    assert_eq!(system_schema_name_of_id(unknown_id), None);
  }
}

#[test]
fn scan_provider_matches_schema_helpers() {
  assert_provider::<PgSysViewProvider>();
}
