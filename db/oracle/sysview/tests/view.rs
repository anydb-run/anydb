use anydb_base::SchemaId;
use anydb_catalog::MetaKind;
use anydb_oracle_sysview::{
  BILLING_VIEW_BEGIN, BILLING_VIEW_END, Error, OracleSysView, SYSTEM_OBJECT_KIND, SYSTEM_SCHEMA_ID,
  USAGE_TABLE_ID_LI, canonical_view,
};
use anydb_sql_dialect::SysViewProviderSpi;
use anydb_usage::{SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY};

#[test]
fn system_schemas_are_classified_case_insensitively() {
  for schema in ["SYS", "system", "SyS"] {
    assert!(OracleSysView::is_system_schema(schema));
  }
  assert!(!OracleSysView::is_system_schema("HR"));
  assert_eq!(
    OracleSysView::system_schema_id(),
    SchemaId::new(SYSTEM_SCHEMA_ID)
  );
  assert_eq!(OracleSysView::system_schema_name(), "SYS");
  assert_eq!(OracleSysView::implicit_system_schema(), None);
}

#[test]
fn only_catalog_views_of_a_system_schema_are_system_relations() {
  assert!(OracleSysView::is_system_relation("sys", "all_tables"));
  assert!(OracleSysView::is_system_relation("SYSTEM", "USER_TABLES"));
  assert!(!OracleSysView::is_system_relation("sys", "emp"));
  assert!(!OracleSysView::is_system_relation("hr", "all_tables"));
}

#[test]
fn billing_and_readonly_ranges_do_not_overlap() {
  assert!(OracleSysView::is_billing_view(BILLING_VIEW_BEGIN));
  assert!(!OracleSysView::is_billing_view(BILLING_VIEW_END + 1));
  assert!(OracleSysView::is_tenant_scope_view(BILLING_VIEW_BEGIN));
  assert!(!OracleSysView::is_tenant_scope_view(BILLING_VIEW_END));
  assert!(OracleSysView::is_readonly_system_id(1));
  assert!(!OracleSysView::is_readonly_system_id(0));
  assert!(!OracleSysView::is_typeof_fn("typeof"));
}

#[test]
fn canonical_view_resolves_known_names_only() {
  assert_eq!(canonical_view("all_tables").ok(), Some("ALL_TABLES"));
  assert_eq!(canonical_view("v$session").ok(), Some("V$SESSION"));
  assert!(matches!(
    canonical_view("v$missing"),
    Err(Error::UnknownView(name)) if name == "v$missing"
  ));
}

#[test]
fn system_views_and_metering_tables_are_wired_to_the_shared_catalog() {
  assert_eq!(SYSTEM_OBJECT_KIND, MetaKind::View);
  assert_eq!(
    USAGE_TABLE_ID_LI,
    [SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_ENGINE_DAILY]
  );
}
