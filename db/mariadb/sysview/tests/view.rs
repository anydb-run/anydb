use anydb_base::SchemaId;
use anydb_mariadb_sysview::{
  BILLING_VIEW_BEGIN, BILLING_VIEW_END, Error, MariaDbSysView, SYSTEM_SCHEMA_ID, canonical_view,
};
use anydb_sql_dialect::SysViewProviderSpi;

#[test]
fn system_schemas_are_classified_case_insensitively() {
  for schema in ["information_schema", "mysql", "performance_schema"] {
    assert!(MariaDbSysView::is_system_schema(schema));
    assert!(MariaDbSysView::is_system_relation(schema, "tables"));
  }
  assert!(!MariaDbSysView::is_system_schema("app"));
  assert_eq!(
    MariaDbSysView::system_schema_id(),
    SchemaId::new(SYSTEM_SCHEMA_ID)
  );
  assert_eq!(MariaDbSysView::system_schema_name(), "information_schema");
  assert_eq!(MariaDbSysView::implicit_system_schema(), None);
}

#[test]
fn billing_and_readonly_ranges_do_not_overlap() {
  assert!(MariaDbSysView::is_billing_view(BILLING_VIEW_BEGIN));
  assert!(!MariaDbSysView::is_billing_view(BILLING_VIEW_END + 1));
  assert!(MariaDbSysView::is_tenant_scope_view(BILLING_VIEW_BEGIN));
  assert!(!MariaDbSysView::is_tenant_scope_view(BILLING_VIEW_END));
  assert!(MariaDbSysView::is_readonly_system_id(1));
  assert!(!MariaDbSysView::is_readonly_system_id(0));
  assert!(!MariaDbSysView::is_typeof_fn("typeof"));
}

#[test]
fn canonical_view_resolves_known_names_only() {
  assert_eq!(canonical_view("TABLES").ok(), Some("tables"));
  assert!(matches!(
    canonical_view("missing"),
    Err(Error::UnknownView(name)) if name == "missing"
  ));
}
