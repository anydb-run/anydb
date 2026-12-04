//! PostgreSQL diagnostic catalogue and canonical constructor coverage.

use anydb_base::{Error, PgDiag, pg_err::lookup_errmsg_sqlstate};

#[test]
fn generated_rules_map_high_frequency_messages() {
  assert_eq!(
    lookup_errmsg_sqlstate("relation \"orders\" already exists"),
    Some("42P07")
  );
  assert_eq!(lookup_errmsg_sqlstate("division by zero"), Some("22012"));
  assert_eq!(
    lookup_errmsg_sqlstate("ON CONFLICT DO SELECT requires a RETURNING clause"),
    Some("42601")
  );
  assert_eq!(lookup_errmsg_sqlstate("not a PostgreSQL message"), None);
}

#[test]
fn canonical_constructors_carry_wire_fields() {
  let diag = PgDiag::returning_excluded_reference();
  assert_eq!(diag.sqlstate, "42P01");
  assert_eq!(diag.table.as_deref(), Some("excluded"));
  assert!(diag.detail.is_some());

  let diag = PgDiag::on_conflict_select_requires_inference();
  assert_eq!(diag.sqlstate, "42601");
  assert_eq!(
    diag.message,
    "ON CONFLICT DO SELECT requires inference specification or constraint name"
  );
  assert!(diag.hint.is_some());

  let diag = PgDiag::duplicate_key("orders_pkey");
  assert_eq!(diag.sqlstate, "23505");
  assert_eq!(diag.constraint.as_deref(), Some("orders_pkey"));

  let diag = PgDiag::division_by_zero()
    .with_position(7)
    .with_object("public", "orders", "total");
  assert_eq!(diag.position, Some(7));
  assert_eq!(diag.schema.as_deref(), Some("public"));
  assert_eq!(diag.column.as_deref(), Some("total"));
}

#[test]
fn base_errors_convert_to_diagnostics() {
  let diag = Error::DuplicateTable("orders").to_pg_diag();
  assert_eq!(diag.sqlstate, "42P07");
  assert_eq!(diag.message, "relation \"orders\" already exists");

  let diag = Error::UndefinedTable("orders").to_pg_diag();
  assert_eq!(diag.sqlstate, "42P01");
  assert_eq!(diag.table.as_deref(), Some("orders"));
}
