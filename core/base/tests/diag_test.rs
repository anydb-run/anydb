//! Protocol-neutral diagnostic carrier.

use anydb_base::SqlDiag;

const SQLSTATE_INTERNAL: &str = "XX000";

#[test]
fn builders_attach_optional_fields() {
  let diag = SqlDiag::new(SQLSTATE_INTERNAL, "boom")
    .with_detail("detail")
    .with_hint("hint")
    .with_position(7)
    .with_object("public", "orders", "")
    .with_datatype("int4")
    .with_constraint("orders_pkey");
  assert_eq!(diag.sqlstate, SQLSTATE_INTERNAL);
  assert_eq!(diag.message, "boom");
  assert_eq!(diag.detail.as_deref(), Some("detail"));
  assert_eq!(diag.hint.as_deref(), Some("hint"));
  assert_eq!(diag.position, Some(7));
  assert_eq!(diag.schema.as_deref(), Some("public"));
  assert_eq!(diag.table.as_deref(), Some("orders"));
  assert_eq!(diag.column, None);
  assert_eq!(diag.datatype.as_deref(), Some("int4"));
  assert_eq!(diag.constraint.as_deref(), Some("orders_pkey"));
}

#[test]
fn individual_setters_fill_single_fields() {
  let diag = SqlDiag::new(SQLSTATE_INTERNAL, "boom")
    .with_schema("s")
    .with_table("t")
    .with_column("c");
  assert_eq!(diag.schema.as_deref(), Some("s"));
  assert_eq!(diag.table.as_deref(), Some("t"));
  assert_eq!(diag.column.as_deref(), Some("c"));
}
