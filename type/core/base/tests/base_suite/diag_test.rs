//! Protocol-neutral diagnostic carrier.

use anydb_base::{SQLSTATE_INTERNAL_ERROR, SqlDiag};

#[test]
fn builder_attach_optional_field() {
  let diag = SqlDiag::new(SQLSTATE_INTERNAL_ERROR, "boom")
    .with_detail("detail")
    .with_hint("hint")
    .with_position(7)
    .with_object("public", "orders", "")
    .with_datatype("int4")
    .with_constraint("orders_pkey");
  assert_eq!(diag.sqlstate, SQLSTATE_INTERNAL_ERROR);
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
fn individual_setter_fill_single_field() {
  let diag = SqlDiag::new(SQLSTATE_INTERNAL_ERROR, "boom")
    .with_schema("s")
    .with_table("t")
    .with_column("c");
  assert_eq!(diag.schema.as_deref(), Some("s"));
  assert_eq!(diag.table.as_deref(), Some("t"));
  assert_eq!(diag.column.as_deref(), Some("c"));
}
