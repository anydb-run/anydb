//! Cross-tenant regression tests for user-name resolution.

use std::collections::BTreeSet;

use anydb_base::{DatabaseId, SchemaId, SqlType, TableId, TenantId};
use anydb_oracle_sysview::{DictCatalog, DictColumn, DictRow, DictSession, DictTable, DictUser};

const TENANT_A: TenantId = TenantId::new(11);
const TENANT_B: TenantId = TenantId::new(12);
const DB: DatabaseId = DatabaseId::new(1);
const SHARED_SCHEMA: SchemaId = SchemaId::new(10);

fn catalog() -> DictCatalog {
  let mut cat = DictCatalog::new();
  cat.push_user(DictUser::new(TENANT_A, Some(DB), SHARED_SCHEMA, "ALICE"));
  cat.push_user(DictUser::new(TENANT_B, Some(DB), SHARED_SCHEMA, "BOB"));
  for (tenant_id, table_id, name) in [
    (TENANT_A, TableId::new(101), "A_ACCOUNTS"),
    (TENANT_B, TableId::new(102), "B_ACCOUNTS"),
  ] {
    cat.push_table(
      DictTable::new(tenant_id, DB, SHARED_SCHEMA, table_id, name).with_column(DictColumn::new(
        1,
        "ID",
        SqlType::Int4,
      )),
    );
  }
  cat
}

fn session_a() -> DictSession {
  DictSession::new(TENANT_A, DB, SHARED_SCHEMA, "ALICE").with_dba()
}

fn session_b() -> DictSession {
  DictSession::new(TENANT_B, DB, SHARED_SCHEMA, "BOB").with_dba()
}

fn owner_li<'a>(row_li: &'a [DictRow<'a>]) -> BTreeSet<&'a str> {
  row_li
    .iter()
    .filter_map(|row| row.text_value("OWNER"))
    .collect()
}

fn user_name_li<'a>(row_li: &'a [DictRow<'a>]) -> BTreeSet<&'a str> {
  row_li
    .iter()
    .filter_map(|row| row.text_value("USERNAME"))
    .collect()
}

#[test]
fn user_name_lookup_is_scoped_to_tenant_and_database() {
  let cat = catalog();
  assert_eq!(cat.user_name(TENANT_A, DB, SHARED_SCHEMA), Some("ALICE"));
  assert_eq!(cat.user_name(TENANT_B, DB, SHARED_SCHEMA), Some("BOB"));
  assert_eq!(cat.user_name(TenantId::new(99), DB, SHARED_SCHEMA), None);
}

#[test]
fn table_views_never_expose_another_tenants_user_name() {
  let cat = catalog();
  for view in ["USER_TABLES", "ALL_TABLES", "DBA_TABLES"] {
    let a_li = cat.view_row_li(view, &session_a()).expect(view);
    let a_owner_li = owner_li(&a_li);
    assert!(a_owner_li.contains("ALICE"), "{view}: missing ALICE");
    assert!(!a_owner_li.contains("BOB"), "{view}: leaked BOB");
    assert!(
      a_li
        .iter()
        .all(|row| row.text_value("TABLE_NAME") != Some("B_ACCOUNTS")),
      "{view}: leaked tenant B table"
    );

    let b_li = cat.view_row_li(view, &session_b()).expect(view);
    let b_owner_li = owner_li(&b_li);
    assert!(b_owner_li.contains("BOB"), "{view}: missing BOB");
    assert!(!b_owner_li.contains("ALICE"), "{view}: leaked ALICE");
    assert!(
      b_li
        .iter()
        .all(|row| row.text_value("TABLE_NAME") != Some("A_ACCOUNTS")),
      "{view}: leaked tenant A table"
    );
  }
}

#[test]
fn user_views_never_expose_another_tenants_user() {
  let cat = catalog();
  for view in ["USER_USERS", "ALL_USERS", "DBA_USERS"] {
    let a_row_li = cat.view_row_li(view, &session_a()).expect(view);
    assert_eq!(user_name_li(&a_row_li), BTreeSet::from(["ALICE"]), "{view}");

    let b_row_li = cat.view_row_li(view, &session_b()).expect(view);
    assert_eq!(user_name_li(&b_row_li), BTreeSet::from(["BOB"]), "{view}");
  }
}
