//! MariaDB message-template rendering coverage.

use anydb_mariadb_err::{MariaDbArg, MariaDbDiag, lookup_errno, lookup_symbol, render};

#[test]
fn renders_string_and_integer_conversions() {
  let Some(dup) = lookup_symbol("ER_DUP_ENTRY") else {
    panic!("missing ER_DUP_ENTRY");
  };
  assert_eq!(
    dup.render(&[MariaDbArg::Text("orders"), MariaDbArg::Int(1)]),
    "Duplicate entry 'orders' for key 1"
  );
  let Some(table) = lookup_symbol("ER_NO_SUCH_TABLE") else {
    panic!("missing ER_NO_SUCH_TABLE");
  };
  assert_eq!(
    table.render(&[MariaDbArg::Text("shop"), MariaDbArg::Text("orders")]),
    "Table 'shop.orders' doesn't exist"
  );
}

#[test]
fn escapes_and_quotes_identifier_suffixes() {
  let Some(create) = lookup_symbol("ER_CANT_CREATE_TABLE") else {
    panic!("missing ER_CANT_CREATE_TABLE");
  };
  assert_eq!(
    create.render(&[
      MariaDbArg::Text("a`b"),
      MariaDbArg::Text("t"),
      MariaDbArg::Int(2),
    ]),
    "Can't create table `a``b`.`t` (errno: 2)"
  );
}

#[test]
fn truncates_precision_and_nice_cut_suffixes() {
  let Some(dup_key) = lookup_symbol("ER_DUP_KEY") else {
    panic!("missing ER_DUP_KEY");
  };
  let long = "x".repeat(200);
  assert_eq!(
    dup_key.render(&[MariaDbArg::Text(&long)]),
    format!("Can't write; duplicate key in table '{}'", "x".repeat(192))
  );
  let Some(dup_entry) = lookup_symbol("ER_DUP_ENTRY") else {
    panic!("missing ER_DUP_ENTRY");
  };
  assert_eq!(
    dup_entry.render(&[MariaDbArg::Text(&long), MariaDbArg::Int(7)]),
    format!("Duplicate entry '{}{}' for key 7", "x".repeat(189), "...")
  );
}

#[test]
fn literal_percent_unknown_and_positional_conversions() {
  assert_eq!(render("100%% ready", &[]), "100% ready");
  assert_eq!(render("trailing %", &[]), "trailing %");
  assert_eq!(render("value %`s", &[]), "value %s");
  assert_eq!(
    render("%2$*1$s", &[MariaDbArg::Int(3), MariaDbArg::Text("ab")]),
    "ab"
  );
  assert_eq!(
    render("%.*s", &[MariaDbArg::Int(3), MariaDbArg::Text("abcdef")]),
    "abc"
  );
}

#[test]
fn numeric_conversions_cover_every_catalogue_kind() {
  assert_eq!(
    render(
      "%d/%u/%x/%X/%o",
      &[
        MariaDbArg::Int(-2),
        MariaDbArg::UInt(7),
        MariaDbArg::UInt(255),
        MariaDbArg::UInt(255),
        MariaDbArg::UInt(8),
      ]
    ),
    "-2/7/ff/FF/10"
  );
  assert_eq!(render("%.1f", &[MariaDbArg::Float(1.5)]), "1.5");
  assert_eq!(render("%c", &[MariaDbArg::Int(65)]), "A");
}

#[test]
fn diagnostics_render_the_same_catalogue_text() {
  let Some(diag) = MariaDbDiag::from_errno(1365, &[]) else {
    panic!("missing errno 1365");
  };
  assert_eq!(diag.errno, 1365);
  assert_eq!(diag.sqlstate, "22012");
  assert_eq!(diag.message, "Division by 0");
  let Some(division) = lookup_errno(1365) else {
    panic!("missing errno 1365");
  };
  assert_eq!(
    MariaDbDiag::from_err(division, &[]),
    MariaDbDiag::new(1365, "22012", "Division by 0")
  );
}
