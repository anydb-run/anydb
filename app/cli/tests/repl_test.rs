//! Keyset pagination statements of `repl verify-sync`.

use anydb_cli::command::repl::page_sql;

#[test]
fn first_page_has_no_predicate() {
  let pk_li = [String::from("id")];
  assert_eq!(
    page_sql("public.orders", &pk_li, 100, None),
    "SELECT * FROM \"public\".\"orders\" ORDER BY \"id\" LIMIT 100"
  );
}

#[test]
fn cursor_uses_a_keyset_tuple() {
  let pk_li = [String::from("a"), String::from("b")];
  let cursor = [Some(String::from("1")), Some(String::from("x'y"))];
  assert_eq!(
    page_sql("t", &pk_li, 10, Some(&cursor)),
    "SELECT * FROM \"t\" WHERE (\"a\", \"b\") > ('1', 'x''y') ORDER BY \"a\", \"b\" LIMIT 10"
  );
}
