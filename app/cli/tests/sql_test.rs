//! SQL generation and the PostgreSQL lexical statement splitter.

use anydb_cli::{
  error::Error,
  sql::{
    LOCK, MAX_CONN, TimeoutSet, alter_database, alter_role, create_org, quote_literal,
    reset_option_li, split_statement, split_statement_state,
  },
};
use anydb_pg_proto::quote_ident;

#[test]
fn quotes_identifier_and_literal() {
  assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
  assert_eq!(quote_literal("a'b"), "'a''b'");
}

#[test]
fn renders_create_org_with_timeouts() {
  let timeout = TimeoutSet {
    statement_ms: Some(5_000),
    lock_ms: Some(1_000),
    ..TimeoutSet::default()
  };
  let sql = create_org("acme", &timeout, &[], true);
  assert_eq!(
    sql,
    "CREATE ORG IF NOT EXISTS \"acme\" WITH (statement_timeout = 5000, lock_timeout = 1000)"
  );
}

#[test]
fn splits_scripts_without_breaking_quoted_semicolons() {
  assert_eq!(
    split_statement("SELECT ';'; SELECT \";\"; SELECT 3"),
    vec![
      String::from("SELECT ';'"),
      String::from("SELECT \";\""),
      String::from("SELECT 3"),
    ]
  );
}

#[test]
fn skips_comments_escape_literals_and_dollar_bodies() {
  let script = "SELECT 1; -- a; b'\nSELECT E'a\\';b'; /* x; /* y; */ z */ SELECT $$a;b$$; DO $tag$ BEGIN x; END $tag$;";
  assert_eq!(
    split_statement(script),
    vec![
      String::from("SELECT 1"),
      String::from("SELECT E'a\\';b'"),
      String::from("SELECT $$a;b$$"),
      String::from("DO $tag$ BEGIN x; END $tag$"),
    ]
  );
}

#[test]
fn reports_whether_the_script_is_complete() {
  assert!(split_statement_state("SELECT 1;").complete);
  assert!(split_statement_state("SELECT 1; -- trailing").complete);
  assert!(!split_statement_state("SELECT 1").complete);
  assert!(!split_statement_state("SELECT 'open;").complete);
  assert!(!split_statement_state("SELECT $$open;").complete);
}

#[test]
fn rejects_empty_alter() {
  let err =
    alter_database("app", &TimeoutSet::default(), None, &[]).expect_err("empty alter must fail");
  assert!(
    matches!(
      err,
      Error::Invalid(ref msg) if msg == "database alter needs a set or reset option"
    ),
    "unexpected empty alter error: {err:?}"
  );
}

#[test]
fn database_alter_uses_one_assignment_per_statement() {
  let timeout = TimeoutSet {
    statement_ms: Some(5_000),
    ..TimeoutSet::default()
  };
  let sql_li = alter_database("app", &timeout, Some(2), &[String::from(LOCK)]).unwrap();
  assert_eq!(
    sql_li,
    vec![
      String::from("ALTER DATABASE \"app\" SET statement_timeout = 5000"),
      String::from("ALTER DATABASE \"app\" SET max_conn = 2"),
      String::from("ALTER DATABASE \"app\" RESET lock_timeout"),
    ]
  );
}

#[test]
fn role_reset_of_connection_limit_uses_inherit_value() {
  let sql_li = alter_role(
    "alice",
    &TimeoutSet::default(),
    None,
    &[String::from(MAX_CONN)],
  )
  .unwrap();
  assert_eq!(
    sql_li,
    vec![String::from("ALTER ROLE \"alice\" CONNECTION LIMIT -1")]
  );
}

#[test]
fn reset_validation_runs_before_all_expansion() {
  let err = reset_option_li(&[String::from("all"), String::from("bogus")])
    .expect_err("unknown reset option must fail before all expansion");
  assert!(
    matches!(err, Error::Invalid(ref msg) if msg == "unknown timeout `bogus`"),
    "unexpected reset error: {err:?}"
  );
}
