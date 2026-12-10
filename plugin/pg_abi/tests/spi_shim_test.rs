//! SPI statement classification helpers.

use anydb_pg_abi::test_support::sql_has_returning;

#[test]
fn returning_scanner_ignores_quoted_text_and_comment() {
  assert!(!sql_has_returning("INSERT INTO t VALUES ('returning')"));
  assert!(!sql_has_returning(
    "INSERT INTO t (returning_id) VALUES (1)"
  ));
  assert!(!sql_has_returning(
    "/* returning */ INSERT INTO t VALUES (1)"
  ));
  assert!(sql_has_returning("INSERT INTO t VALUES (1) RETURNING id"));
  assert!(!sql_has_returning("-- returning\nINSERT INTO t VALUES (1)"));
  assert!(!sql_has_returning("INSERT INTO \"returning\" VALUES (1)"));
  assert!(sql_has_returning("insert into t values (1) returning id"));
  assert!(!sql_has_returning(
    "/* outer /* returning */ still */ INSERT INTO t VALUES (1)"
  ));
}
