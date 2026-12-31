//! SPI status classification over literals, comments and statement verbs.

use anydb_pg_abi::spi_status_code;

/// `SPI_execute` SELECT success status (`SPI_OK_SELECT`).
const SPI_OK_SELECT: i32 = 5;
/// `SPI_execute` utility statement success (`SPI_OK_UTILITY`).
const SPI_OK_UTILITY: i32 = 4;
/// `SPI_execute` INSERT success status (`SPI_OK_INSERT`).
const SPI_OK_INSERT: i32 = 7;
/// `SPI_execute` DELETE success status (`SPI_OK_DELETE`).
const SPI_OK_DELETE: i32 = 8;
/// `SPI_execute` UPDATE success status (`SPI_OK_UPDATE`).
const SPI_OK_UPDATE: i32 = 9;
/// `SPI_execute` INSERT ... RETURNING success status (`SPI_OK_INSERT_RETURNING`).
const SPI_OK_INSERT_RETURNING: i32 = 11;
/// `SPI_execute` DELETE ... RETURNING success status (`SPI_OK_DELETE_RETURNING`).
const SPI_OK_DELETE_RETURNING: i32 = 12;
/// `SPI_execute` UPDATE ... RETURNING success status (`SPI_OK_UPDATE_RETURNING`).
const SPI_OK_UPDATE_RETURNING: i32 = 13;
/// `SPI_execute` MERGE success status (`SPI_OK_MERGE`).
const SPI_OK_MERGE: i32 = 18;
/// `SPI_execute` MERGE ... RETURNING success status (`SPI_OK_MERGE_RETURNING`).
const SPI_OK_MERGE_RETURNING: i32 = 19;

fn status(sql: &str, row_cnt: usize, processed: u64) -> i32 {
  spi_status_code(sql, row_cnt, processed)
}

#[test]
fn returning_inside_literals_and_comments_is_ignored() {
  let case_li = [
    "INSERT INTO t VALUES ('returning')",
    "INSERT INTO t VALUES (E'it\\'s returning')",
    "INSERT INTO t VALUES ($tag$ returning $tag$)",
    "INSERT INTO t VALUES ($$returning$$)",
    "INSERT INTO t (\"returning\") VALUES (1)",
    "INSERT INTO t (returning_id) VALUES (1)",
    "-- returning\nINSERT INTO t VALUES (1)",
    "/* outer /* returning */ still */ INSERT INTO t VALUES (1)",
    "INSERT INTO t VALUES (1) -- returning",
    "INSERT INTO t VALUES (1) /* returning */",
    "INSERT INTO t VALUES ('unterminated returning)",
    "INSERT INTO t VALUES ($tag$ returning)",
  ];
  for sql in case_li {
    assert_eq!(
      status(sql, 0, 0),
      SPI_OK_INSERT,
      "unexpected status for {sql}"
    );
  }
}

#[test]
fn returning_outside_literals_and_comments_is_detected() {
  let returning_li = [
    "INSERT INTO t VALUES (1) RETURNING id",
    "insert into t values (1) returning id",
    "-- leading\nINSERT INTO t VALUES (1) RETURNING id",
    "/* leading */ INSERT INTO t VALUES (1) RETURNING id",
    "INSERT INTO t VALUES (1) RETURNING/**/id",
    "INSERT INTO t VALUES ($) RETURNING id",
  ];
  for sql in returning_li {
    assert_eq!(
      status(sql, 0, 0),
      SPI_OK_INSERT_RETURNING,
      "unexpected status for {sql}"
    );
  }
  assert_eq!(
    status("UPDATE t SET a = 1 RETURNING a", 0, 0),
    SPI_OK_UPDATE_RETURNING
  );
  assert_eq!(
    status("DELETE FROM t RETURNING *", 0, 0),
    SPI_OK_DELETE_RETURNING
  );
  assert_eq!(
    status(
      "MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE RETURNING *",
      0,
      0
    ),
    SPI_OK_MERGE_RETURNING
  );
  assert_eq!(
    status("INSERT INTO t VALUES (1) \"RETURNING\"", 0, 0),
    SPI_OK_INSERT
  );
  assert_eq!(status("INSERT INTO t VALUES (1)", 0, 0), SPI_OK_INSERT);
  assert_eq!(status("UPDATE t SET a = 1", 0, 0), SPI_OK_UPDATE);
  assert_eq!(status("DELETE FROM t", 0, 0), SPI_OK_DELETE);
  assert_eq!(status("MERGE INTO t USING s ON true", 0, 0), SPI_OK_MERGE);
  assert_eq!(
    status("DELETE FROM t RETURNING id", 0, 0),
    SPI_OK_DELETE_RETURNING
  );
}

#[test]
fn leading_trivia_and_verb_classification_are_preserved() {
  assert_eq!(status("/* c */ SELECT 1", 1, 0), SPI_OK_SELECT);
  assert_eq!(status("-- c\nVALUES (1)", 0, 0), SPI_OK_SELECT);
  assert_eq!(status("TABLE t", 0, 0), SPI_OK_SELECT);
  assert_eq!(status("/* c */ WITH q AS (1)", 0, 1), SPI_OK_SELECT);
  assert_eq!(status("/* c */ WITH q AS (1)", 0, 0), SPI_OK_UTILITY);
  assert_eq!(status("CREATE TABLE t (a int)", 0, 0), SPI_OK_UTILITY);
  assert_eq!(status("some_long_unknown_verb t", 1, 0), SPI_OK_UTILITY);
  assert_eq!(status("unknown t", 1, 0), SPI_OK_SELECT);
}
