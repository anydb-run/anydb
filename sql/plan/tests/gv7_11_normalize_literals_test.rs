//! GV7_11: `normalize_sql_key` preserves bit/hex/unicode string literals and
//! types overflowing integers as `Numeric`.

use anydb_plan::normalize_sql_key;
use anydb_spi_type::SqlType;

#[test]
fn gv7_11_preserves_prefixed_string_literals_without_syntax_corruption() {
  for sql in [
    "SELECT B'1010'",
    "SELECT b'01'",
    "SELECT X'DEAD'",
    "SELECT x'ff'",
    "SELECT U&'d\\0061t\\+000061'",
  ] {
    let norm = normalize_sql_key(sql);
    assert_eq!(norm.text, sql);
    assert!(norm.param_type_li.is_empty());
    assert!(norm.param_text_li.is_empty());
  }
}

#[test]
fn gv7_11_distinguishes_int8_numeric_and_float8_literals() {
  let int_q = normalize_sql_key("SELECT * FROM t WHERE id = 42");
  assert_eq!(int_q.text, "SELECT * FROM t WHERE id = $1");
  assert_eq!(int_q.param_type_li, vec![SqlType::Int8]);

  let big_q = normalize_sql_key("SELECT * FROM t WHERE id = 99999999999999999999999");
  assert_eq!(big_q.text, "SELECT * FROM t WHERE id = $1");
  assert_eq!(big_q.param_type_li, vec![SqlType::Numeric]);

  let float_q = normalize_sql_key("SELECT * FROM t WHERE score = 3.5");
  assert_eq!(float_q.text, "SELECT * FROM t WHERE score = $1");
  assert_eq!(float_q.param_type_li, vec![SqlType::Float8]);
}
