//! Normalizer lexer residuals: comments before modifier parens and national strings.

use anydb_base::SqlType;
use anydb_plan::normalize_sql;

#[test]
fn comment_before_modifier_parens_opens_the_scope() {
  let normalized = normalize_sql("SELECT VARCHAR /*c*/ (64)");
  assert_eq!(normalized.text, "SELECT VARCHAR /*c*/ (64)");
  assert!(normalized.param_type_li.is_empty());

  // A line comment before the parens opens the scope too.
  let normalized = normalize_sql("SELECT NUMERIC --w\n(10, 2)");
  assert_eq!(normalized.text, "SELECT NUMERIC --w\n(10, 2)");
  assert!(normalized.param_type_li.is_empty());

  // A nested block comment is skipped whole.
  let normalized = normalize_sql("SELECT BIT /*a /*b*/ c*/ VARYING (8)");
  assert_eq!(normalized.text, "SELECT BIT /*a /*b*/ c*/ VARYING (8)");
  assert!(normalized.param_type_li.is_empty());

  // Integers after the modifier scope closes still parameterize.
  let normalized = normalize_sql("SELECT VARCHAR /*w*/ (64), 7");
  assert_eq!(normalized.text, "SELECT VARCHAR /*w*/ (64), $1");
  assert_eq!(normalized.param_type_li, [SqlType::Int8]);
}

#[test]
fn national_string_parameterizes_as_one_placeholder() {
  let normalized = normalize_sql("SELECT N'abc'");
  assert_eq!(normalized.text, "SELECT $1");
  assert_eq!(normalized.param_type_li, [SqlType::Text]);

  // The lowercase prefix and a doubled quote inside the body stay intact.
  let normalized = normalize_sql("SELECT n'it''s'");
  assert_eq!(normalized.text, "SELECT $1");
  assert_eq!(normalized.param_type_li, [SqlType::Text]);

  // Two national strings extract two parameters in order.
  let normalized = normalize_sql("SELECT N'a', n'b'");
  assert_eq!(normalized.text, "SELECT $1, $2");
  assert_eq!(normalized.param_type_li, [SqlType::Text, SqlType::Text]);

  // A longer name or a mixed prefix never parameterizes its tail.
  let normalized = normalize_sql("SELECT NCHAR'x'");
  assert_eq!(normalized.text, "SELECT NCHAR$1");
  assert_eq!(normalized.param_type_li, [SqlType::Text]);

  // A national string mixes with numeric extraction in one statement.
  let normalized = normalize_sql("SELECT N'a', 1");
  assert_eq!(normalized.text, "SELECT $1, $2");
  assert_eq!(normalized.param_type_li, [SqlType::Text, SqlType::Int8]);
}
