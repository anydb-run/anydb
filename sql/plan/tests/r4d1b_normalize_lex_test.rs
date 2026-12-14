//! Normalizer lexer hardening: escape strings, type modifiers and dollar quotes.

use anydb_base::SqlType;
use anydb_plan::normalize_sql;

#[test]
fn escape_string_parameterizes_as_one_placeholder() {
  let normalized = normalize_sql("SELECT E'a\\nb'");
  assert_eq!(normalized.text, "SELECT $1");
  assert_eq!(normalized.param_type_li, [SqlType::Text]);

  // The lowercase prefix and a doubled quote inside the body stay intact.
  let normalized = normalize_sql("SELECT e'it''s'");
  assert_eq!(normalized.text, "SELECT $1");
  assert_eq!(normalized.param_type_li, [SqlType::Text]);

  // Two escape strings extract two parameters in order.
  let normalized = normalize_sql("SELECT E'a', e'b'");
  assert_eq!(normalized.text, "SELECT $1, $2");
  assert_eq!(normalized.param_type_li, [SqlType::Text, SqlType::Text]);
}

#[test]
fn plain_identifier_ending_in_e_never_enables_escapes() {
  // `TYPE` is a plain identifier here, so the string parameterizes alone.
  let normalized = normalize_sql("SELECT TYPE'x'");
  assert_eq!(normalized.text, "SELECT TYPE$1");
  assert_eq!(normalized.param_type_li, [SqlType::Text]);
}

#[test]
fn type_modifier_integer_stays_literal() {
  let normalized = normalize_sql("SELECT VARCHAR(64)");
  assert_eq!(normalized.text, "SELECT VARCHAR(64)");
  assert!(normalized.param_type_li.is_empty());

  // Whitespace before the modifier parens changes nothing.
  let normalized = normalize_sql("SELECT VARCHAR (64)");
  assert_eq!(normalized.text, "SELECT VARCHAR (64)");
  assert!(normalized.param_type_li.is_empty());

  // Every integer inside the modifier scope stays literal.
  let normalized = normalize_sql("SELECT NUMERIC(10,2)");
  assert_eq!(normalized.text, "SELECT NUMERIC(10,2)");
  assert!(normalized.param_type_li.is_empty());

  // A two-word type still opens the modifier scope at `VARYING`.
  let normalized = normalize_sql("SELECT BIT VARYING(8)");
  assert_eq!(normalized.text, "SELECT BIT VARYING(8)");
  assert!(normalized.param_type_li.is_empty());

  // The scope closes at the matching paren, so later values parameterize.
  let normalized = normalize_sql("SELECT count(*), VARCHAR(64) FROM t WHERE id = 7");
  assert_eq!(
    normalized.text,
    "SELECT count(*), VARCHAR(64) FROM t WHERE id = $1"
  );
  assert_eq!(normalized.param_type_li, [SqlType::Int8]);
}

#[test]
fn function_call_argument_still_parameterizes() {
  let normalized = normalize_sql("SELECT CAST(64 AS BIGINT)");
  assert_eq!(normalized.text, "SELECT CAST($1 AS BIGINT)");
  assert_eq!(normalized.param_type_li, [SqlType::Int8]);

  let normalized = normalize_sql("SELECT foo(64)");
  assert_eq!(normalized.text, "SELECT foo($1)");
  assert_eq!(normalized.param_type_li, [SqlType::Int8]);
}

#[test]
fn unterminated_dollar_quote_consumes_the_tail() {
  // A stray `$` closer than one tag length to the end must not degrade the
  // scan into per-character output.
  let normalized = normalize_sql("SELECT $tag$x$");
  assert_eq!(normalized.text, "SELECT $tag$x$");
  assert!(normalized.param_type_li.is_empty());

  let normalized = normalize_sql("SELECT $q$it's a \"quote\"$q$");
  assert_eq!(normalized.text, "SELECT $q$it's a \"quote\"$q$");
  assert!(normalized.param_type_li.is_empty());

  let normalized = normalize_sql("SELECT $$a b$$");
  assert_eq!(normalized.text, "SELECT $$a b$$");
  assert!(normalized.param_type_li.is_empty());
}

#[test]
fn clause_position_and_placeholder_lexer_stays_intact() {
  let normalized = normalize_sql("SELECT id FROM t ORDER BY 1, 2 LIMIT 5");
  assert_eq!(normalized.text, "SELECT id FROM t ORDER BY 1, 2 LIMIT $1");
  assert_eq!(normalized.param_type_li, [SqlType::Int8]);

  // An already parameterized statement passes through unchanged.
  let normalized = normalize_sql("SELECT id FROM t WHERE id = $1");
  assert_eq!(normalized.text, "SELECT id FROM t WHERE id = $1");
  assert!(normalized.param_type_li.is_empty());
}
