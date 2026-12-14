use anydb_sql_ir::{
  Error,
  lex_util::{self, LexConfig, ORACLE_PLSQL, ORACLE_SQL, RawKind, RawToken},
};

/// Collects `(kind, text)` pairs without the end marker.
fn kinds<'a>(src: &'a str, config: &LexConfig) -> Vec<(RawKind, &'a str)> {
  lex_util::tokenize(src, config)
    .expect("source should tokenize")
    .into_iter()
    .filter(|token| token.kind != RawKind::Eof)
    .map(|token| (token.kind, token.text))
    .collect()
}

#[test]
fn doubled_delimiters_decode_to_one_character() {
  assert_eq!(lex_util::decode_doubled("it''s", '\'', false), "it's");
  assert_eq!(lex_util::decode_doubled("a\"\"b", '"', false), "a\"b");
  assert_eq!(lex_util::decode_doubled(r"a\'b", '\'', true), "a'b");
}

#[test]
fn identifier_character_classes_match_oracle_rules() {
  for ch in ['a', 'Z', '_', '$', '#', 'é'] {
    assert!(lex_util::is_word_start(ch), "{ch}");
    assert!(lex_util::is_word_part(ch), "{ch}");
  }
  for ch in ['0', '.', '-'] {
    assert!(!lex_util::is_word_start(ch), "{ch}");
    assert!(lex_util::is_word_part(ch) == ch.is_alphanumeric(), "{ch}");
  }
}

#[test]
fn oracle_sql_scans_params_and_national_literals() {
  let token_li = kinds("SELECT :a, :1, n'it''s', q'[x]' FROM t", &ORACLE_SQL);
  assert_eq!(token_li[0], (RawKind::Word, "SELECT"));
  assert_eq!(token_li[1], (RawKind::Param, "a"));
  assert_eq!(token_li[3], (RawKind::Param, "1"));
  assert_eq!(token_li[5], (RawKind::Str, "it''s"));
  assert_eq!(token_li[7], (RawKind::AltStr, "x"));
}

#[test]
fn plsql_scans_bind_colons_as_symbols_and_keeps_dot_dot() {
  let token_li = kinds("a :b := c(1..2);", &ORACLE_PLSQL);
  assert_eq!(token_li[1], (RawKind::Symbol, ":"));
  assert_eq!(token_li[2], (RawKind::Word, "b"));
  assert_eq!(token_li[3], (RawKind::Symbol, ":="));
  assert_eq!(token_li[6], (RawKind::Number, "1"));
  assert_eq!(token_li[7], (RawKind::Symbol, ".."));
  assert_eq!(token_li[8], (RawKind::Number, "2"));
}

#[test]
fn numeric_literals_keep_exponents_and_suffixes() {
  let token_li = kinds("1 1.5 1e3 2.0f 3D", &ORACLE_SQL);
  let text_li: Vec<&str> = token_li.iter().map(|(_, text)| *text).collect();
  assert_eq!(text_li, vec!["1", "1.5", "1e3", "2.0f", "3D"]);
}

#[test]
fn comments_and_alternative_delimiters_are_skipped_and_decoded() {
  let token_li = kinds("-- line\n/* block */ q'<a''b>'", &ORACLE_SQL);
  assert_eq!(token_li, vec![(RawKind::AltStr, "a''b")]);
}

#[test]
fn unterminated_forms_report_offsets() {
  let err = lex_util::tokenize("'oops", &ORACLE_SQL).expect_err("unterminated string");
  assert!(matches!(err, Error::Syntax { offset: 0, .. }));
  let err = lex_util::tokenize("/* oops", &ORACLE_SQL).expect_err("unterminated comment");
  assert!(matches!(err, Error::Syntax { offset: 0, .. }));
}

#[test]
fn token_spans_cover_the_source_slice() {
  let token_li: Vec<RawToken<'_>> = lex_util::tokenize("ab 12", &ORACLE_SQL).unwrap();
  assert_eq!(&"ab 12"[token_li[0].pos..token_li[0].end], "ab");
  assert_eq!(&"ab 12"[token_li[1].pos..token_li[1].end], "12");
  assert_eq!(token_li[2].kind, RawKind::Eof);
}
