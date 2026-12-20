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

#[test]
fn decode_string_applies_mariadb_escapes() {
  assert_eq!(lex_util::decode_string(r"a\nb\tc", '\'', true), "a\nb\tc");
  assert_eq!(
    lex_util::decode_string(r"\0\b\r\Z", '\'', true),
    "\0\u{8}\r\u{1a}"
  );
  assert_eq!(
    lex_util::decode_string(r"a\%b\_c", '\'', true),
    "a\\%b\\_c"
  );
  assert_eq!(lex_util::decode_string("it''s", '\'', true), "it's");
  assert_eq!(lex_util::decode_string(r"a\nb", '\'', false), "a\\nb");
}

#[test]
fn decode_doubled_keeps_the_oracle_backslash_rule() {
  assert_eq!(lex_util::decode_doubled(r"a\'b", '\'', true), "a'b");
  assert_eq!(lex_util::decode_doubled(r"a\nb", '\'', true), "anb");
  assert_eq!(lex_util::decode_doubled("a\"\"b", '"', false), "a\"b");
}

#[test]
fn number_scan_honours_dialect_knobs() {
  use lex_util::NumberScan;

  assert!(lex_util::starts_number(".5", 0));
  assert!(!lex_util::starts_number(".x", 0));
  assert_eq!(lex_util::number_end("0x1F+1", 0, NumberScan::MARIADB), 4);
  assert_eq!(lex_util::number_end("0b1010;", 0, NumberScan::MARIADB), 6);
  assert_eq!(lex_util::number_end("1.5e2,", 0, NumberScan::MARIADB), 5);
  assert_eq!(lex_util::number_end("1f", 0, NumberScan::ORACLE), 2);
  assert_eq!(lex_util::number_end("1f", 0, NumberScan::MARIADB), 1);
  assert_eq!(
    lex_util::number_end("1..2", 0, NumberScan::ORACLE_PLSQL),
    1
  );
  assert_eq!(lex_util::number_end("1..2", 0, NumberScan::ORACLE), 2);
}

#[test]
fn mariadb_word_chars_exclude_hash() {
  use lex_util::WordChars;

  assert!(WordChars::ORACLE.is_first('#'));
  assert!(WordChars::ORACLE.is_part('#'));
  assert!(!WordChars::MARIADB.is_first('#'));
  assert!(!WordChars::MARIADB.is_part('#'));
  assert!(WordChars::MARIADB.is_first('_'));
  assert!(WordChars::MARIADB.is_part('é'));
  assert!(lex_util::is_word_start('$'));
  assert!(lex_util::is_word_part('7'));
}
