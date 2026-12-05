//! Lexical edge cases from PostgreSQL `scan.l`.

mod common;

use anydb_parser::{ErrorKind, KeywordCategory, Lexer, NumKind, StrKind, Tag, Token, TokenKind};

fn lex(src: &str) -> Vec<Token<'_>> {
  let mut lexer = Lexer::new(src);
  let mut tokens = Vec::new();
  loop {
    let token = lexer.next_token().expect("lexer error");
    let end = matches!(token.kind, TokenKind::Eof);
    tokens.push(token);
    if end {
      return tokens;
    }
  }
}

#[test]
fn keywords_and_identifiers_fold_ascii() {
  let tokens = lex("SeLeCt AbC \"AbC\"");
  assert!(matches!(
    &tokens[0].kind,
    TokenKind::Keyword {
      text: "select",
      info
    } if info.category == KeywordCategory::Reserved
  ));
  let TokenKind::Ident { name, quoted } = &tokens[1].kind else {
    panic!("expected folded identifier");
  };
  assert_eq!(name.as_str(), "abc");
  assert!(!quoted);
  let TokenKind::Ident { name, quoted } = &tokens[2].kind else {
    panic!("expected quoted identifier");
  };
  assert_eq!(name.as_str(), "AbC");
  assert!(quoted);
}

#[test]
fn numeric_forms_and_separators() {
  let tokens = lex("0xFF_FF 1_000_000 0o7_7 0b1010 1.5e-3 .5 1..2");
  assert!(matches!(
    &tokens[0].kind,
    TokenKind::Number {
      text: "0xFF_FF",
      kind: NumKind::Hex
    }
  ));
  assert!(matches!(
    &tokens[1].kind,
    TokenKind::Number {
      text: "1_000_000",
      kind: NumKind::Int
    }
  ));
  assert!(matches!(
    &tokens[2].kind,
    TokenKind::Number {
      kind: NumKind::Oct,
      ..
    }
  ));
  assert!(matches!(
    &tokens[3].kind,
    TokenKind::Number {
      kind: NumKind::Bin,
      ..
    }
  ));
  assert!(matches!(
    &tokens[4].kind,
    TokenKind::Number {
      kind: NumKind::Float,
      ..
    }
  ));
  assert!(matches!(
    &tokens[5].kind,
    TokenKind::Number {
      kind: NumKind::Float,
      ..
    }
  ));
  assert!(matches!(
    tokens[6].kind,
    TokenKind::Number { text: "1", .. }
  ));
  assert!(matches!(tokens[7].kind, TokenKind::DotDot));
  assert!(matches!(
    tokens[8].kind,
    TokenKind::Number { text: "2", .. }
  ));
}

#[test]
fn strings_and_escapes() {
  let tokens = lex(r#"'it''s' E'a\nb' $$raw $x$ text$$ $tag$body$tag$ U&'\0041'"#);
  assert!(matches!(
    &tokens[0].kind,
    TokenKind::String {
      value,
      kind: StrKind::Standard
    } if value.as_str() == "it's"
  ));
  assert!(matches!(
    &tokens[1].kind,
    TokenKind::String {
      value,
      kind: StrKind::Escape
    } if value.as_str() == "a\nb"
  ));
  assert!(matches!(
    &tokens[2].kind,
    TokenKind::String { value, .. } if value.as_str() == "raw $x$ text"
  ));
  assert!(matches!(
    &tokens[3].kind,
    TokenKind::String { value, .. } if value.as_str() == "body"
  ));
  assert!(matches!(
    &tokens[4].kind,
    TokenKind::String {
      value,
      kind: StrKind::Unicode
    } if value.as_str() == "A"
  ));
}

#[test]
fn named_parameters_avoid_casts_and_slices() {
  let tokens = lex(":name :: u64 a[lo:hi] :2");
  let tags: Vec<Tag> = tokens.iter().map(|token| token.tag()).collect();
  assert_eq!(
    tags,
    [
      Tag::NamedParam,
      Tag::Typecast,
      Tag::Ident,
      Tag::Ident,
      Tag::LBracket,
      Tag::Ident,
      Tag::Colon,
      Tag::Ident,
      Tag::RBracket,
      Tag::Colon,
      Tag::Number,
      Tag::Eof,
    ]
  );
  assert!(matches!(&tokens[0].kind, TokenKind::NamedParam(name) if name.as_str() == "name"));
}

#[test]
fn quoted_named_parameters_strip_the_delimiter() {
  let tokens = lex(r#":'name' :"other""#);
  assert!(matches!(&tokens[0].kind, TokenKind::NamedParam(name) if name.as_str() == "name"));
  assert!(matches!(&tokens[1].kind, TokenKind::NamedParam(name) if name.as_str() == "other"));
}

#[test]
fn comments_nest_and_operators_stop_before_them() {
  let tokens = lex("a /* x /* y */ z */ +-- rest\nb +/*c*/d");
  let tags: Vec<Tag> = tokens.iter().map(|token| token.tag()).collect();
  assert_eq!(
    tags,
    [
      Tag::Ident,
      Tag::Plus,
      Tag::Ident,
      Tag::Plus,
      Tag::Ident,
      Tag::Eof
    ]
  );
}

#[test]
fn unterminated_tokens_report_positions() {
  let error = {
    let mut lexer = Lexer::new("SELECT 'x");
    lexer.next_token().unwrap();
    lexer.next_token().unwrap_err()
  };
  assert_eq!(error.kind, ErrorKind::Unterminated);
  assert_eq!((error.line, error.column), (1, 8));
  assert!(error.message.contains("unterminated quoted string"));

  let error = {
    let mut lexer = Lexer::new("SELECT 1 /*");
    lexer.next_token().unwrap();
    lexer.next_token().unwrap();
    lexer.next_token().unwrap_err()
  };
  assert_eq!(error.kind, ErrorKind::Unterminated);
  assert_eq!((error.line, error.column), (1, 10));
  assert!(error.message.contains("unterminated /* comment"));
}

#[test]
fn unicode_escapes_and_large_parameters() {
  let tokens = lex(r#"E'\uD83D\uDE00' U&'a\\b'"#);
  assert!(matches!(
    &tokens[0].kind,
    TokenKind::String { value, .. } if value.as_str() == "\u{1f600}"
  ));
  assert!(matches!(
    &tokens[1].kind,
    TokenKind::String { value, .. } if value.as_str() == "a\\b"
  ));

  let error = Lexer::new("$4294967296").next_token().unwrap_err();
  assert!(error.message.contains("parameter number too large"));
}

#[test]
fn numeric_junk_is_rejected() {
  for (src, message) in [
    ("1abc", "trailing junk after numeric literal"),
    ("0x", "invalid hexadecimal integer"),
    ("$1a", "trailing junk after parameter"),
  ] {
    let error = Lexer::new(src).next_token().unwrap_err();
    assert_eq!(error.kind, ErrorKind::BadNumber);
    assert!(error.message.contains(message), "{}", error.message);
  }
}

#[test]
fn for_is_a_keyword_inside_substring() {
  let token_li = lex("substring('a' for 3)");
  assert!(token_li.iter().any(|token| matches!(
    &token.kind,
    TokenKind::Keyword { text: "for", info } if info.category == KeywordCategory::Reserved
  )));
}
