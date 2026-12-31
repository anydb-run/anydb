//! Lexical edge cases from PostgreSQL `scan.l` and error SQLSTATE mapping.

use pg_sql_lex::{
  Error, ErrorKind, KeywordCategory, Lexer, NumKind, SQLSTATE_INVALID_ESCAPE_SEQUENCE,
  SQLSTATE_STATEMENT_TOO_COMPLEX, SQLSTATE_SYNTAX_ERROR, Span, StrKind, Tag, Token, TokenKind,
  keyword_lookup, lookup, word,
};

fn lex(src: &str) -> Vec<Token<'_>> {
  let mut lexer = Lexer::new(src);
  let mut token_li = Vec::new();
  loop {
    let token = match lexer.next_token() {
      Ok(token) => token,
      Err(err) => panic!("unexpected lexer error on {src:?}: {err}"),
    };
    let end = matches!(token.kind, TokenKind::Eof);
    token_li.push(token);
    if end {
      return token_li;
    }
  }
}

fn lex_err(src: &str) -> Error {
  let mut lexer = Lexer::new(src);
  loop {
    match lexer.next_token() {
      Ok(token) if matches!(token.kind, TokenKind::Eof) => {
        panic!("expected lexer error on {src:?}, reached EOF")
      }
      Ok(_) => {}
      Err(err) => return err,
    }
  }
}

#[test]
fn keywords_and_identifiers_fold_ascii() {
  let token_li = lex("SeLeCt AbC \"AbC\"");
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::Keyword {
      text: "select",
      info
    } if info.category == KeywordCategory::Reserved
  ));
  let TokenKind::Ident { name, quoted } = &token_li[1].kind else {
    panic!("expected folded identifier");
  };
  assert_eq!(name.as_str(), "abc");
  assert!(!quoted);
  let TokenKind::Ident { name, quoted } = &token_li[2].kind else {
    panic!("expected quoted identifier");
  };
  assert_eq!(name.as_str(), "AbC");
  assert!(quoted);
}

#[test]
fn numeric_forms_and_separators() {
  let token_li = lex("0xFF_FF 1_000_000 0o7_7 0b1010 1.5e-3 .5 1..2 1. 1.5_6");
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::Number {
      text: "0xFF_FF",
      kind: NumKind::Hex
    }
  ));
  assert!(matches!(
    &token_li[1].kind,
    TokenKind::Number {
      text: "1_000_000",
      kind: NumKind::Int
    }
  ));
  assert!(matches!(
    &token_li[2].kind,
    TokenKind::Number {
      kind: NumKind::Oct,
      ..
    }
  ));
  assert!(matches!(
    &token_li[3].kind,
    TokenKind::Number {
      kind: NumKind::Bin,
      ..
    }
  ));
  assert!(matches!(
    &token_li[4].kind,
    TokenKind::Number {
      kind: NumKind::Float,
      ..
    }
  ));
  assert!(matches!(
    &token_li[5].kind,
    TokenKind::Number {
      kind: NumKind::Float,
      ..
    }
  ));
  assert!(matches!(
    token_li[6].kind,
    TokenKind::Number { text: "1", .. }
  ));
  assert!(matches!(token_li[7].kind, TokenKind::DotDot));
  assert!(matches!(
    token_li[8].kind,
    TokenKind::Number { text: "2", .. }
  ));
  assert!(matches!(
    token_li[9].kind,
    TokenKind::Number {
      text: "1.",
      kind: NumKind::Float
    }
  ));
  assert!(matches!(
    token_li[10].kind,
    TokenKind::Number {
      text: "1.5_6",
      kind: NumKind::Float
    }
  ));
}

#[test]
fn strings_and_escapes() {
  let token_li =
    lex(r#"'it''s' E'a\nb' E'plain' E'a''b' $$raw $x$ text$$ $tag$body$tag$ U&'\0041'"#);
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::String {
      value,
      kind: StrKind::Standard
    } if value.as_str() == "it's"
  ));
  assert!(matches!(
    &token_li[1].kind,
    TokenKind::String {
      value,
      kind: StrKind::Escape
    } if value.as_str() == "a\nb"
  ));
  assert!(matches!(
    &token_li[2].kind,
    TokenKind::String {
      value,
      kind: StrKind::Escape
    } if value.as_str() == "plain"
  ));
  assert!(matches!(
    &token_li[3].kind,
    TokenKind::String {
      value,
      kind: StrKind::Escape
    } if value.as_str() == "a'b"
  ));
  assert!(matches!(
    &token_li[4].kind,
    TokenKind::String { value, .. } if value.as_str() == "raw $x$ text"
  ));
  assert!(matches!(
    &token_li[5].kind,
    TokenKind::String { value, .. } if value.as_str() == "body"
  ));
  assert!(matches!(
    &token_li[6].kind,
    TokenKind::String {
      value,
      kind: StrKind::Unicode
    } if value.as_str() == "A"
  ));
}

#[test]
fn named_parameters_avoid_casts_and_slices() {
  let token_li = lex(":name :: u64 a[lo:hi] :2");
  let tag_li: Vec<Tag> = token_li.iter().map(|token| token.tag()).collect();
  assert_eq!(
    tag_li,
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
  assert!(matches!(&token_li[0].kind, TokenKind::NamedParam(name) if name.as_str() == "name"));
}

#[test]
fn quoted_named_parameters_decode_escapes_and_reject_empty() {
  let token_li = lex(r#":'name' :"other" :'a''b' :"a""b""#);
  assert!(matches!(&token_li[0].kind, TokenKind::NamedParam(name) if name.as_str() == "name"));
  assert!(matches!(&token_li[1].kind, TokenKind::NamedParam(name) if name.as_str() == "other"));
  assert!(matches!(&token_li[2].kind, TokenKind::NamedParam(name) if name.as_str() == "a'b"));
  assert!(matches!(&token_li[3].kind, TokenKind::NamedParam(name) if name.as_str() == "a\"b"));

  for empty in [r#":"""#, ":''"] {
    let error = lex_err(empty);
    assert_eq!(error.kind, ErrorKind::Syntax);
    assert_eq!(error.sqlstate(), SQLSTATE_SYNTAX_ERROR);
  }
}

#[test]
fn comments_nest_and_operators_stop_before_them() {
  let token_li = lex("a /* x /* y */ z */ +-- rest\nb +/*c*/d");
  let tag_li: Vec<Tag> = token_li.iter().map(|token| token.tag()).collect();
  assert_eq!(
    tag_li,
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
  let error = lex_err("SELECT 'x");
  assert_eq!(error.kind, ErrorKind::Unterminated);
  assert_eq!((error.line, error.column), (1, 8));
  assert_eq!(error.sqlstate(), SQLSTATE_SYNTAX_ERROR);
  assert!(error.message.contains("unterminated quoted string"));

  let error = lex_err("SELECT 1 /*");
  assert_eq!(error.kind, ErrorKind::Unterminated);
  assert_eq!((error.line, error.column), (1, 10));
  assert_eq!(error.sqlstate(), SQLSTATE_SYNTAX_ERROR);
  assert!(error.message.contains("unterminated /* comment"));
}

#[test]
fn line_col_handles_cr_lf_and_crlf() {
  for sql in ["SELECT\n'x", "SELECT\r'x", "SELECT\r\n'x"] {
    let error = lex_err(sql);
    assert_eq!((error.line, error.column), (2, 1), "sql={sql:?}");
  }
}

#[test]
fn unicode_escapes_reject_nul_and_invalid_and_decode_surrogates() {
  let token_li = lex(r#"E'\uD83D\uDE00' U&'a\\b' U&'hi\0020世界' U&'\D83D\DE00' U&"\D83D\DE00""#);
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::String { value, .. } if value.as_str() == "\u{1f600}"
  ));
  assert!(matches!(
    &token_li[1].kind,
    TokenKind::String { value, .. } if value.as_str() == "a\\b"
  ));
  assert!(matches!(
    &token_li[2].kind,
    TokenKind::String { value, kind: StrKind::Unicode } if value.as_str() == "hi 世界"
  ));
  assert!(matches!(
    &token_li[3].kind,
    TokenKind::String { value, kind: StrKind::Unicode } if value.as_str() == "\u{1f600}"
  ));
  assert!(matches!(
    &token_li[4].kind,
    TokenKind::Ident { name, quoted: true } if name.as_str() == "\u{1f600}"
  ));

  for bad in [
    r#"U&'\0000'"#,
    r#"U&"\0000""#,
    r#"U&'\+000000'"#,
    r#"U&"\+000000""#,
    r#"U&'\z'"#,
    r#"U&"\z""#,
    r#"U&'\D800'"#,
    r#"U&'\DC00'"#,
    r#"U&"\D800""#,
    r#"U&'\D83D\0041'"#,
    r#"E'\uD800'"#,
  ] {
    let error = lex_err(bad);
    assert_eq!(error.kind, ErrorKind::BadEscape, "input={bad}");
    assert_eq!(error.sqlstate(), SQLSTATE_INVALID_ESCAPE_SEQUENCE);
  }

  let error = lex_err("$4294967296");
  assert!(error.message.contains("parameter number too large"));
}

#[test]
fn numeric_junk_and_invalid_underscores_are_rejected() {
  for (src, message) in [
    ("1abc", "trailing junk after numeric literal"),
    ("0x", "invalid hexadecimal integer"),
    ("$1a", "trailing junk after parameter"),
    ("1._2", "trailing junk after numeric literal"),
    ("0x_", "invalid hexadecimal integer"),
    ("0x__1", "invalid hexadecimal integer"),
    ("0o_8", "invalid octal integer"),
    ("0o__1", "invalid octal integer"),
    ("0b_2", "invalid binary integer"),
    ("0b__1", "invalid binary integer"),
    ("0b_1_", "trailing junk after numeric literal"),
    ("1_", "trailing junk after numeric literal"),
    ("1__2", "trailing junk after numeric literal"),
    ("0x1__2", "trailing junk after numeric literal"),
    ("1.5e_1", "trailing junk after numeric literal"),
  ] {
    let error = lex_err(src);
    assert_eq!(error.kind, ErrorKind::BadNumber, "input={src}");
    assert_eq!(error.sqlstate(), SQLSTATE_SYNTAX_ERROR);
    assert!(
      error.message.contains(message),
      "{}: {}",
      src,
      error.message
    );
  }
}

#[test]
fn escape_and_dollar_scans_stay_linear_on_adversarial_inputs() {
  let mut many = "E'abc' ".repeat(10_000);
  many.push_str(r"E'x\ny'");
  let token_li = lex(&many);
  assert_eq!(token_li.len(), 10_002);
  assert!(matches!(
    &token_li[10_000].kind,
    TokenKind::String { value, kind: StrKind::Escape } if value.as_str() == "x\ny"
  ));

  let tag = format!("${}$", "a".repeat(200));
  let near_miss = format!("${}b", "a".repeat(199));
  let body = near_miss.repeat(200);
  let dollar_sql = format!("{tag}{body}{tag}");
  let token_li = lex(&dollar_sql);
  assert!(matches!(
    &token_li[0].kind,
    TokenKind::String { value, .. } if value.as_str() == body
  ));
}

#[test]
fn oversized_ident_folds_on_stack_to_max_len() {
  let long_ident = format!("A{}", "b".repeat(100_000));
  let token_li = lex(&long_ident);
  let TokenKind::Ident { name, quoted } = &token_li[0].kind else {
    panic!("expected identifier");
  };
  assert!(!quoted);
  assert_eq!(name.len(), 63);
  assert!(name.as_str().starts_with("abbb"));
}

#[test]
fn for_is_a_keyword_inside_substring() {
  let token_li = lex("substring('a' for 3)");
  assert!(token_li.iter().any(|token| matches!(
    &token.kind,
    TokenKind::Keyword { text: "for", info } if info.category == KeywordCategory::Reserved
  )));
}

#[test]
fn rewind_state_checked_constructors_and_sqlstate_codes() {
  let src = "a[:hi]";
  let Ok(mut lexer) = Lexer::checked_new(src) else {
    panic!("expected valid lexer");
  };
  let Ok(first) = lexer.next_token() else {
    panic!("expected first token");
  };
  assert_eq!(first.span, Span::new(0, 1));
  let Ok(lbracket) = lexer.next_token() else {
    panic!("expected '['");
  };
  assert_eq!(lbracket.tag(), Tag::LBracket);
  let (named_ok, depth) = lexer.state();
  assert!(named_ok);
  assert_eq!(depth, 1);
  let pos = lexer.position();

  let Ok(mut rewound) = Lexer::checked_at(src, pos) else {
    panic!("expected valid rewound lexer");
  };
  rewound.restore_state(named_ok, depth);
  let Ok(colon) = rewound.next_token() else {
    panic!("expected ':' inside brackets");
  };
  assert_eq!(colon.tag(), Tag::Colon);
  let Ok(hi) = rewound.next_token() else {
    panic!("expected identifier after ':'");
  };
  assert_eq!(hi.tag(), Tag::Ident);

  assert!(matches!(
    Lexer::checked_at("ä", 1),
    Err(err) if err.kind == ErrorKind::Syntax
  ));

  assert_eq!(
    Error::depth(src, 0).sqlstate(),
    SQLSTATE_STATEMENT_TOO_COMPLEX
  );
  assert_eq!(
    Error::too_large(src).sqlstate(),
    SQLSTATE_STATEMENT_TOO_COMPLEX
  );
  assert_eq!(lookup(word::SELECT), keyword_lookup("select"));
}

#[test]
fn radix_prefix_accepts_one_separator_before_a_digit() {
  for (raw, kind) in [
    ("0x_1", NumKind::Hex),
    ("0o_1", NumKind::Oct),
    ("0b_1", NumKind::Bin),
    ("0b_10_0101", NumKind::Bin),
    ("0X_FF_00", NumKind::Hex),
  ] {
    let token_li = lex(raw);
    assert_eq!(token_li.len(), 2);
    assert!(matches!(
      token_li[0].kind,
      TokenKind::Number { text, kind: actual } if text == raw && actual == kind
    ));
  }
}

#[test]
fn unicode_escape_clause_applies_before_decoding() {
  let tokens = lex(r#"U&' \' UESCAPE '!' U&"\" UESCAPE '!'"#);
  assert!(matches!(&tokens[0].kind, TokenKind::String { value, .. } if value.as_str() == " \\"));
  assert!(
    matches!(&tokens[1].kind, TokenKind::Ident { name, quoted: true } if name.as_str() == "\\")
  );
  let tokens = lex(
    r#"U&'!0041!!'''
    '!D83D!DE00' /* suffix */ uescape '!' U&"x*+000061" UESCAPE '*'"#,
  );
  assert!(
    matches!(&tokens[0].kind, TokenKind::String { value, .. } if value.as_str() == "A!'\u{1f600}")
  );
  assert!(
    matches!(&tokens[1].kind, TokenKind::Ident { name, quoted: true } if name.as_str() == "xa")
  );
  for bad in [
    "+", "'+'", "'a'", "'0'", "' '", "''", "'!!'", "'世'", "''''", "'\"'", "U&'!'",
  ] {
    assert_eq!(
      lex_err(&format!("U&'wrong' UESCAPE {bad}")).kind,
      ErrorKind::Syntax
    );
  }
  assert_eq!(lex_err("U&'!xyz' UESCAPE '!'").kind, ErrorKind::BadEscape);
}
