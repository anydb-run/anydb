//! Comment stripping shared across wire front ends and SQL executors.

use std::borrow::Cow;

use pg_sql_lex::{ErrorKind, Lexer, TokenKind, strip_sql_comments};

#[test]
fn without_comments_borrows_the_input() {
  let sql = "SELECT 1";
  assert!(matches!(strip_sql_comments(sql), Cow::Borrowed(_)));
}

#[test]
fn line_and_nested_block_comments_are_removed() {
  assert_eq!(strip_sql_comments("a -- x\nb").as_ref(), "a \nb");
  assert_eq!(
    strip_sql_comments("-- comment\r\nSELECT 1").as_ref(),
    "\r\nSELECT 1"
  );
  assert_eq!(
    strip_sql_comments("a /* x /* y */ z */ b").as_ref(),
    "a   b"
  );

  let cr_sql = "-- comment\rDROP TABLE users;";
  assert_eq!(strip_sql_comments(cr_sql).as_ref(), "\rDROP TABLE users;");
  let mut lexer = Lexer::new(cr_sql);
  let mut words = Vec::new();
  loop {
    let Ok(tok) = lexer.next_token() else {
      panic!("unexpected lexer error");
    };
    match tok.kind {
      TokenKind::Keyword { text, .. } => words.push(text.to_owned()),
      TokenKind::Ident { name, .. } => words.push(name.as_str().to_owned()),
      TokenKind::Semicolon => words.push(";".to_owned()),
      TokenKind::Eof => break,
      other => panic!("unexpected token: {other:?}"),
    }
  }
  assert_eq!(words, ["drop", "table", "users", ";"]);
}

#[test]
fn quoted_and_dollar_bodies_are_preserved() {
  assert_eq!(strip_sql_comments("a '-- x' b").as_ref(), "a '-- x' b");
  assert_eq!(
    strip_sql_comments(r#"a "/* x */" b"#).as_ref(),
    r#"a "/* x */" b"#
  );
  assert_eq!(
    strip_sql_comments("$tag$ -- x /* y */ $tag$").as_ref(),
    "$tag$ -- x /* y */ $tag$"
  );
  assert_eq!(
    strip_sql_comments(r#"E'a\' -- kept' -- cut"#).as_ref(),
    r#"E'a\' -- kept' "#
  );
}

#[test]
fn dollar_tag_and_e_prefix_match_lexer_rules() {
  assert_eq!(
    strip_sql_comments("$1$ /* comment */ $2$").as_ref(),
    "$1$   $2$"
  );
  let mut param_lex = Lexer::new("$1$ /* comment */ $2$");
  assert!(matches!(
    param_lex.next_token(),
    Ok(tok) if matches!(tok.kind, TokenKind::Param(1))
  ));

  let non_ascii_tag = "$ä$ -- c\n SELECT 1; $ä$";
  assert_eq!(strip_sql_comments(non_ascii_tag).as_ref(), non_ascii_tag);
  let mut tag_lex = Lexer::new(non_ascii_tag);
  assert!(matches!(
    tag_lex.next_token(),
    Ok(tok) if matches!(&tok.kind, TokenKind::String { value, .. } if value.as_str() == " -- c\n SELECT 1; ")
  ));

  for sql in [r#"a$e'\''' /* c */"#, r#"äe'\''' /* c */"#] {
    let stripped = strip_sql_comments(sql);
    assert!(
      !stripped.contains("/* c */"),
      "comment leaked in {stripped}"
    );
    let mut lex = Lexer::new(sql);
    assert!(matches!(
      lex.next_token(),
      Ok(tok) if matches!(tok.kind, TokenKind::Ident { .. })
    ));
    assert!(matches!(
      lex.next_token(),
      Ok(tok) if matches!(&tok.kind, TokenKind::String { value, .. } if value.as_str() == r"\'")
    ));
    assert!(matches!(
      lex.next_token(),
      Ok(tok) if matches!(tok.kind, TokenKind::Eof)
    ));
  }

  for sql in [r#"a$e'\'' /* hidden */"#, r#"äe'\'' /* hidden */"#] {
    assert_eq!(strip_sql_comments(sql).as_ref(), sql);
    let mut lex = Lexer::new(sql);
    assert!(lex.next_token().is_ok());
    assert!(matches!(
      lex.next_token(),
      Err(err) if err.kind == ErrorKind::Unterminated
    ));
  }

  assert_eq!(
    strip_sql_comments("a$tag$ -- c\n 1").as_ref(),
    "a$tag$ \n 1"
  );
}

#[test]
fn non_ascii_comment_text_is_skipped_safely() {
  assert_eq!(strip_sql_comments("a -- 注释\nb").as_ref(), "a \nb");
  assert_eq!(strip_sql_comments("a /* 注释 */ b").as_ref(), "a   b");
}
