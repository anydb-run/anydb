use std::borrow::Cow;

use pg_sql_lex::{
  Error, KeywordCategory, Lexer, NumKind, StrKind, TokenKind, lookup, strip_sql_comments,
};

fn main() -> Result<(), Error> {
  // Comment stripping borrows unchanged SQL without allocation.
  let plain = strip_sql_comments("SELECT 1");
  assert!(matches!(plain, Cow::Borrowed("SELECT 1")));

  let stripped = strip_sql_comments("SELECT /* outer /* inner */ */ 42 -- trailing\nFROM tbl");
  assert_eq!(stripped.as_ref(), "SELECT   42 \nFROM tbl");

  // Single-pass PostgreSQL lexical scanning.
  let sql = r#"SeLeCt "Col", 0xFF_FF, E'hi\n', $1, :name FROM t"#;
  let mut lexer = Lexer::new(sql);
  let mut kinds = Vec::new();
  loop {
    let tok = lexer.next_token()?;
    let done = matches!(tok.kind, TokenKind::Eof);
    kinds.push(tok);
    if done {
      break;
    }
  }

  assert!(matches!(
    &kinds[0].kind,
    TokenKind::Keyword { text: "select", info } if info.category == KeywordCategory::Reserved
  ));
  assert!(matches!(
    &kinds[1].kind,
    TokenKind::Ident { name, quoted: true } if name.as_str() == "Col"
  ));
  assert!(matches!(
    &kinds[3].kind,
    TokenKind::Number {
      text: "0xFF_FF",
      kind: NumKind::Hex
    }
  ));
  assert!(matches!(
    &kinds[5].kind,
    TokenKind::String { value, kind: StrKind::Escape } if value.as_str() == "hi\n"
  ));
  assert!(matches!(kinds[7].kind, TokenKind::Param(1)));
  assert!(matches!(
    &kinds[9].kind,
    TokenKind::NamedParam(name) if name.as_str() == "name"
  ));

  // Direct compile-time keyword lookup.
  let found = lookup("select");
  assert!(found.is_some_and(|(word, info)| word == "select" && !info.is_col_id()));

  println!("tokens={} stripped={:?}", kinds.len(), stripped.as_ref());
  Ok(())
}
