[![crates.io](https://img.shields.io/crates/v/pg_sql_lex.svg)](https://crates.io/crates/pg_sql_lex) [![docs.rs](https://img.shields.io/docsrs/pg_sql_lex)](https://docs.rs/pg_sql_lex) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# pg_sql_lex

PostgreSQL 19 single-pass lexical scanner, compile-time keyword table, and comment stripper.

- [Features](#features)
- [Usage](#usage)
- [API](#api)

## Features

- Single-pass, non-backtracking `Lexer` borrowing unescaped identifiers, numbers, operators, and string slices directly from the source text via `LocalHipStr`
- Allocation-free `strip_sql_comments` (`Cow::Borrowed` fast path) sharing PostgreSQL `--`, nested `/* ... */`, `'...'`, `E'...'`, `"..."`, and `$tag$` dollar-quoting rules
- PostgreSQL 19 `phf` keyword map classifying `Unreserved`, `ColName`, `TypeFuncName`, and `Reserved` spellings plus bare-label eligibility
- Standard PostgreSQL literals: `E'...'` backslash escapes (octal/hex UTF-8 byte coalescing and UTF-16 surrogates), `U&'...'` / `U&"..."` Unicode escapes, `B'...'` / `X'...'` bit strings, `$n` positional and `:name` named parameters
- Rewindable scanner context (`Lexer::state`, `Lexer::restore_state`, `Lexer::at`, `Lexer::checked_new`, `Lexer::checked_at`) and PostgreSQL-style diagnostics with 1-based line/column positions and SQLSTATE codes (`54001`, `22025`, `42601`)
- Pure safe Rust (`#![forbid(unsafe_code)]`) with stack-only ASCII keyword folding (`<= 63` bytes) and `O(N)` scanning across `E'...'`, `U&'...'`, and `$tag$` literals

## Usage

```rust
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
```

## API

- `strip_sql_comments(sql: &str) -> Cow<'_, str>`: strips `--` line comments and nested `/* ... */` block comments while preserving quoted literals and dollar-quoted bodies
- `Lexer<'a>`: single-pass scanner exposing `new`, `checked_new`, `at`, `checked_at`, `position`, `next_token`, `state`, and `restore_state`
- `Token<'a>`, `TokenKind<'a>`, `Tag`, `Span`, `NumKind`, `StrKind`: token stream, byte-offset spans, and payload-free lookahead tags
- `KeywordCategory`, `KeywordInfo`, `lookup` (`keyword_lookup`), `word`: PostgreSQL 19 keyword classification and canonical constants
- `Error`, `ErrorKind`, `Result`: line/column diagnostics and `sqlstate(&self) -> &'static str`
