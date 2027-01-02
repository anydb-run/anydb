//! Pure-constant `IN (...)` and `NOT IN (...)` list folding for plan-cache keys.

use anydb_spi_type::SqlType;
use pg_sql_lex::{Lexer, NumKind, StrKind, TokenKind, word};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InItemKind {
  Int,
  Float,
  Text,
}

/// Folded `[NOT] IN (...)` list ready to emit as `= ANY($n)` or `<> ALL($n)`.
pub(super) struct InListFold {
  pub(super) negated: bool,
  pub(super) array_ty: SqlType,
  pub(super) array_text: String,
  pub(super) close_end: usize,
}

/// Attempts to fold a homogeneous pure-constant `[NOT] IN (...)` list into
/// `= ANY($n)` or `<> ALL($n)`.
pub(super) fn try_fold_in_list(sql: &str, kw_text: &str, kw_end: usize) -> Option<InListFold> {
  let (negated, in_end) = if kw_text == word::IN {
    (false, kw_end)
  } else if kw_text == word::NOT {
    let mut look = Lexer::at(sql, kw_end);
    let next = look.next_token().ok()?;
    let TokenKind::Keyword { text, .. } = next.kind else {
      return None;
    };
    if text != word::IN {
      return None;
    }
    (true, next.span.1 as usize)
  } else {
    return None;
  };
  let mut look = Lexer::at(sql, in_end);
  let open = look.next_token().ok()?;
  if !matches!(open.kind, TokenKind::LParen) {
    return None;
  }
  let mut array_text = String::from("{");
  let list_kind = scan_in_item(sql, &mut look, &mut array_text)?;
  let close_end = loop {
    let sep = look.next_token().ok()?;
    match sep.kind {
      TokenKind::RParen => break sep.span.1 as usize,
      TokenKind::Comma => {
        array_text.push(',');
        let item_kind = scan_in_item(sql, &mut look, &mut array_text)?;
        if item_kind != list_kind {
          return None;
        }
      }
      _ => return None,
    }
  };
  array_text.push('}');
  let array_ty = match list_kind {
    InItemKind::Int => SqlType::Int8Array,
    InItemKind::Float => SqlType::Float8Array,
    InItemKind::Text => SqlType::TextArray,
  };
  Some(InListFold {
    negated,
    array_ty,
    array_text,
    close_end,
  })
}

fn fits_i64(negative: bool, text: &str) -> bool {
  text.parse::<i64>().is_ok() || (negative && text.trim_start_matches('0') == "9223372036854775808")
}

/// Scans one pure literal item (`[+|-]? number` or plain string) inside an `IN` list.
fn scan_in_item(sql: &str, look: &mut Lexer<'_>, out: &mut String) -> Option<InItemKind> {
  let token = look.next_token().ok()?;
  match token.kind {
    TokenKind::Plus | TokenKind::Minus => {
      let negative = matches!(token.kind, TokenKind::Minus);
      let num_tok = look.next_token().ok()?;
      let TokenKind::Number { text, kind } = num_tok.kind else {
        return None;
      };
      let item_kind = match kind {
        NumKind::Int if !text.contains('_') && fits_i64(negative, text) => InItemKind::Int,
        NumKind::Float if !text.contains('_') => InItemKind::Float,
        _ => return None,
      };
      if negative {
        out.push('-');
      }
      out.push_str(text);
      Some(item_kind)
    }
    TokenKind::Number { text, kind } => {
      let item_kind = match kind {
        NumKind::Int if !text.contains('_') && fits_i64(false, text) => InItemKind::Int,
        NumKind::Float if !text.contains('_') => InItemKind::Float,
        _ => return None,
      };
      out.push_str(text);
      Some(item_kind)
    }
    TokenKind::String { value, kind } => {
      let start = token.span.0 as usize;
      let end = token.span.1 as usize;
      if sql[start..end].starts_with('$') || !matches!(kind, StrKind::Standard | StrKind::Escape) {
        return None;
      }
      push_pg_array_text_elem(value.as_str(), out);
      Some(InItemKind::Text)
    }
    _ => None,
  }
}

/// Appends one string element in PostgreSQL `{...}` array literal syntax.
fn push_pg_array_text_elem(elem: &str, out: &mut String) {
  let needs_quote = elem.is_empty()
    || elem.eq_ignore_ascii_case("NULL")
    || elem
      .bytes()
      .any(|b| matches!(b, b'{' | b'}' | b',' | b'"' | b'\\') || b.is_ascii_whitespace());
  if !needs_quote {
    out.push_str(elem);
    return;
  }
  out.push('"');
  for ch in elem.chars() {
    if ch == '"' || ch == '\\' {
      out.push('\\');
    }
    out.push(ch);
  }
  out.push('"');
}
