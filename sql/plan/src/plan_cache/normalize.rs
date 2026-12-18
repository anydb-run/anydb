//! SQL text auto-parameterization for the non-prepared plan cache.

use anydb_base::SqlType;

/// SQL text with safe literals replaced by positional placeholders.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedSql {
  /// Statement text with every extracted literal replaced by `$n`.
  pub text: String,
  /// Type of each extracted placeholder in placeholder order.
  pub param_type_li: Vec<SqlType>,
  /// Value text of each extracted literal in placeholder order.
  ///
  /// Strings are unquoted and unescaped; numbers keep their canonical source
  /// spelling. A statement with existing placeholders leaves this list empty.
  pub param_text_li: Vec<String>,
}

/// Clause the lexer is currently inside, used to protect positional constants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Clause {
  /// Any clause outside `ORDER BY` and `GROUP BY`.
  Other,
  /// `ORDER BY`, where a bare integer is a position, not a value.
  OrderBy,
  /// `GROUP BY`, where a bare integer is a position, not a value.
  GroupBy,
}

/// Replaces safe literals with bind placeholders.
///
/// String literals and numeric literals become `$n`, while the integer
/// positions of `ORDER BY` and `GROUP BY` stay literal because binding them to
/// a parameter changes which column the query sorts or groups by. A statement
/// that already carries `$n` placeholders is returned unchanged, so a prepared
/// statement never mixes two numbering schemes.
pub fn normalize_sql(sql: &str) -> NormalizedSql {
  let bytes = sql.as_bytes();
  let mut out = String::with_capacity(sql.len());
  let mut param_type_li = Vec::new();
  let mut param_text_li = Vec::new();
  let mut clause = Clause::Other;
  let mut pending_clause: Option<Clause> = None;
  // Paren nesting depth and the depth a type modifier opened, if any.
  let mut paren_depth = 0usize;
  let mut modifier_depth: Option<usize> = None;
  let mut i = 0usize;
  while i < bytes.len() {
    let byte = bytes[i];
    if byte == b'$' {
      if bytes.get(i + 1).is_some_and(u8::is_ascii_digit) {
        // Existing placeholders make this already parameterized.
        return NormalizedSql {
          text: sql.to_owned(),
          param_type_li: Vec::new(),
          param_text_li: Vec::new(),
        };
      }
      if let Some(end) = dollar_quote_end(bytes, i) {
        out.push_str(&sql[i..end]);
        i = end;
        continue;
      }
      out.push('$');
      i += 1;
      continue;
    }
    if byte == b'\'' {
      let end = scan_string(bytes, i, false);
      out.push('$');
      push_param_number(&mut out, param_type_li.len() + 1);
      param_type_li.push(SqlType::Text);
      param_text_li.push(decode_string_literal(sql, bytes, i, end, false));
      i = end;
      continue;
    }
    if byte == b'"' {
      let end = scan_quoted(bytes, i, b'"');
      out.push_str(&sql[i..end]);
      i = end;
      continue;
    }
    if byte == b'-' && bytes.get(i + 1) == Some(&b'-') {
      let end = bytes[i..]
        .iter()
        .position(|byte| *byte == b'\n')
        .map_or(bytes.len(), |offset| i + offset);
      out.push_str(&sql[i..end]);
      i = end;
      continue;
    }
    if byte == b'/' && bytes.get(i + 1) == Some(&b'*') {
      let end = scan_block_comment(bytes, i);
      out.push_str(&sql[i..end]);
      i = end;
      continue;
    }
    if is_ident_start(byte) {
      let start = i;
      i += 1;
      while bytes.get(i).is_some_and(|byte| is_ident_body(*byte)) {
        i += 1;
      }
      let token = &sql[start..i];
      // One `E`/`e` directly before a quote opens an escape string and one
      // `N`/`n` a national string; the whole token parameterizes instead of
      // leaving a dangling prefix behind. A national string scans like a
      // plain string because its prefix never enables backslash escapes.
      let escape_prefix = matches!(token, "E" | "e");
      if (escape_prefix || matches!(token, "N" | "n")) && bytes.get(i) == Some(&b'\'') {
        let end = scan_string(bytes, i, escape_prefix);
        out.push('$');
        push_param_number(&mut out, param_type_li.len() + 1);
        param_type_li.push(SqlType::Text);
        param_text_li.push(decode_string_literal(sql, bytes, i, end, escape_prefix));
        i = end;
        continue;
      }
      let upper = token.to_ascii_uppercase();
      match upper.as_str() {
        "ORDER" => pending_clause = Some(Clause::OrderBy),
        "GROUP" => pending_clause = Some(Clause::GroupBy),
        "BY" => {
          if let Some(next) = pending_clause.take() {
            clause = next;
          } else {
            clause = Clause::Other;
          }
        }
        "SELECT" | "FROM" | "WHERE" | "HAVING" | "LIMIT" | "OFFSET" | "UNION" | "INTERSECT"
        | "EXCEPT" | "RETURNING" | "VALUES" | "SET" => {
          clause = Clause::Other;
          pending_clause = None;
        }
        _ => {}
      }
      // A type name followed by parens opens a modifier scope whose bare
      // integers stay literal, so `VARCHAR(64)` never becomes `VARCHAR($1)`.
      if is_modifier_type(&upper) && next_significant(bytes, i) == Some(b'(') {
        modifier_depth = Some(paren_depth + 1);
      }
      out.push_str(token);
      continue;
    }
    if byte.is_ascii_digit() && numeric_literal_start(bytes, i) {
      let (ty, end) = scan_number(bytes, i);
      // Bare integers stay literal as clause positions or type modifiers.
      let keep = ty == SqlType::Int8
        && (matches!(clause, Clause::OrderBy | Clause::GroupBy)
          || modifier_depth == Some(paren_depth));
      if keep {
        out.push_str(&sql[i..end]);
      } else {
        out.push('$');
        push_param_number(&mut out, param_type_li.len() + 1);
        param_type_li.push(ty);
        param_text_li.push(sql[i..end].to_owned());
      }
      i = end;
      continue;
    }
    if byte == b'(' {
      paren_depth += 1;
      out.push('(');
      i += 1;
      continue;
    }
    if byte == b')' {
      if modifier_depth == Some(paren_depth) {
        modifier_depth = None;
      }
      paren_depth = paren_depth.saturating_sub(1);
      out.push(')');
      i += 1;
      continue;
    }
    let mut chars = sql[i..].chars();
    match chars.next() {
      Some(ch) => {
        out.push(ch);
        i += ch.len_utf8();
      }
      None => break,
    }
  }
  NormalizedSql {
    text: out,
    param_type_li,
    param_text_li,
  }
}

/// Decodes one single-quoted string literal between `start` and `end`.
///
/// The returned value is the literal body without its surrounding quotes and
/// with doubled quotes (and backslash escapes for `E'...'`) resolved.
fn decode_string_literal(
  sql: &str,
  bytes: &[u8],
  start: usize,
  end: usize,
  backslash: bool,
) -> String {
  let body_end = if end > start + 1 && bytes.get(end - 1) == Some(&b'\'') {
    end - 1
  } else {
    end
  };
  let mut out = String::with_capacity(body_end.saturating_sub(start + 1));
  let mut i = start + 1;
  while i < body_end {
    if backslash && bytes[i] == b'\\' && i + 1 < body_end {
      let next = bytes[i + 1];
      match next {
        b'n' => out.push('\n'),
        b'r' => out.push('\r'),
        b't' => out.push('\t'),
        b'b' => out.push('\u{0008}'),
        b'f' => out.push('\u{000c}'),
        b'\\' => out.push('\\'),
        b'\'' => out.push('\''),
        b'"' => out.push('"'),
        other => out.push(other as char),
      }
      i += 2;
      continue;
    }
    if bytes[i] == b'\'' && i + 1 < body_end && bytes[i + 1] == b'\'' {
      out.push('\'');
      i += 2;
      continue;
    }
    let ch = sql[i..].chars().next().unwrap_or('\0');
    out.push(ch);
    i += ch.len_utf8();
  }
  out
}

/// Appends `n` as the digits of a placeholder.
fn push_param_number(out: &mut String, n: usize) {
  out.push_str(n.to_string().as_str());
}

/// Whether `byte` can start an unquoted identifier.
fn is_ident_start(byte: u8) -> bool {
  byte.is_ascii_alphabetic() || byte == b'_'
}

/// Whether `byte` can continue an unquoted identifier.
fn is_ident_body(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

/// Whether a digit starts a numeric literal rather than continuing an alias.
fn numeric_literal_start(bytes: &[u8], index: usize) -> bool {
  let previous = index.checked_sub(1).and_then(|prior| bytes.get(prior));
  !previous.is_some_and(|byte| is_ident_body(*byte) || *byte == b'.')
}

/// Scans a numeric literal and infers its bind type.
fn scan_number(bytes: &[u8], start: usize) -> (SqlType, usize) {
  let mut i = start;
  let mut float = false;
  while let Some(byte) = bytes.get(i) {
    match byte {
      b'0'..=b'9' => i += 1,
      b'.' if bytes.get(i + 1).is_some_and(u8::is_ascii_digit) => {
        float = true;
        i += 1;
      }
      b'e' | b'E' => {
        let mut next = i + 1;
        if bytes
          .get(next)
          .is_some_and(|byte| matches!(byte, b'+' | b'-'))
        {
          next += 1;
        }
        if bytes.get(next).is_some_and(u8::is_ascii_digit) {
          float = true;
          i = next;
        } else {
          break;
        }
      }
      _ => break,
    }
  }
  (
    if float {
      SqlType::Float8
    } else {
      SqlType::Int8
    },
    i,
  )
}

/// First significant byte at or after `index`, skipping comments.
///
/// A comment hides the byte a type-modifier lookahead looks for, so
/// `VARCHAR /*c*/ (64)` opens the modifier scope exactly like `VARCHAR (64)`.
fn next_significant(bytes: &[u8], index: usize) -> Option<u8> {
  let mut i = index;
  while i < bytes.len() {
    let byte = bytes[i];
    if byte == b'/' && bytes.get(i + 1) == Some(&b'*') {
      i = scan_block_comment(bytes, i);
    } else if byte == b'-' && bytes.get(i + 1) == Some(&b'-') {
      let offset = bytes[i..].iter().position(|byte| *byte == b'\n');
      i = offset.map_or(bytes.len(), |offset| i + offset);
    } else if byte.is_ascii_whitespace() {
      i += 1;
    } else {
      return Some(byte);
    }
  }
  None
}

/// Whether `upper` names a type whose parenthesized modifier stays literal.
fn is_modifier_type(upper: &str) -> bool {
  matches!(
    upper,
    "BIT"
      | "VARBIT"
      | "VARYING"
      | "BPCHAR"
      | "CHAR"
      | "CHARACTER"
      | "VARCHAR"
      | "BINARY"
      | "VARBINARY"
      | "FLOAT"
      | "DOUBLE"
      | "TINYINT"
      | "SMALLINT"
      | "MEDIUMINT"
      | "INT"
      | "INTEGER"
      | "BIGINT"
      | "NUMERIC"
      | "DEC"
      | "DECIMAL"
      | "TIME"
      | "TIMETZ"
      | "TIMESTAMP"
      | "TIMESTAMPTZ"
      | "DATETIME"
      | "INTERVAL"
  )
}

/// Scans a single-quoted string, honouring doubled quotes and `E''` escapes.
///
/// `backslash` is set only for a string whose `E`/`e` prefix the lexer kept,
/// so an identifier that merely ends in `E` never enables escapes.
fn scan_string(bytes: &[u8], start: usize, backslash: bool) -> usize {
  let mut i = start + 1;
  while let Some(byte) = bytes.get(i) {
    match byte {
      b'\\' if backslash => i += 2,
      b'\'' if bytes.get(i + 1) == Some(&b'\'') => i += 2,
      b'\'' => {
        i += 1;
        break;
      }
      _ => i += 1,
    }
  }
  i.min(bytes.len())
}

/// Scans a quoted identifier and returns the exclusive end offset.
fn scan_quoted(bytes: &[u8], start: usize, quote: u8) -> usize {
  let mut i = start + 1;
  while let Some(byte) = bytes.get(i) {
    if *byte == quote {
      if bytes.get(i + 1) == Some(&quote) {
        i += 2;
      } else {
        return i + 1;
      }
    } else {
      i += 1;
    }
  }
  bytes.len()
}

/// Scans a `/* ... */` comment, including nested comments.
fn scan_block_comment(bytes: &[u8], start: usize) -> usize {
  let mut depth = 1usize;
  let mut i = start + 2;
  while let Some(byte) = bytes.get(i) {
    match (byte, bytes.get(i + 1)) {
      (b'/', Some(b'*')) => {
        depth += 1;
        i += 2;
      }
      (b'*', Some(b'/')) => {
        depth = depth.saturating_sub(1);
        i += 2;
        if depth == 0 {
          return i;
        }
      }
      _ => i += 1,
    }
  }
  bytes.len()
}

/// Returns the end of a `$tag$ ... $tag$` string when one starts at `start`.
///
/// A tag with no closing counterpart still consumes the whole tail, so an
/// unterminated dollar quote never degrades into per-character output.
fn dollar_quote_end(bytes: &[u8], start: usize) -> Option<usize> {
  let mut tag_end = start + 1;
  while let Some(byte) = bytes.get(tag_end) {
    if *byte == b'$' {
      break;
    }
    if !is_ident_body(*byte) {
      return None;
    }
    tag_end += 1;
  }
  if bytes.get(tag_end) != Some(&b'$') {
    return None;
  }
  let tag = bytes.get(start..=tag_end)?;
  let mut i = tag_end + 1;
  // Once fewer bytes than the tag remain, no later offset can close the
  // string either, so the tail is body and the loop falls through.
  while i + tag.len() <= bytes.len() {
    if bytes[i] == b'$' && &bytes[i..i + tag.len()] == tag {
      return Some(i + tag.len());
    }
    i += 1;
  }
  Some(bytes.len())
}
