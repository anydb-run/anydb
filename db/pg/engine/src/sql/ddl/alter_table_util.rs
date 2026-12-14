//! Column definition helpers shared by `ALTER TABLE` actions.

use super::prelude::*;

pub(super) fn apply_column_constraint_li(
  arena: &AstArena<'_>,
  constraint_li: NodeList,
  sql: &str,
  meta: &mut ColumnMeta,
) {
  for constraint_id in arena.list_slice(constraint_li) {
    let Node::Constraint { node, .. } = arena.node(*constraint_id) else {
      continue;
    };
    match node {
      Constraint::NotNull => meta.not_null = true,
      Constraint::Null => meta.not_null = false,
      Constraint::Default(expr) => {
        let default_sql = arena.expr(*expr).span().slice(sql);
        meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
      }
      Constraint::Generated { expr, stored } => {
        meta.attgenerated = match stored {
          Some(false) => GeneratedKind::Virtual,
          _ => GeneratedKind::Stored,
        };
        let gen_sql = arena.expr(*expr).span().slice(sql);
        meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(gen_sql)));
      }
      _ => {}
    }
  }
}

/// Finds `keyword` case-insensitively at an ASCII token boundary.
///
/// The keyword must be preceded by ASCII whitespace (or the start of the text)
/// and followed by ASCII whitespace, the end of the text, or an opening
/// parenthesis when `open_paren` is set. Matching is confined to ASCII, so the
/// returned byte offset stays valid in the original text.
pub(super) fn find_kw_ci(text: &str, keyword: &str, open_paren: bool) -> Option<usize> {
  let bytes = text.as_bytes();
  let key = keyword.as_bytes();
  if key.is_empty() || bytes.len() < key.len() {
    return None;
  }
  for start in 0..=bytes.len() - key.len() {
    if !bytes[start..start + key.len()].eq_ignore_ascii_case(key) {
      continue;
    }
    let before_ok = start == 0 || bytes[start - 1].is_ascii_whitespace();
    let after_ok = match bytes.get(start + key.len()) {
      None => true,
      Some(byte) => byte.is_ascii_whitespace() || (open_paren && *byte == b'('),
    };
    if before_ok && after_ok {
      return Some(start);
    }
  }
  None
}
