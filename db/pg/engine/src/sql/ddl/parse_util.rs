//! AST name, option and column-type parsing helpers.

use super::{context::node_list_part_li, prelude::*};

pub(super) fn node_list_name(arena: &AstArena<'_>, node_li: NodeList) -> PgResult<String> {
  let mut name = None;
  for id in arena.list_slice(node_li) {
    if let Some(part) = node_name(arena, *id) {
      name = Some(part);
    }
  }
  name
    .filter(|n| !n.is_empty())
    .ok_or_else(|| pg_error(SQLSTATE_SYNTAX_ERROR, "missing object name"))
}

pub(super) fn node_name(arena: &AstArena<'_>, id: NodeId) -> Option<String> {
  match arena.node(id) {
    Node::Ident(ident) => Some(ident.name.as_str().to_owned()),
    Node::Name { part_li, .. } => {
      let mut name = None;
      for part in arena.list_slice(*part_li) {
        if let Node::Ident(ident) = arena.node(*part) {
          name = Some(ident.name.as_str().to_owned());
        }
      }
      name
    }
    _ => None,
  }
}

pub(super) fn collect_ident_list(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .filter_map(|id| node_name(arena, *id))
    .collect()
}

pub(super) fn option_bool(value: Option<&StmtOptionValue<'_>>) -> Option<bool> {
  match value {
    None => Some(true),
    Some(StmtOptionValue::Literal(Literal::Bool(flag))) => Some(*flag),
    Some(StmtOptionValue::Literal(Literal::String { value, .. })) => {
      parse_opt_bool_str(value.as_str())
    }
    Some(StmtOptionValue::Name(ident)) => parse_opt_bool_str(ident.as_str()),
    _ => None,
  }
}

pub(super) fn parse_opt_bool_str(raw: &str) -> Option<bool> {
  if raw.eq_ignore_ascii_case("true")
    || raw.eq_ignore_ascii_case("t")
    || raw.eq_ignore_ascii_case("on")
    || raw == "1"
  {
    Some(true)
  } else if raw.eq_ignore_ascii_case("false")
    || raw.eq_ignore_ascii_case("f")
    || raw.eq_ignore_ascii_case("off")
    || raw == "0"
  {
    Some(false)
  } else {
    None
  }
}

pub(super) fn apply_subscription_opt(
  arena: &AstArena<'_>,
  option_li: NodeList,
  entry: &mut SubscriptionEntry,
) {
  for &id in arena.list_slice(option_li) {
    let Node::Option(opt) = arena.node(id) else {
      continue;
    };
    let val_ref = opt.value.as_ref();
    match opt.name.as_str().to_ascii_lowercase().as_str() {
      "enabled" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.enabled = flag;
        }
      }
      "binary" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.binary = flag;
        }
      }
      "copy_data" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.copy_data = flag;
        }
      }
      "create_slot" => {
        if let Some(flag) = option_bool(val_ref) {
          entry.create_slot = flag;
        }
      }
      "slot_name" => match val_ref {
        Some(StmtOptionValue::Literal(Literal::String { value, .. })) => {
          if !value.as_str().is_empty() {
            entry.slot_name = value.as_str().to_owned();
          }
        }
        Some(StmtOptionValue::Name(ident)) => {
          entry.slot_name = ident.as_str().to_owned();
        }
        _ => {}
      },
      _ => {}
    }
  }
}

pub(super) fn collect_pub_table_name_li(arena: &AstArena<'_>, list: NodeList) -> Vec<String> {
  let mut out = Vec::new();
  for &id in arena.list_slice(list) {
    match arena.node(id) {
      Node::PublicationTable(pt) => {
        // Keep the schema qualifier so the publisher can answer the
        // subscriber's relation list with `nspname.relname`.
        let part_li = node_list_part_li(arena, pt.table);
        if !part_li.is_empty() {
          out.push(part_li.join("."));
        }
      }
      Node::Ident(ident) => out.push(ident.as_str().to_owned()),
      Node::Name { .. } => {
        if let Some(n) = node_name(arena, id) {
          out.push(n);
        }
      }
      _ => {}
    }
  }
  out
}

pub(super) fn extract_add_col_type<'a>(lower: &'a str, col_name: &str) -> &'a str {
  let mut rest = lower.trim_start();
  if let Some(after_add) = rest.strip_prefix("add")
    && after_add.starts_with(char::is_whitespace)
  {
    rest = after_add.trim_start();
  }
  if let Some(after_col) = rest.strip_prefix("column")
    && after_col.starts_with(char::is_whitespace)
  {
    rest = after_col.trim_start();
  }
  let col_lower = col_name.to_ascii_lowercase();
  if let Some(after_name) = rest.strip_prefix(&col_lower)
    && after_name.starts_with(char::is_whitespace)
  {
    rest = after_name.trim_start();
  } else if let Some(after_quoted) = rest
    .strip_prefix(&format!("\"{col_lower}\""))
    .filter(|tail| tail.starts_with(char::is_whitespace))
  {
    rest = after_quoted.trim_start();
  }
  let mut end = rest.len();
  for kw in [
    " not ",
    " null",
    " default ",
    " primary ",
    " unique",
    " check",
    " references ",
    " generated ",
    " constraint ",
  ] {
    if let Some(idx) = rest.find(kw) {
      end = end.min(idx);
    }
  }
  rest[..end].trim()
}

/// Resolved column type: base type, array element type and serial flag.
pub(super) type ColumnType = (SqlType, Option<SqlType>, bool);

pub(super) fn column_type(
  arena: &AstArena<'_>,
  type_name: &TypeName,
  plugin_reg: Option<&PluginRegistry>,
) -> PgResult<ColumnType> {
  if let Some(ty) = type_name.builtin {
    if type_name.array_dim > 0 {
      return Ok((SqlType::AnyArray, Some(ty), false));
    }
    return Ok((ty, None, false));
  }
  let raw_name = node_list_name(arena, type_name.name)
    .unwrap_or_default()
    .to_ascii_lowercase();
  let serial = raw_name.ends_with("serial");
  if serial {
    let ty = if raw_name.contains("bigserial") || raw_name.contains("serial8") {
      SqlType::Int8
    } else if raw_name.contains("smallserial") || raw_name.contains("serial2") {
      SqlType::Int2
    } else {
      SqlType::Int4
    };
    return Ok((ty, None, true));
  }
  let stripped = raw_name
    .strip_prefix("public.")
    .or_else(|| raw_name.strip_prefix("pg_catalog."))
    .unwrap_or(&raw_name)
    .trim_matches('"');
  if let Some(reg) = plugin_reg
    && let Some(pt) = reg.resolve_type(stripped)
  {
    if type_name.array_dim > 0 {
      return Ok((SqlType::AnyArray, Some(pt.base_ty), false));
    }
    return Ok((pt.base_ty, None, false));
  }
  let (ty, elem) = resolve_type_and_elem(&raw_name)?;
  if type_name.array_dim > 0 && elem.is_none() {
    return Ok((SqlType::AnyArray, Some(ty), false));
  }
  Ok((ty, elem, false))
}
