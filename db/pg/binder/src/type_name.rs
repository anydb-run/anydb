//! Rendered PostgreSQL type-name resolution.

use anydb_base::SqlType;
use anydb_pg_err::OidMap;

/// Resolves a rendered type name to a SQL type.
pub fn resolve_type_text(text: &str) -> Option<SqlType> {
  resolve_type(text)
}

fn resolve_type(text: &str) -> Option<SqlType> {
  resolve_type_and_elem(text).map(|(ty, elem)| elem.map_or(ty, SqlType::array_of))
}

/// Resolves a rendered type name to its scalar type and optional array element.
pub fn resolve_type_and_elem(text: &str) -> Option<(SqlType, Option<SqlType>)> {
  let trimmed = text.trim().trim_matches('"').to_ascii_lowercase();
  let stripped = trimmed
    .strip_prefix("public.")
    .or_else(|| trimmed.strip_prefix("pg_catalog."))
    .unwrap_or(&trimmed)
    .trim_matches('"');
  if let Some(base) = stripped.strip_suffix("[]") {
    let base_ty = resolve_scalar_type(base)?;
    return Some(match base_ty {
      SqlType::AclItem => (SqlType::Text, None),
      other => (SqlType::AnyArray, Some(other)),
    });
  }
  if let Some(elem_name) = stripped.strip_prefix('_')
    && let Some(elem_ty) = resolve_scalar_type(elem_name)
  {
    return Some((SqlType::AnyArray, Some(elem_ty)));
  }
  resolve_scalar_type(stripped).map(|ty| (ty, None))
}

fn resolve_scalar_type(text: &str) -> Option<SqlType> {
  OidMap::sql_type_from_name(text)
}
