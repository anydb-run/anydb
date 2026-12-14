//! Free helpers shared by the MariaDB engine and its executors.

use std::borrow::Cow;

use anydb_base::IndexId;

use super::*;

/// Engine-wide `lower_case_table_names` default (`0` preserves case).
pub const MARIADB_LOWER_CASE_TABLE_NAMES: u8 = 0;

/// Normalizes a MariaDB database name using the engine default policy.
#[inline]
#[must_use]
pub fn normalize_db_name(name: &str) -> Cow<'_, str> {
  normalize_db_name_with_mode(name, MARIADB_LOWER_CASE_TABLE_NAMES)
}

/// Normalizes a MariaDB database name under an explicit `lower_case_table_names` mode.
///
/// Mode `0` preserves declared byte case; modes `1` and `2` fold ASCII
/// uppercase letters to lowercase for case-insensitive lookup and uniqueness.
#[inline]
#[must_use]
pub fn normalize_db_name_with_mode(name: &str, lower_case_table_names: u8) -> Cow<'_, str> {
  if lower_case_table_names == 0 {
    Cow::Borrowed(name)
  } else {
    Cow::Owned(name.to_ascii_lowercase())
  }
}

pub(super) fn catalog_err(err: CatalogError) -> SqlErr {
  SqlErr::internal(format!("catalog failure: {err}"))
}

/// Encodes the dialect type modifier of one column.
pub(super) fn type_mod(typmod: &TypeMod) -> i32 {
  match typmod {
    TypeMod::None => -1,
    TypeMod::Length(len) => i32::try_from(*len).unwrap_or(-1),
    TypeMod::PrecisionScale { precision, scale } => {
      (i32::from(*precision) << 16) | i32::from(*scale)
    }
    TypeMod::MemberList(_) => -1,
  }
}

/// Converts one literal `DEFAULT` expression into its stored datum.
pub(super) fn literal_datum(expr: &IrExpr) -> Option<OwnedDatum> {
  match expr {
    IrExpr::Null => Some(OwnedDatum::Null),
    IrExpr::Bool(value) => Some(OwnedDatum::Bool(*value)),
    IrExpr::Int(value) => Some(OwnedDatum::Int8(i64::try_from(*value).ok()?)),
    IrExpr::Uint(value) => Some(OwnedDatum::Uint8(u64::try_from(*value).ok()?)),
    IrExpr::Float(value) => Some(OwnedDatum::Float8(*value)),
    IrExpr::Text(value) => Some(OwnedDatum::Text(value.clone())),
    IrExpr::Bytea(value) => Some(OwnedDatum::Bytea(value.clone().into())),
    _ => None,
  }
}

/// Resolves the declared primary-key columns of one table definition.
pub(super) fn primary_key_col_li(
  constraint_li: &[TableConstraint],
  by_name: &[(ColId, &str)],
) -> Vec<ColId> {
  for constraint in constraint_li {
    let TableConstraint {
      kind: IrConstraintKind::PrimaryKey(column_li),
      ..
    } = constraint
    else {
      continue;
    };
    let mut out = Vec::with_capacity(column_li.len());
    for ident in column_li {
      if let Some((col_id, _)) = by_name
        .iter()
        .find(|(_, name)| name.eq_ignore_ascii_case(ident.as_str()))
      {
        out.push(*col_id);
      }
    }
    if !out.is_empty() {
      return out;
    }
  }
  Vec::new()
}

/// Builds the primary-key constraint row of one table definition.
pub(super) fn primary_constraint(
  constraint_li: &[TableConstraint],
  by_name: &[(ColId, &str)],
  oid_iter: &mut impl Iterator<Item = NonZeroU32>,
) -> SqlResult<Vec<ConstraintMeta>> {
  let col_li = primary_key_col_li(constraint_li, by_name);
  if col_li.is_empty() {
    return Ok(Vec::new());
  }
  let pg_oid = oid_iter
    .next()
    .ok_or_else(|| SqlErr::internal("primary key has no identifier"))?;
  Ok(vec![ConstraintMeta {
    name: LocalHipStr::from("PRIMARY"),
    pg_oid,
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    col_li,
    expr_raw: None,
  }])
}

/// Builds one unique index per `UNIQUE` constraint.
pub(super) fn unique_index_li(
  constraint_li: &[TableConstraint],
  by_name: &[(ColId, &str)],
  oid_iter: &mut impl Iterator<Item = NonZeroU32>,
) -> SqlResult<Vec<IndexMeta>> {
  let mut out = Vec::new();
  for (pos, constraint) in constraint_li.iter().enumerate() {
    let TableConstraint {
      name,
      kind: IrConstraintKind::Unique(column_li),
    } = constraint
    else {
      continue;
    };
    let mut key_col_li = Vec::with_capacity(column_li.len());
    for ident in column_li {
      if let Some((col_id, _)) = by_name
        .iter()
        .find(|(_, item)| item.eq_ignore_ascii_case(ident.as_str()))
      {
        key_col_li.push(*col_id);
      }
    }
    if key_col_li.is_empty() {
      continue;
    }
    let oid = oid_iter
      .next()
      .ok_or_else(|| SqlErr::internal("unique index has no identifier"))?;
    let index_name = match name {
      Some(ident) => ident.as_str().to_owned(),
      None => format!("uniq_{pos}"),
    };
    let mut index = IndexMeta::new(
      IndexId::new(u64::from(oid.get())),
      &index_name,
      0,
      key_col_li,
    );
    index.unique = true;
    out.push(index);
  }
  Ok(out)
}

/// Resolves one object name to its unqualified relation name.
pub(crate) fn object_name_tail(name: &ObjectName) -> &str {
  name.part_li.last().map_or("", |ident| ident.as_str())
}
