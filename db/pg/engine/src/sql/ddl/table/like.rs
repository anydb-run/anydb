//! `CREATE TABLE ... (LIKE source ...)` element expansion.

use anydb_base::DatabaseId;
use anydb_catalog::SchemaState;
use anydb_pg_parser::{TableLike, TableLikeOptions};
use ihash::{HashMap, HashMapExt, HashSet};

use super::super::{
  context::node_list_part_li,
  index_expr::remap_expr_raw_by_map,
  parse_table::{ParsedConstraint, replace_ident},
  prelude::*,
};
use crate::engine::{OrgCatalog, OrgId};

/// Shared context for expanding one `LIKE` element.
pub(in super::super) struct LikeExpandCtx<'a> {
  pub(in super::super) dir: &'a OrgCatalog,
  pub(in super::super) auth: &'a SessionIdentity,
  pub(in super::super) search_li: &'a [String],
  pub(in super::super) table_name: &'a str,
  pub(in super::super) reserved_constraint_name_li: &'a HashSet<String>,
}

/// Collects explicit table-constraint names before `LIKE` expansion runs.
pub(in super::super) fn collect_reserved_constraint_names(
  arena: &AstArena<'_>,
  element_slice: &[NodeId],
) -> HashSet<String> {
  element_slice
    .iter()
    .filter_map(|id| match arena.node(*id) {
      Node::TableConstraint(constraint) => constraint
        .name
        .as_ref()
        .map(|ident| ident.as_str().to_owned()),
      _ => None,
    })
    .collect()
}

/// Output accumulators for expanding one `LIKE` element.
pub(in super::super) struct LikeExpandTarget<'a> {
  pub(in super::super) column_li: &'a mut Vec<ColumnMeta>,
  pub(in super::super) col_by_name: &'a mut HashMap<String, ColId>,
  pub(in super::super) constraint_li: &'a mut Vec<ParsedConstraint>,
  pub(in super::super) index_li: &'a mut Vec<IndexMeta>,
  pub(in super::super) identity_col: &'a mut Option<ColId>,
  pub(in super::super) like_pk_index_li: &'a mut Vec<IndexMeta>,
}

/// Rejects `LIKE` options whose catalog copy semantics are not implemented.
fn reject_unsupported_options(option: &TableLikeOptions) -> PgResult<()> {
  let unsupported = [
    (option.comments, "COMMENTS"),
    (option.compression, "COMPRESSION"),
    (option.statistics, "STATISTICS"),
    (option.storage, "STORAGE"),
  ]
  .into_iter()
  .find_map(|(enabled, name)| enabled.then_some(name));
  if let Some(name) = unsupported {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      format!("LIKE option {name} is not supported"),
    ));
  }
  Ok(())
}

/// Resolves the source relation through the statement search path.
pub(in super::super) fn resolve_source<'a>(
  ctx: &LikeExpandCtx<'a>,
  arena: &AstArena<'_>,
  like: &TableLike,
) -> PgResult<&'a TableMeta> {
  reject_unsupported_options(&like.option)?;
  let parts = node_list_part_li(arena, like.table);
  let Some(source_name) = parts.last().cloned() else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "missing source relation name",
    ));
  };
  let org_id = OrgId::new(ctx.auth.tenant_id.get());
  let db_id = DatabaseId::new(ctx.auth.db_id.get());
  let dir = ctx.dir;
  let mut found_view = false;
  if parts.len() >= 2 {
    let schema_name = parts
      .get(parts.len().saturating_sub(2))
      .map(String::as_str)
      .unwrap_or_default();
    if let Some(schema) = dir.schema(org_id, db_id, schema_name) {
      if let Some(entry) = dir.table_in(org_id, db_id, schema.schema_id, &source_name) {
        return Ok(&entry.meta);
      }
      found_view = dir
        .view_in(org_id, db_id, schema.schema_id, &source_name)
        .is_some();
    }
  } else {
    for entry in ctx.search_li {
      let candidate = if entry == "$user" {
        ctx.auth.principal_name.as_ref()
      } else {
        entry.as_str()
      };
      let Some(schema) = dir.schema(org_id, db_id, candidate) else {
        continue;
      };
      if let Some(table) = dir.table_in(org_id, db_id, schema.schema_id, &source_name) {
        return Ok(&table.meta);
      }
      if dir
        .view_in(org_id, db_id, schema.schema_id, &source_name)
        .is_some()
      {
        found_view = true;
        break;
      }
    }
  }
  if found_view {
    return Err(pg_error(
      SQLSTATE_WRONG_OBJECT_TYPE,
      format!("relation \"{source_name}\" is invalid in LIKE clause"),
    ));
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_TABLE,
    format!("relation \"{source_name}\" does not exist"),
  ))
}

/// Remaps one source column identifier onto the new table layout.
fn map_col(col_map: &HashMap<ColId, ColId>, source: ColId) -> PgResult<ColId> {
  col_map.get(&source).copied().ok_or_else(|| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "LIKE source expression references a dropped column",
    )
  })
}

/// Rewrites text expression bytes for the new table name.
fn rewrite_expr_bytes(raw: &[u8], from: &str, to: &str) -> PgResult<Vec<u8>> {
  let expr = from_utf8(raw).map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(replace_ident(expr, from, to).into_bytes())
}

/// Expands one `LIKE` element at its declaration position.
pub(in super::super) fn expand_like_element(
  ctx: &LikeExpandCtx<'_>,
  source: &TableMeta,
  like: &TableLike,
  target: LikeExpandTarget<'_>,
) -> PgResult<()> {
  let LikeExpandTarget {
    column_li,
    col_by_name,
    constraint_li,
    index_li,
    identity_col,
    like_pk_index_li,
  } = target;
  let source_name = source.name.as_str();
  let source_identity_col = source.identity_col;
  let mut col_map: HashMap<ColId, ColId> = HashMap::new();
  for src_col in source.column_li.iter().filter(|col| !col.dropped) {
    let new_col_id = ColId::new(u32::try_from(column_li.len() + 1).unwrap_or(u32::MAX));
    let col_name = src_col.name.as_str().to_owned();
    if col_by_name.insert(col_name.clone(), new_col_id).is_some() {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_COLUMN,
        format!("column \"{col_name}\" specified more than once"),
      ));
    }
    let mut col = src_col.clone();
    col.col_id = new_col_id;
    col.dropped = false;
    col.missing_val = None;
    col.state = SchemaState::Public;
    let source_is_identity = source_identity_col == Some(src_col.col_id);
    let source_is_generated = src_col.attgenerated != GeneratedKind::None;
    if like.option.generated && source_is_generated {
      col.attgenerated = src_col.attgenerated;
      col.default_val = src_col.default_val.as_ref().map(|datum| match datum {
        OwnedDatum::Text(expr) => OwnedDatum::Text(LocalHipStr::from(
          replace_ident(expr.as_str(), source_name, ctx.table_name).as_str(),
        )),
        other => other.clone(),
      });
    } else {
      col.attgenerated = GeneratedKind::None;
      col.default_val = None;
    }
    if like.option.defaults && !source_is_identity && !source_is_generated {
      col.default_val = src_col.default_val.clone();
    }
    if like.option.identity && source_is_identity {
      if identity_col.is_some() {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "cannot copy identity column: target table already has an identity column",
        ));
      }
      *identity_col = Some(new_col_id);
    }
    col_map.insert(src_col.col_id, new_col_id);
    column_li.push(col);
  }
  if like.option.constraints {
    let mut used_constraint: HashSet<String> = constraint_li
      .iter()
      .map(|constraint| constraint.name.to_string())
      .collect();
    used_constraint.extend(ctx.reserved_constraint_name_li.iter().cloned());
    for constraint in &source.constraint_li {
      if constraint.kind != ConstraintKind::Check {
        continue;
      }
      let col_li = constraint
        .col_li
        .iter()
        .map(|col_id| map_col(&col_map, *col_id))
        .collect::<PgResult<Vec<_>>>()?;
      let expr_raw = constraint
        .expr_raw
        .as_deref()
        .map(|raw| rewrite_expr_bytes(raw, source_name, ctx.table_name))
        .transpose()?;
      let base = format!("{}_{}", ctx.table_name, constraint.name);
      let name = unique_name(&base, &mut used_constraint);
      constraint_li.push(ParsedConstraint::new(
        LocalHipStr::from(name.as_str()),
        ConstraintKind::Check,
        col_li,
        expr_raw,
      ));
    }
  }
  if like.option.indexes {
    let mut used_index: HashSet<String> = index_li
      .iter()
      .chain(like_pk_index_li.iter())
      .map(|index| index.name.to_string())
      .collect();
    for source_index in &source.index_li {
      if !source_index.is_btree() {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!(
            "LIKE INCLUDING INDEXES does not support non-btree index \"{}\"",
            source_index.name
          ),
        ));
      }
      let key_col_li = source_index
        .key_col_li
        .iter()
        .map(|col_id| map_col(&col_map, *col_id))
        .collect::<PgResult<Vec<_>>>()?;
      let include_col_li = source_index
        .include_col_li
        .iter()
        .map(|col_id| map_col(&col_map, *col_id))
        .collect::<PgResult<Vec<_>>>()?;
      let expr_raw = source_index
        .expr_raw
        .as_deref()
        .map(|raw| remap_expr_raw_by_map(raw, &col_map))
        .transpose()?;
      let pred_raw = source_index
        .pred_raw
        .as_deref()
        .map(|raw| remap_expr_raw_by_map(raw, &col_map))
        .transpose()?;
      let base = format!("{}_{}", ctx.table_name, source_index.name);
      let name = unique_name(&base, &mut used_index);
      let mut copied = source_index.clone();
      copied.index_id = IndexId::new(0);
      copied.pg_oid = 0;
      copied.name = LocalHipStr::from(name.as_str());
      copied.key_col_li = key_col_li;
      copied.include_col_li = include_col_li;
      copied.expr_raw = expr_raw;
      copied.pred_raw = pred_raw;
      copied.state = IndexState::Public;
      index_li.push(copied);
    }
    if let Some(pk) = source
      .constraint_li
      .iter()
      .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
      && !source
        .index_li
        .iter()
        .any(|index| index.key_col_li == pk.col_li)
    {
      let key_col_li = pk
        .col_li
        .iter()
        .map(|col_id| map_col(&col_map, *col_id))
        .collect::<PgResult<Vec<_>>>()?;
      let base = format!("{}_pkey", ctx.table_name);
      let name = unique_name(&base, &mut used_index);
      let mut index = IndexMeta::new(IndexId::new(0), name.as_str(), 0, key_col_li);
      index.unique = true;
      index.state = IndexState::Public;
      like_pk_index_li.push(index);
    }
  }
  Ok(())
}

/// Adds copied primary-key fallback indexes unless the target redeclares it.
pub(in super::super) fn finalize_like_pk_index_li(
  like_pk_index_li: Vec<IndexMeta>,
  target_pk_col_li: &[ColId],
  index_li: &mut Vec<IndexMeta>,
) {
  for index in like_pk_index_li {
    let same_pk = target_pk_col_li.len() == index.key_col_li.len()
      && index
        .key_col_li
        .iter()
        .all(|col_id| target_pk_col_li.contains(col_id));
    if !same_pk {
      index_li.push(index);
    }
  }
}
