//! Helpers for ALTER TABLE non-partition actions.

use anydb_base::DatabaseId;
use anydb_catalog::ForeignKeyMeta;
use anydb_index::compile_expr;
use anydb_pg_parser::{parse_expression, word};
use anydb_spi_tenant::TenantPlaneSpi;

use super::*;

/// Returns whether every action in `tbl` is a `TriggerState` directive.
pub(in super::super) fn is_all_trigger_state(arena: &AstArena<'_>, tbl: &AlterTable) -> bool {
  let action_li = arena.list_slice(tbl.action_li);
  !action_li.is_empty()
    && action_li.iter().all(|id| {
      matches!(
        arena.node(*id),
        Node::AlterAction(action)
          if action.kind == AlterActionKind::TriggerState
            && matches!(action.detail, AlterActionDetail::TriggerState { .. })
      )
    })
}

/// A row-only rewrite cannot update derived values, keys or index entries.
pub(in super::super) fn column_has_dependents(
  table: &TableMeta,
  target: &ColumnMeta,
) -> PgResult<bool> {
  let id = target.col_id;
  let name = target.name.as_str();
  for constraint in &table.constraint_li {
    if constraint.kind == ConstraintKind::NotNull {
      continue;
    }
    if constraint.col_li.contains(&id) {
      return Ok(true);
    }
    if let Some(raw) = constraint.expr_raw.as_deref() {
      let expr =
        from_utf8(raw).map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      if expr_refs_column(expr, name)? {
        return Ok(true);
      }
    }
  }
  if table
    .foreign_key_li
    .iter()
    .any(|fk| fk.col_li.contains(&id))
  {
    return Ok(true);
  }
  let mut live_col_li = Vec::with_capacity(table.column_li.len());
  for col in table.column_li.iter().filter(|col| !col.dropped) {
    live_col_li.push(col.col_id);
    if col.attgenerated != GeneratedKind::None {
      let Some(OwnedDatum::Text(expr)) = &col.default_val else {
        return Ok(true);
      };
      if col.col_id == id || expr_refs_column(expr.as_str(), name)? {
        return Ok(true);
      }
    }
  }
  Ok(table.index_li.iter().any(|index| {
    index.key_col_li.contains(&id)
      || index.include_col_li.contains(&id)
      || index_expr_refs_col(index, &live_col_li, id)
  }))
}

/// Use the parsed identifier, not case-folded expression text. A CHECK on
/// "B" must survive dropping b, even when both columns exist.
pub(super) fn expr_refs_column(sql: &str, name: &str) -> PgResult<bool> {
  let (arena, _) =
    parse_expression(sql).map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let count = u32::try_from(arena.node_count())
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok((0..count).any(|id| {
    let Node::Expr(Expr::ColumnRef { field_li, .. }) = arena.node(NodeId(id)) else {
      return false;
    };
    let field = arena.list_slice(*field_li);
    let Some((&last, qualifier)) = field.split_last() else {
      return false;
    };
    let Node::Ident(ident) = arena.node(last) else {
      return false;
    };
    // Match bind_column_ref: only the bare unquoted keyword is a system call.
    ident.as_str() == name && (ident.quoted || !qualifier.is_empty() || name != word::SESSION_USER)
  }))
}

/// Whether an index expression or partial predicate references `col_id`.
///
/// Stored index expressions address permanent column identifiers, so compile
/// the binary payload and inspect its referenced column list. Malformed
/// payloads are treated as dependent so a broken index is never left behind.
pub(super) fn index_expr_refs_col(index: &IndexMeta, live_col_li: &[ColId], col_id: ColId) -> bool {
  [index.expr_raw.as_deref(), index.pred_raw.as_deref()]
    .into_iter()
    .flatten()
    .any(|raw| match compile_expr(raw, live_col_li.to_vec()) {
      Ok(plan) => plan.referenced_col_li().contains(&col_id),
      Err(_) => true,
    })
}

/// Returns the first child table name whose foreign key targets the
/// primary-key columns of `embed`.
pub(super) fn pk_incoming_fk_child<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  embed: &EmbedTable,
  pk_col_li: &[ColId],
) -> Option<String> {
  let dir = engine.catalog.dir.borrow();
  dir
    .incoming_edges(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      embed.meta.table_id,
    )
    .find_map(|(child, position)| {
      let fk = &child.meta.foreign_key_li[position];
      if fk.ref_col_li.len() != pk_col_li.len()
        || !fk.ref_col_li.iter().all(|id| pk_col_li.contains(id))
      {
        return None;
      }
      // A self-referencing foreign key dropped earlier in the same ALTER TABLE
      // is no longer present in the local descriptor.
      if child.meta.table_id == embed.meta.table_id
        && !embed.fk_li.iter().any(|live| live.name == fk.name)
      {
        return None;
      }
      if let Some(&(_, idx_oid, is_pk)) = child
        .fk_conindid_li
        .iter()
        .find(|&&(cid, ..)| cid == fk.pg_oid)
        && !is_pk
        && idx_oid != 0
      {
        return None;
      }
      Some(child.meta.name.to_string())
    })
}

/// Whether incoming foreign key `fk` on `child` depends on `parent` index `(index_pg_oid, idx_col_li)`.
pub(in super::super) fn fk_targets_index(
  child: &EmbedTable,
  fk: &ForeignKeyMeta,
  parent: &EmbedTable,
  index_pg_oid: u32,
  idx_col_li: &[ColId],
) -> bool {
  if fk.ref_table_id != parent.meta.table_id
    || fk.ref_col_li.len() != idx_col_li.len()
    || !fk.ref_col_li.iter().all(|id| idx_col_li.contains(id))
  {
    return false;
  }
  if child.meta.table_id == parent.meta.table_id
    && !parent.fk_li.iter().any(|live| live.name == fk.name)
  {
    return false;
  }
  if let Some(&(_, bound_oid, is_pk)) = child
    .fk_conindid_li
    .iter()
    .find(|&&(cid, ..)| cid == fk.pg_oid)
  {
    if is_pk {
      return bound_oid != 0 && bound_oid == index_pg_oid;
    }
    if bound_oid != 0 {
      return bound_oid == index_pg_oid;
    }
    return true;
  }
  false
}

/// Returns the first `(child_table_name, fk_constraint_name)` depending on `index_pg_oid`.
pub(super) fn index_incoming_fk_child<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  embed: &EmbedTable,
  index_pg_oid: u32,
  idx_col_li: &[ColId],
) -> Option<(String, String)> {
  let dir = engine.catalog.dir.borrow();
  dir
    .incoming_edges(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      embed.meta.table_id,
    )
    .find_map(|(child, position)| {
      let fk = &child.meta.foreign_key_li[position];
      fk_targets_index(child, fk, embed, index_pg_oid, idx_col_li)
        .then(|| (child.meta.name.to_string(), fk.name.to_string()))
    })
}

/// Applies one exact-name column rename; returns `true` for a self rename.
pub(super) fn rename_column_in(
  embed: &mut EmbedTable,
  old_n: &str,
  new_n: &str,
  table_name: &str,
) -> PgResult<bool> {
  let Some(col_idx) = embed
    .meta
    .column_li
    .iter()
    .position(|col| !col.dropped && col.name.as_str() == old_n)
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_COLUMN,
      format!("column \"{old_n}\" of relation \"{table_name}\" does not exist"),
    ));
  };
  if old_n == new_n {
    return Ok(true);
  }
  if embed
    .meta
    .column_li
    .iter()
    .any(|col| !col.dropped && col.name.as_str() == new_n)
  {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_COLUMN,
      format!("column \"{new_n}\" of relation \"{table_name}\" already exists"),
    ));
  }
  embed.meta.column_li[col_idx].name = LocalHipStr::from(new_n);
  Ok(false)
}

/// Applies `ALTER TABLE ... REPLICA IDENTITY` to `embed` after verifying
/// ownership, index eligibility, and non-null key columns.
pub(super) fn apply_replica_identity(
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  action: &AlterAction,
  table_name: &str,
  embed: &mut EmbedTable,
) -> PgResult<()> {
  require_table_owner(auth, embed.meta.owner, table_name, "alter table")?;
  if !action.tail.trim().is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      format!("syntax error at or near \"{}\"", action.tail.trim()),
    ));
  }
  let AlterActionDetail::ReplicaIdentity(mode) = action.detail else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "invalid REPLICA IDENTITY option",
    ));
  };
  match mode {
    ReplicaIdentityMode::Default => {
      embed.meta.replica_identity = ReplicaIdentity::Default;
      embed.meta.replica_identity_index_id = None;
    }
    ReplicaIdentityMode::Full => {
      embed.meta.replica_identity = ReplicaIdentity::Full;
      embed.meta.replica_identity_index_id = None;
    }
    ReplicaIdentityMode::Nothing => {
      embed.meta.replica_identity = ReplicaIdentity::Nothing;
      embed.meta.replica_identity_index_id = None;
    }
    ReplicaIdentityMode::UsingIndex => {
      let idx_name = node_list_name(arena, action.name)?;
      let idx = embed
        .meta
        .index_li
        .iter()
        .find(|idx| idx.state.is_public() && idx.name.as_str() == idx_name)
        .ok_or_else(|| {
          pg_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("index \"{idx_name}\" for table \"{table_name}\" does not exist"),
          )
        })?;
      if !idx.unique || !idx.is_btree() || idx.pred_raw.is_some() || idx.expr_raw.is_some() {
        return Err(pg_error(
          SQLSTATE_INVALID_OBJECT_DEFINITION,
          format!("cannot use non-unique index \"{idx_name}\" as replica identity"),
        ));
      }
      for &col_id in &idx.key_col_li {
        let not_null = embed
          .meta
          .column_li
          .iter()
          .find(|c| !c.dropped && c.col_id == col_id)
          .is_some_and(|c| c.not_null);
        if !not_null {
          return Err(pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            format!(
              "index \"{idx_name}\" cannot be used as replica identity because it contains nullable columns"
            ),
          ));
        }
      }
      embed.meta.replica_identity = ReplicaIdentity::Index;
      embed.meta.replica_identity_index_id = Some(idx.index_id);
    }
  }
  Ok(())
}
