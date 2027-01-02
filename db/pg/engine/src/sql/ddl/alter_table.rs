//! ALTER TABLE column, constraint and partition actions.

use core::slice;

use anydb_base::{DatabaseId, tso_physical_ms};
use anydb_ddl::{DdlCall, HnswBuildCall, HnswBuildTarget, IndexBuildReq};
use anydb_partition::{
  Error as PartError, PartBound, PartValue, PartitionDirectory, PartitionHost,
};
use anydb_pg_err::{
  SQLSTATE_ACTIVE_SQL_TRANSACTION, SQLSTATE_CHECK_VIOLATION, SQLSTATE_NOT_NULL_VIOLATION,
};
use anydb_pg_parser::{
  AlterAction, AlterActionDetail, Lexer, RlsToggle, Tag, Token, TokenKind, word,
};
use anydb_spi_kv::KvStore;
use anydb_trigger::RowImage;

use super::{
  CatalogEffect,
  acl_owner_to::exec_alter_table_owner,
  alter_col::{
    AddColCtx, AddColEnv, ColumnRewriteReq, PreparedAddCol, ddl_err_diag,
    ensure_no_active_add_column_job, exec_add_column_online, exec_validate_column_rewrite,
    flush_alter_table_ext, prepare_add_column, stage_and_apply_add_column,
  },
  alter_constraint::{
    AddConstraintReq, AlterRollbackState, ValidateConstraintReq, exec_add_constraint,
    exec_validate_constraint,
  },
  alter_object::{
    alloc_child_index_id, alter_table_rename, alter_table_set_schema, is_unquoted_word,
    map_parent_col_id, remap_constraint_for_child, remap_index_for_child, rename_column_target,
    rename_constraint_target, rename_to_target,
  },
  alter_table_util::bind_column_constraint_li,
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  gin_host::{EmbedGinCfg, EmbedGinHost},
  index_build::{compile_index_spec, index_row_from_val_li},
  parse_table::column_typmod,
  parse_util::{column_type, node_list_name},
  partition_spec::part_bound_from_ast,
  policy_trigger::{exec_alter_trigger_state, resolve_trigger_relation},
  prelude::*,
  storage::drop_owned_sequence_li,
};
use crate::{
  engine::OrgId,
  sql::{
    dml_host::{pl_diag_err, require_persistable_column_type, scan::scan_table_all},
    plane::IndexOverlayHandle,
  },
  tier2::{GinDocAllocator, try_datum_to_part_value},
};

mod action;
mod action_util;
mod attach;
mod attach_check;
mod attach_fk;
mod detach;

use action::apply_alter_action;
pub(super) use action_util::{column_has_dependents, fk_targets_index};
pub(super) use attach_check::validate_unique_index_row_li;

/// Immutable references identifying one ALTER TABLE action.
pub(super) struct ActionRef<'a> {
  pub(super) action: &'a AlterAction,
  pub(super) text: &'a str,
  pub(super) schema_id: SchemaId,
  pub(super) table_name: &'a str,
}

/// Mutable state threaded through one ALTER TABLE action.
pub(super) struct ActionState<'a> {
  pub(super) embed: &'a mut EmbedTable,
  pub(super) dirty: &'a mut bool,
  pub(super) rollback: &'a mut AlterRollbackState,
  pub(super) ext_index_drop_li: &'a mut Vec<(String, bool)>,
  pub(super) defer_publish: bool,
  pub(super) prepared_add: Option<PreparedAddCol>,
}

/// Control flow returned by one ALTER TABLE action handler.
pub(super) enum ActionFlow {
  Ignored,
  Continue,
  Stop,
}

fn resolve_target<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  table_parts: &[String],
  search_li: &[String],
) -> Option<(SchemaId, String)> {
  let org = OrgId::new(auth.tenant_id.get());
  let db = DatabaseId::new(auth.db_id.get());
  let dir = engine.catalog.dir.borrow();
  resolve_object_schema(engine, auth, table_parts, search_li, |schema, name| {
    dir.table_in(org, db, schema, name).is_some()
  })
}

fn separate_publication() -> Box<PgDiag> {
  pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    "this ALTER TABLE action cannot publish a private table layout independently",
  )
}

pub(super) async fn exec_alter_table<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  bridge: Option<&BridgeCtx<'_, B, P>>,
  overlay: Option<&IndexOverlayHandle>,
  tbl: &AlterTable,
  if_exists: bool,
) -> PgResult<CatalogEffect> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let table_parts = node_list_part_li(arena, tbl.name);
  let all_trigger_state = {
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
  };
  let resolved_table = resolve_target(engine, auth, &table_parts, search_li);
  if resolved_table.is_none() {
    let action_li = arena.list_slice(tbl.action_li);
    let all_view_compat = !action_li.is_empty()
      && action_li.iter().all(|id| {
        matches!(
          arena.node(*id),
          Node::AlterAction(action)
            if matches!(action.kind, AlterActionKind::Owner | AlterActionKind::Rename)
        )
      });
    let org = OrgId::new(auth.tenant_id.get());
    let db = DatabaseId::new(auth.db_id.get());
    if all_view_compat
      && resolve_object_schema(engine, auth, &table_parts, search_li, |schema, name| {
        engine
          .catalog
          .dir
          .borrow()
          .view_in(org, db, schema, name)
          .is_some()
      })
      .is_some()
    {
      super::alter_object::exec_alter_view(ctx, tbl, if_exists).await?;
      return Ok(CatalogEffect::Shared);
    }
  }
  if resolved_table.is_none() && all_trigger_state {
    let target = resolve_trigger_relation(engine, auth, &table_parts, search_li)?;
    if target.is_materialized {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!("\"{}\" is a materialized view", target.name),
      ));
    }
    require_table_owner(auth, target.owner, &target.name, "alter table")?;
    for &action_id in arena.list_slice(tbl.action_li) {
      let Node::AlterAction(action) = arena.node(action_id) else {
        continue;
      };
      if !action.tail.trim().is_empty() {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          format!("syntax error at or near \"{}\"", action.tail.trim()),
        ));
      }
      if let AlterActionDetail::TriggerState {
        enable,
        target: sel,
      } = &action.detail
      {
        let new_enable = match enable {
          ParserTriggerEnable::Origin => TriggerEnable::Origin,
          ParserTriggerEnable::Replica => TriggerEnable::Replica,
          ParserTriggerEnable::Always => TriggerEnable::Always,
          ParserTriggerEnable::Disabled => TriggerEnable::Disabled,
        };
        let target_name = match sel {
          ParserTriggerTarget::Named => Some(node_list_name(arena, action.name)?),
          ParserTriggerTarget::All | ParserTriggerTarget::User => None,
        };
        exec_alter_trigger_state(
          engine,
          auth,
          AlterTriggerStateReq {
            schema_id: target.schema_id,
            rel_id: target.rel_id,
            rel_name: &target.name,
            target_name: target_name.as_deref(),
            new_enable,
          },
          budget,
        )
        .await?;
      }
    }
    return Ok(CatalogEffect::Shared);
  }
  let (schema_id, table_name) = match resolved_table {
    Some(resolved) => resolved,
    None if if_exists => return Ok(CatalogEffect::Unchanged),
    None => {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      ));
    }
  };
  let (schema_lookup, enum_lookup) = {
    let dir = engine.catalog.dir.borrow();
    let schema_lookup: Vec<(String, SchemaId)> = dir
      .schema_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .map(|schema| (schema.name.as_str().to_owned(), schema.schema_id))
      .collect();
    let enum_lookup: Vec<(SchemaId, String, u32)> = dir
      .enum_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .map(|item| (item.schema_id, item.name.as_str().to_owned(), item.pg_oid))
      .collect();
    (schema_lookup, enum_lookup)
  };
  let resolve_enum = |part_li: &[&str]| -> Option<u32> {
    let name = *part_li.last()?;
    let schema_id = if part_li.len() >= 2 {
      let schema_name = part_li.get(part_li.len() - 2)?;
      schema_lookup
        .iter()
        .find(|(schema, _)| schema == schema_name)
        .map(|(_, id)| *id)?
    } else {
      let mut found = None;
      for entry in search_li {
        let candidate = if entry == "$user" {
          auth.principal_name.as_ref()
        } else {
          entry.as_str()
        };
        if let Some((_, id)) = schema_lookup.iter().find(|(schema, _)| schema == candidate)
          && enum_lookup
            .iter()
            .any(|(sid, type_name, _)| sid == id && type_name == name)
        {
          found = Some(*id);
          break;
        }
      }
      found?
    };
    enum_lookup
      .iter()
      .find(|(sid, type_name, _)| *sid == schema_id && type_name == name)
      .map(|(_, _, oid)| *oid)
  };

  // Mutate a clone so storage can commit before the directory is updated.
  let mut embed = engine
    .catalog
    .dir
    .borrow()
    .table_in(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      &table_name,
    )
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  require_table_owner(auth, embed.meta.owner, &table_name, "alter table")?;
  let action_slice = arena.list_slice(tbl.action_li);
  let has_type = action_slice.iter().any(|id| {
    matches!(arena.node(*id), Node::AlterAction(action)
      if action.kind == AlterActionKind::AlterColumn && matches!(action.detail, AlterActionDetail::SetType { .. }))
  });
  // Multiple actions must all read the same pre-ALTER tuple. The sequential
  // executor cannot expose a partially rewritten row to a later USING.
  if action_slice.len() > 1
    && action_slice.iter().any(|id| {
      matches!(arena.node(*id), Node::AlterAction(action)
      if matches!(action.detail, AlterActionDetail::SetType { using_expr: Some(_), .. }))
    })
  {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "ALTER COLUMN TYPE USING requires a single ALTER TABLE action",
    ));
  }
  let private_meta = overlay.and_then(|overlay| {
    overlay
      .borrow()
      .table_meta(embed.meta.org_id, embed.meta.db_id, embed.meta.table_id)
      .cloned()
  });
  let private = private_meta.is_some();
  let stage_columns = has_type || private;
  // Validate every action before any standalone handler can publish the private layout.
  if stage_columns {
    let (Some(bridge), Some(_)) = (bridge, overlay) else {
      return Err(separate_publication());
    };
    if !action_slice.iter().all(|id| {
      matches!(arena.node(*id), Node::AlterAction(action)
        if matches!(action.kind, AlterActionKind::AlterColumn | AlterActionKind::AddColumn
          | AlterActionKind::RowLevelSecurity))
    }) {
      return Err(separate_publication());
    }
    pinned(|| bridge.lock_type_change(&embed.meta)).await?;
  }
  if let Some(meta) = private_meta {
    embed.meta = meta;
  }
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    if action.kind == AlterActionKind::Set {
      let text = action.span.slice(sql);
      if arena.list_slice(tbl.action_li).len() == 1
        && let Some(dest) = set_schema_target(text)?
      {
        alter_table_set_schema(engine, auth, schema_id, &table_name, &dest, budget).await?;
        return Ok(CatalogEffect::Shared);
      }
    }
    if action.kind == AlterActionKind::Rename {
      let text = action.span.slice(sql);
      if arena.list_slice(tbl.action_li).len() == 1
        && let Some(new_name) = rename_to_target(text)
      {
        return alter_table_rename(engine, auth, schema_id, &table_name, &new_name, budget).await;
      }
    }
  }
  let defer_publish = action_slice.len() > 1 || stage_columns;
  // Phase 1 (multi-action statements): validate every ADD COLUMN definition,
  // bind/evaluate non-volatile defaults, and pre-check inline constraints
  // before any catalog write or staging mutation runs.
  let mut prepared_add_li: Vec<Option<PreparedAddCol>> = Vec::with_capacity(action_slice.len());
  if defer_publish {
    let mut pre_next_col_id = embed
      .meta
      .column_li
      .iter()
      .map(|c| c.col_id.get())
      .max()
      .unwrap_or(0);
    let mut pre_names: Vec<String> = embed
      .meta
      .column_li
      .iter()
      .filter(|c| !c.dropped)
      .map(|c| c.name.to_string())
      .collect();
    let mut pre_has_pk = embed
      .meta
      .constraint_li
      .iter()
      .any(|con| con.kind == ConstraintKind::PrimaryKey);
    for &action_id in action_slice {
      let Node::AlterAction(action) = arena.node(action_id) else {
        prepared_add_li.push(None);
        continue;
      };
      if action.kind == AlterActionKind::DropColumn {
        let drop_name = node_list_name(arena, action.name)?;
        pre_names.retain(|existing| existing != &drop_name);
        prepared_add_li.push(None);
        continue;
      }
      if action.kind != AlterActionKind::AddColumn {
        match action.kind {
          AlterActionKind::RowLevelSecurity
          | AlterActionKind::AlterColumn
          | AlterActionKind::DropConstraint
          | AlterActionKind::Owner
          | AlterActionKind::AttachPartition
          | AlterActionKind::DetachPartition
          | AlterActionKind::AddConstraint
          | AlterActionKind::ValidateConstraint => {}
          AlterActionKind::Rename => {
            let text = action.span.slice(sql);
            if rename_column_target(text).is_none() && rename_constraint_target(text).is_none() {
              return Err(pg_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                "unsupported RENAME clause",
              ));
            }
          }
          AlterActionKind::TriggerState => {
            if !matches!(action.detail, AlterActionDetail::TriggerState { .. }) {
              return Err(pg_error(
                SQLSTATE_FEATURE_NOT_SUPPORTED,
                format!(
                  "unsupported ALTER TABLE action: {}",
                  action.span.slice(sql).trim()
                ),
              ));
            }
          }
          _ => {
            return Err(pg_error(
              SQLSTATE_FEATURE_NOT_SUPPORTED,
              format!(
                "unsupported ALTER TABLE action: {}",
                action.span.slice(sql).trim()
              ),
            ));
          }
        }
        prepared_add_li.push(None);
        continue;
      }
      let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) else {
        prepared_add_li.push(None);
        continue;
      };
      let col_name = col_def.name.as_str();
      if col_name.is_empty() {
        prepared_add_li.push(None);
        continue;
      }
      let header = sql
        .get(action.span.start() as usize..col_def.span.start() as usize)
        .unwrap_or_default();
      let exists = pre_names.iter().any(|existing| existing == col_name);
      if exists && has_condition(header, &["if", "not", "exists"]) {
        prepared_add_li.push(None);
        continue;
      }
      if exists {
        return Err(pg_error(
          SQLSTATE_DUPLICATE_COLUMN,
          format!("column \"{col_name}\" of relation \"{table_name}\" already exists"),
        ));
      }
      pre_next_col_id = pre_next_col_id.saturating_add(1);
      let (ty, elem_type, enum_type_oid, typmod) = match arena.node(col_def.type_name) {
        Node::Type(tn) => resolve_column_type_node(engine, tn, arena, &resolve_enum)?,
        _ => (SqlType::Text, None, None, -1),
      };
      let mut meta = ColumnMeta::new(ColId::new(pre_next_col_id), col_name, ty);
      meta.typmod = typmod;
      if let Some(elem) = elem_type {
        meta = meta.with_elem_type(elem);
      }
      meta.enum_type_oid = enum_type_oid;
      let bound = bind_column_constraint_li(arena, col_def.constraint_li, sql, &mut meta)?;
      let adds_pk = bound.pending_li.iter().any(|c| {
        matches!(
          c,
          super::alter_table_util::PendingColConstraint::PrimaryKey { .. }
        )
      });
      if adds_pk && pre_has_pk {
        return Err(pg_error(
          "42P16",
          format!("multiple primary keys for table \"{table_name}\" are not allowed"),
        ));
      }
      if adds_pk {
        pre_has_pk = true;
      }
      let prepared = prepare_add_column(
        AddColEnv {
          engine,
          auth,
          bridge,
          budget,
        },
        &embed.meta,
        meta,
        &bound.pending_li,
        search_li,
      )
      .await?;
      pre_names.push(col_name.to_owned());
      prepared_add_li.push(Some(prepared));
    }
  } else {
    prepared_add_li.resize_with(action_slice.len(), || None);
  }
  // A deferred batch owns every add-column task it stages. Reject a foreign
  // active task once here; a second barrier-backed column still conflicts via
  // the executor's active-job guard.
  if let Some(first_add) = prepared_add_li.iter().flatten().next() {
    ensure_no_active_add_column_job(
      engine,
      budget,
      &embed.meta,
      first_add.col_meta.name.as_str(),
    )
    .await?;
  }
  let mut dirty = false;
  if stage_columns
    && prepared_add_li
      .iter()
      .flatten()
      .any(|add| add.mode.needs_barrier() || !add.constraint_li.is_empty())
  {
    return Err(separate_publication());
  }
  let mut staged = false;
  let mut ignored_cnt = 0;
  let mut rollback = AlterRollbackState::new(embed.clone());
  // GIN and HNSW definitions live in the Tier-2 extension as well, so a
  // dependent column drop must evict them after the descriptor commits.
  let mut ext_index_drop_li: Vec<(String, bool)> = Vec::new();
  let loop_res: PgResult<()> = async {
    for (&action_id, prepared_add) in action_slice.iter().zip(prepared_add_li) {
      let Node::AlterAction(action) = arena.node(action_id) else {
        continue;
      };
      let text = action.span.slice(sql);
      match apply_alter_action(
        ctx,
        bridge,
        ActionRef {
          action,
          text,
          schema_id,
          table_name: &table_name,
        },
        ActionState {
          embed: &mut embed,
          dirty: &mut dirty,
          rollback: &mut rollback,
          ext_index_drop_li: &mut ext_index_drop_li,
          defer_publish,
          prepared_add,
        },
        &resolve_enum,
      )
      .await?
      {
        ActionFlow::Ignored => ignored_cnt += 1,
        ActionFlow::Continue => {}
        ActionFlow::Stop => break,
      }
    }
    if dirty || !rollback.staged_add_job_li.is_empty() {
      let tid = embed.meta.table_id.get();
      let part_entry = engine.tier2.part_snapshot_for_table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        tid,
      );
      let ext_li = catalog_store::encode_table_ext(
        embed.identity_col,
        &embed.fk_li,
        embed.temp_owner,
        &embed.fk_conindid_li,
        part_entry.as_ref(),
      )
      .map_err(store_diag)?;
      if stage_columns {
        let (Some(bridge), Some(overlay)) = (bridge, overlay) else {
          return Err(separate_publication());
        };
        if !rollback.staged_add_job_li.is_empty() {
          return Err(separate_publication());
        }
        super::index_txn::stage_type_change(bridge, overlay, &embed.meta, &ext_li).await?;
        staged = true;
        return Ok(());
      }
      let executor = engine
        .ddl_executor()
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      let abort_source = AbortSource::new();
      let abort = bridge.map_or_else(|| abort_source.token(), |b| b.abort.clone());
      let call = DdlCall {
        budget,
        abort: &abort,
      };
      embed.meta = executor
        .publish_alter_table_batch(&embed.meta, &ext_li, &rollback.staged_add_job_li, call)
        .await
        .map_err(ddl_err_diag)?;
      rollback.staged_add_job_li.clear();
      engine.evict_table_store(&embed.meta);
    }
    Ok(())
  }
  .await;
  if let Err(err) = loop_res {
    return match rollback.rollback(engine, auth, bridge, budget).await {
      Ok(()) => Err(err),
      Err(rollback_err) => {
        log::error!("ALTER TABLE rollback failed after error {err:?}: {rollback_err:?}");
        Err(rollback_err)
      }
    };
  }
  if staged {
    return Ok(CatalogEffect::Staged);
  }
  // Other handlers can publish even when dirty is false. Every action must
  // explicitly report an ignored condition before skipping shared publication.
  let all_ignored = ignored_cnt != 0 && ignored_cnt == action_slice.len();
  if (private || all_ignored) && !dirty && !rollback.kv_touched {
    return Ok(CatalogEffect::Unchanged);
  }
  let table_id = embed.meta.table_id.get();
  for (name, is_gin) in &ext_index_drop_li {
    if *is_gin {
      let _ = engine.tier2.drop_gin_by_name(table_id, name);
    } else {
      let _ = engine.tier2.drop_hnsw_by_name(table_id, name);
    }
  }
  engine.catalog.dir.borrow_mut().insert_table(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.name.to_string(),
    embed,
  );
  Ok(CatalogEffect::Shared)
}

pub(super) type ResolvedColumnType = (SqlType, Option<SqlType>, Option<u32>, i32);

pub(super) fn resolve_column_type_node<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  tn: &TypeName,
  arena: &AstArena<'_>,
  resolve_enum: &impl Fn(&[&str]) -> Option<u32>,
) -> PgResult<ResolvedColumnType> {
  let enum_type_oid = if tn.builtin.is_none() {
    let part_li = node_list_part_li(arena, tn.name);
    let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
    resolve_enum(&ref_li)
  } else {
    None
  };
  let (base, elem) = if enum_type_oid.is_some() {
    if tn.array_dim > 0 {
      (SqlType::AnyArray, Some(SqlType::Text))
    } else {
      (SqlType::Text, None)
    }
  } else {
    let plugin_reg = engine.plugin.reg.borrow();
    let (base, elem, _) = column_type(arena, tn, Some(&plugin_reg))?;
    (base, elem)
  };
  // Match CREATE TABLE's concrete array type and retain the element modifier.
  let ty = match (base, elem) {
    (SqlType::AnyArray, Some(element)) => element.array_of(),
    _ => base,
  };
  require_persistable_column_type(ty, elem)?;
  Ok((ty, elem, enum_type_oid, column_typmod(arena, tn, ty)?))
}

pub(super) fn action_name_prefix<'a>(
  arena: &AstArena<'_>,
  sql: &'a str,
  action: &AlterAction,
) -> &'a str {
  let Some(&name_id) = arena.list_slice(action.name).first() else {
    return "";
  };
  let start = action.span.start() as usize;
  let end = arena.node(name_id).span().start() as usize;
  sql.get(start..end).unwrap_or_default()
}

// The parser consumes the condition immediately before the name. Dynamic
// SQL retains its original comments, which must not supply or split keywords.
fn has_condition(prefix: &str, expected: &[&str]) -> bool {
  let stripped = anydb_pg_parser::strip_sql_comments(prefix);
  // The SQL lexer also accepts vertical tabs between keywords.
  let mut words = stripped
    .rsplit(|c: char| c.is_ascii_whitespace() || c == '\u{b}')
    .filter(|word| !word.is_empty());
  expected.iter().rev().all(|want| {
    words
      .next()
      .is_some_and(|word| word.eq_ignore_ascii_case(want))
  })
}

/// Extracts the normalized identifier name from an identifier token.
fn lex_ident_name<'a>(tok: &'a Token<'_>) -> Option<&'a str> {
  match &tok.kind {
    TokenKind::Ident { name, .. } => Some(name.as_str()),
    TokenKind::Keyword { text, .. } => Some(*text),
    _ => None,
  }
}

/// Extracts the lexically normalized target schema from `SET SCHEMA <name>`.
///
/// Returns `Ok(None)` when the clause is not `SET SCHEMA`, and rejects empty
/// quoted identifiers or malformed targets with a syntax error.
fn set_schema_target(text: &str) -> PgResult<Option<String>> {
  let mut lexer = Lexer::new(text);
  let Ok(tok0) = lexer.next_token() else {
    return Ok(None);
  };
  if !is_unquoted_word(&tok0, word::SET) {
    return Ok(None);
  }
  let Ok(tok1) = lexer.next_token() else {
    return Ok(None);
  };
  if !is_unquoted_word(&tok1, word::SCHEMA) {
    return Ok(None);
  }
  let tok2 = lexer
    .next_token()
    .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
  if matches!(tok2.tag(), Tag::Eof | Tag::Semicolon) {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "SET SCHEMA requires a schema name",
    ));
  }
  let Some(name) = lex_ident_name(&tok2).filter(|name| !name.is_empty()) else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      format!("invalid schema name in \"{}\"", text.trim()),
    ));
  };
  let tok3 = lexer
    .next_token()
    .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
  if !matches!(tok3.tag(), Tag::Eof | Tag::Semicolon) {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      format!("syntax error near \"{}\"", tok3.span.slice(text)),
    ));
  }
  Ok(Some(name.to_owned()))
}

pub(super) type ChildRowPair = (Vec<u8>, Vec<(ColId, OwnedDatum)>);
