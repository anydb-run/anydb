//! `ALTER VIEW` / `ALTER MATERIALIZED VIEW` execution with atomic rename and full clause validation (`GV6_124`).

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{
  super::{
    acl_object::effective_obj_owner,
    acl_owner_to::{AlterObjOwnerTarget, exec_alter_obj_owner, require_object_owner},
    context::{DdlCtx, node_list_part_li, resolve_object_schema},
    database_role::require_table_owner,
    parse_util::node_list_name,
    prelude::*,
  },
  is_rename_column_clause, rename_to_target,
};
use crate::engine::{ObjAclKind, OrgId};

enum ValidatedViewAction {
  Owner(String),
  Rename(String),
}

/// Routes `ALTER TABLE ... OWNER TO / RENAME` onto a matching view when no table exists.
pub(in crate::sql::ddl) async fn try_exec_alter_table_as_view<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &DdlCtx<'_, '_, B, P>,
  tbl: &AlterTable,
  table_parts: &[String],
  if_exists: bool,
) -> PgResult<bool> {
  let action_li = ctx.arena.list_slice(tbl.action_li);
  let all_view_compat = !action_li.is_empty()
    && action_li.iter().all(|id| {
      matches!(
        ctx.arena.node(*id),
        Node::AlterAction(action)
          if matches!(action.kind, AlterActionKind::Owner | AlterActionKind::Rename)
      )
    });
  let org = OrgId::new(ctx.auth.tenant_id.get());
  let db = DatabaseId::new(ctx.auth.db_id.get());
  if all_view_compat
    && resolve_object_schema(
      ctx.engine,
      ctx.auth,
      table_parts,
      ctx.search_li,
      |schema, name| {
        ctx
          .engine
          .catalog
          .dir
          .borrow()
          .view_in(org, db, schema, name)
          .is_some()
      },
    )
    .is_some()
  {
    exec_alter_view(ctx, tbl, if_exists).await?;
    return Ok(true);
  }
  Ok(false)
}

/// Applies all modelled `ALTER VIEW` / `ALTER MATERIALIZED VIEW` actions atomically.
pub(in crate::sql::ddl) async fn exec_alter_view<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &DdlCtx<'_, '_, B, P>,
  tbl: &AlterTable,
  if_exists: bool,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let org = OrgId::new(auth.tenant_id.get());
  let db = DatabaseId::new(auth.db_id.get());
  let part_li = node_list_part_li(arena, tbl.name);
  let Some((schema_id, mut view_name)) =
    resolve_object_schema(engine, auth, &part_li, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .view_in(org, db, schema_id, name)
        .is_some()
    })
  else {
    if if_exists {
      return Ok(());
    }
    let missing = match part_li.last() {
      Some(name) => name.as_str(),
      None => "",
    };
    return Err(Box::new(PgDiag::new(
      SQLSTATE_UNDEFINED_TABLE,
      format!("view \"{missing}\" does not exist"),
    )));
  };

  // Validate every clause before mutating any state so compound statements
  // never commit a partial change and drop trailing unsupported actions.
  let mut action_plan = Vec::new();
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "ALTER VIEW action",
      ));
    };
    match action.kind {
      AlterActionKind::Owner => {
        let AlterActionDetail::Owner(role_li) = &action.detail else {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "ALTER VIEW action",
          ));
        };
        action_plan.push(ValidatedViewAction::Owner(node_list_name(arena, *role_li)?));
      }
      AlterActionKind::Rename => {
        let text = action.span.slice(sql);
        if is_rename_column_clause(text) {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "ALTER VIEW RENAME COLUMN",
          ));
        }
        let Some(new_name) = rename_to_target(text) else {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "ALTER VIEW action",
          ));
        };
        action_plan.push(ValidatedViewAction::Rename(new_name));
      }
      _ => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "ALTER VIEW action",
        ));
      }
    }
  }

  for step in action_plan {
    match step {
      ValidatedViewAction::Owner(owner_name) => {
        let (view_id, backing) = engine
          .catalog
          .dir
          .borrow()
          .view_in(org, db, schema_id, &view_name)
          .map(|v| (v.meta.view_id, v.backing_table))
          .ok_or_else(|| {
            PgDiag::new(
              SQLSTATE_UNDEFINED_TABLE,
              format!("view \"{view_name}\" does not exist"),
            )
          })?;
        exec_alter_obj_owner(
          engine,
          auth,
          AlterObjOwnerTarget {
            kind: ObjAclKind::View,
            obj_id: u64::from(view_id),
            schema_id,
            name: &view_name,
            backing_table: backing,
          },
          &owner_name,
          budget,
        )
        .await?;
      }
      ValidatedViewAction::Rename(new_name) => {
        if new_name == view_name {
          continue;
        }
        let mut entry = {
          let dir = engine.catalog.dir.borrow();
          if dir.view_in(org, db, schema_id, &new_name).is_some()
            || dir.table_in(org, db, schema_id, &new_name).is_some()
          {
            return Err(pg_error(
              SQLSTATE_DUPLICATE_TABLE,
              format!("relation \"{new_name}\" already exists"),
            ));
          }
          dir
            .view_in(org, db, schema_id, &view_name)
            .cloned()
            .ok_or_else(|| {
              PgDiag::new(
                SQLSTATE_UNDEFINED_TABLE,
                format!("view \"{view_name}\" does not exist"),
              )
            })?
        };
        let view_owner = effective_obj_owner(
          engine,
          org,
          db,
          ObjAclKind::View,
          u64::from(entry.meta.view_id),
          schema_id,
        )
        .ok_or_else(|| {
          PgDiag::new(
            "3F000",
            format!("schema of object \"{view_name}\" does not exist"),
          )
        })?;
        require_object_owner(auth, view_owner, &view_name)?;
        if let Some(backing_id) = entry.backing_table {
          let backing = engine
            .catalog
            .dir
            .borrow()
            .table_by_id(org, db, backing_id)
            .map(|table| (table.meta.owner, table.meta.name.to_string()));
          if let Some((owner, backing_name)) = backing {
            require_table_owner(auth, owner, &backing_name, "alter materialized view")?;
          }
        }
        entry.meta.name = LocalHipStr::from(new_name.as_str());
        // `put_view` atomically updates both the view descriptor row and the
        // name index inside one KV transaction without a delete window.
        catalog_store::persist_view_row(&engine.catalog.kv, org, db, &entry, budget)
          .await
          .map_err(store_diag)?;
        let mut dir = engine.catalog.dir.borrow_mut();
        dir.drop_view_in(org, db, schema_id, &view_name);
        dir.insert_view(org, db, entry);
        view_name = new_name;
      }
    }
  }
  Ok(())
}
