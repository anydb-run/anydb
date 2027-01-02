//! `ALTER VIEW` / `ALTER MATERIALIZED VIEW` execution with atomic rename and full clause validation (`GV6_124`).

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::{
  super::{
    acl_check::require_role_schema_create,
    acl_object::effective_obj_owner,
    acl_owner::resolve_owner_target,
    acl_owner_to::require_object_owner,
    context::{DdlCtx, node_list_part_li, resolve_object_schema},
    database_role::require_table_owner,
    parse_util::node_list_name,
    prelude::*,
  },
  is_rename_column_clause, rename_to_target,
};
use crate::engine::{ObjAclKind, ObjOwnerPayload, OrgId, RoleId};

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
  let Some((schema_id, initial_name)) =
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

  // Parse and pre-validate every clause before mutating any persistent or
  // in-memory state so compound statements are strictly all-or-nothing.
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
  if action_plan.is_empty() {
    return Ok(());
  }

  let initial_entry = {
    let dir = engine.catalog.dir.borrow();
    dir
      .view_in(org, db, schema_id, &initial_name)
      .cloned()
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("view \"{initial_name}\" does not exist"),
        )
      })?
  };
  let initial_view_owner = effective_obj_owner(
    engine,
    org,
    db,
    ObjAclKind::View,
    u64::from(initial_entry.meta.view_id),
    schema_id,
  )
  .ok_or_else(|| {
    PgDiag::new(
      "3F000",
      format!("schema of object \"{initial_name}\" does not exist"),
    )
  })?;
  let backing_embed = if let Some(backing_id) = initial_entry.backing_table {
    let embed = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(org, db, backing_id)
      .cloned()
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_OBJECT,
          "backing relation of the materialized view does not exist",
        )
      })?;
    Some(embed)
  } else {
    None
  };

  let mut sim_name = initial_name.clone();
  let mut final_owner: Option<RoleId> = None;
  for step in &action_plan {
    match step {
      ValidatedViewAction::Owner(owner_name) => {
        let new_owner = resolve_owner_target(engine, auth, owner_name, budget).await?;
        if let Some(ref backing) = backing_embed {
          require_object_owner(auth, backing.meta.owner, backing.meta.name.as_str())?;
        } else {
          require_object_owner(auth, initial_view_owner, &sim_name)?;
        }
        require_role_schema_create(engine, auth, schema_id, new_owner, budget).await?;
        final_owner = Some(new_owner);
      }
      ValidatedViewAction::Rename(new_name) => {
        require_object_owner(auth, initial_view_owner, &sim_name)?;
        if let Some(ref backing) = backing_embed {
          require_table_owner(
            auth,
            backing.meta.owner,
            backing.meta.name.as_str(),
            "alter materialized view",
          )?;
        }
        if new_name != &sim_name {
          if new_name != &initial_name {
            let dir = engine.catalog.dir.borrow();
            if dir.view_in(org, db, schema_id, new_name).is_some()
              || dir.table_in(org, db, schema_id, new_name).is_some()
            {
              return Err(pg_error(
                SQLSTATE_DUPLICATE_TABLE,
                format!("relation \"{new_name}\" already exists"),
              ));
            }
          }
          sim_name = new_name.clone();
        }
      }
    }
  }

  let renamed = sim_name != initial_name;
  let next_entry = if renamed {
    let mut entry = initial_entry.clone();
    entry.meta.name = LocalHipStr::from(sim_name.as_str());
    // `put_view` atomically updates both the view descriptor row and the
    // name index inside one KV transaction without a delete window.
    catalog_store::persist_view_row(&engine.catalog.kv, org, db, &entry, budget)
      .await
      .map_err(store_diag)?;
    Some(entry)
  } else {
    None
  };

  if let Some(new_owner) = final_owner {
    let mut updated_backing = backing_embed.clone();
    if let Some(ref mut backing) = updated_backing {
      backing.meta.owner = new_owner;
      if let Err(err) = engine
        .persist_table_meta_with_part(org, db, &backing.meta, None, budget)
        .await
        .map_err(store_diag)
      {
        if renamed
          && let Err(rollback_err) =
            catalog_store::persist_view_row(&engine.catalog.kv, org, db, &initial_entry, budget)
              .await
        {
          log::error!(
            "ALTER VIEW rename rollback failed after backing owner error {err:?}: {rollback_err:?}"
          );
        }
        return Err(err);
      }
    }
    let payload = ObjOwnerPayload {
      kind: ObjAclKind::View,
      obj_id: u64::from(initial_entry.meta.view_id),
      owner_role_id: new_owner,
    };
    if let Err(err) =
      catalog_store::persist_obj_owner(&engine.catalog.kv, org, db, &payload, budget)
        .await
        .map_err(store_diag)
    {
      if let Some(ref old_backing) = backing_embed
        && let Err(rollback_err) = engine
          .persist_table_meta_with_part(org, db, &old_backing.meta, None, budget)
          .await
      {
        log::error!(
          "ALTER VIEW backing owner rollback failed after error {err:?}: {rollback_err:?}"
        );
      }
      if renamed
        && let Err(rollback_err) =
          catalog_store::persist_view_row(&engine.catalog.kv, org, db, &initial_entry, budget).await
      {
        log::error!(
          "ALTER VIEW rename rollback failed after owner error {err:?}: {rollback_err:?}"
        );
      }
      return Err(err);
    }
    if let Some(backing) = updated_backing
      && let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
        org,
        db,
        backing.meta.schema_id,
        backing.meta.name.as_str(),
      )
    {
      slot.meta = backing.meta;
    }
    engine.catalog.acl.borrow_mut().set_obj_owner(
      org,
      db,
      ObjAclKind::View,
      u64::from(initial_entry.meta.view_id),
      new_owner,
    );
    engine.bump_catalog_epoch(org, db, None);
  }

  if let Some(entry) = next_entry {
    let mut dir = engine.catalog.dir.borrow_mut();
    dir.drop_view_in(org, db, schema_id, &initial_name);
    dir.insert_view(org, db, entry);
  }
  Ok(())
}
