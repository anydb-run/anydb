//! `DROP ORG` and the shared per-database physical teardown.

use anydb_base::DatabaseId;
use anydb_kv::KvClient;

use super::{drain_db_session_li, require_superuser, terminate_db_session_li};
use crate::{
  engine::ObjAclKind,
  sql::ddl::{context::node_id_part_li, prelude::*, storage::drop_one_table_in},
};

/// Drops one org and every database it owns.
///
/// An org is a cluster-wide object, so only a cluster superuser may drop it.
/// Every database is torn down with the same path as `DROP DATABASE`, then the
/// org control-plane rows are deleted in one transaction.
pub(crate) async fn exec_drop_org<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  arena: &AstArena<'_>,
  drop: &DropStmt,
  budget: TimeoutBudget,
) -> PgResult<()> {
  require_superuser(auth, "drop org")?;
  for &node_id in arena.list_slice(drop.name_li) {
    let parts = node_id_part_li(arena, node_id);
    let Some(name) = parts.last().cloned() else {
      continue;
    };
    let org_li = engine
      .org_store()
      .map_err(engine_diag)?
      .list_org_li(budget)
      .await
      .map_err(|err| engine_diag(err.into()))?;
    let Some(meta) = org_li
      .into_iter()
      .find(|meta| meta.name.as_str().eq_ignore_ascii_case(&name))
    else {
      if drop.if_exists {
        continue;
      }
      return Err(pg_error(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("org \"{name}\" does not exist"),
      ));
    };
    let org_id = meta.org_id;
    if org_id == auth.org_id {
      return Err(pg_error(
        SQLSTATE_OBJECT_IN_USE,
        "cannot drop the currently open org",
      ));
    }
    engine
      .ensure_org_dbs_loaded(org_id, budget)
      .await
      .map_err(engine_diag)?;
    let db_id_li: Vec<DatabaseId> = engine
      .catalog
      .dir
      .borrow()
      .database_li(org_id)
      .map(|(_, db_id)| db_id)
      .collect();
    let org_auth = SessionIdentity {
      org_id,
      ..auth.clone()
    };
    for db_id in db_id_li {
      terminate_db_session_li(engine, org_id, db_id, budget).await;
      drain_db_session_li(engine, org_id, db_id, budget).await;
      drop_database_by_id(engine, &org_auth, db_id, budget).await?;
    }
    engine
      .org_store()
      .map_err(engine_diag)?
      .delete_org(org_id, budget)
      .await
      .map_err(|err| engine_diag(err.into()))?;
  }
  Ok(())
}

/// Physically removes one already-resolved and drained database.
///
/// The caller owns the session checks and the drop fence, so an org-wide drop
/// can reuse the exact per-database teardown of `DROP DATABASE`.
pub(crate) async fn drop_database_by_id<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  engine
    .ensure_db_loaded(auth.org_id, db_id, budget)
    .await
    .map_err(engine_diag)?;

  let (table_name_li, sub_name_li) = {
    let dir = engine.catalog.dir.borrow();
    let table_name_li: Vec<String> = dir
      .table_li(auth.org_id, db_id)
      .map(|(table_name, _)| table_name.to_owned())
      .collect();
    let sub_name_li: Vec<String> = dir
      .subscription_li(auth.org_id, db_id)
      .map(|entry| entry.name.clone())
      .collect();
    (table_name_li, sub_name_li)
  };
  for sub_name in &sub_name_li {
    engine.stop_subscription(auth.org_id, db_id, sub_name);
  }
  let db_auth = SessionIdentity {
    db_id,
    ..auth.clone()
  };
  for table_name in &table_name_li {
    let target = engine
      .catalog
      .dir
      .borrow()
      .table(auth.org_id, db_id, table_name)
      .map(|entry| entry.meta.schema_id);
    let Some(schema_id) = target else {
      continue;
    };
    let mut child_route_li = Vec::new();
    let mut stack = engine
      .tier2
      .partition_child_li(auth.org_id, db_id, table_name);
    while let Some(route) = stack.pop() {
      if engine
        .tier2
        .is_partitioned(auth.org_id, db_id, &route.child_name)
      {
        stack.extend(
          engine
            .tier2
            .partition_child_li(auth.org_id, db_id, &route.child_name),
        );
      }
      child_route_li.push(route);
    }
    for route in child_route_li {
      let child = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(auth.org_id, db_id, TableId::new(route.table_id))
        .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
      if let Some((child_schema, child_name)) = child {
        let _ = drop_one_table_in(engine, &db_auth, child_schema, &child_name, budget).await?;
      }
    }
    let _ = drop_one_table_in(engine, &db_auth, schema_id, table_name, budget).await?;
    engine
      .tier2
      .drop_partition_scheme(auth.org_id, db_id, table_name);
    engine
      .tier2
      .detach_partition_child_parent(auth.org_id, db_id, table_name);
  }

  let _ = catalog_store::delete_obj_acl(
    &engine.catalog.kv,
    auth.org_id,
    db_id,
    ObjAclKind::Database,
    db_id.get(),
    budget,
  )
  .await;
  engine.catalog.acl.borrow_mut().drop_obj_acl(
    auth.org_id,
    db_id,
    ObjAclKind::Database,
    db_id.get(),
  );
  let drop_ts = engine
    .catalog
    .kv
    .delete_database_ts(auth.org_id, db_id, budget)
    .await
    .map_err(|err| engine_diag(err.into()))?;
  // A concurrent recreate may have advanced the existence fence across the
  // delete await; its local objects must not be evicted by this older drop.
  super::rollback::evict_dropped_db(engine, auth.org_id, db_id, drop_ts);
  engine.invalidate_org_cache(auth.org_id);
  Ok(())
}
