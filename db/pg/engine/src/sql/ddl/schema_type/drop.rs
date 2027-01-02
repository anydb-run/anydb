//! Schema drop execution and dependent object cleanup.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;

use super::super::{
  acl_owner_to::{purge_obj_acl_and_owner, require_object_owner},
  context::{PluginDdl, check_schema_name},
  extension_drop::drop_extension_scope,
  prelude::*,
  storage::{drop_one_table_in, stage_partition_detach},
};
use crate::engine::{ObjAclKind, OrgId};

#[inline(never)]
pub(in crate::sql::ddl) async fn drop_schema<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  name: &str,
  stmt: &DropStmt,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if check_schema_name(name).is_err() {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because it is required by the database system"),
    ));
  }
  if name.eq_ignore_ascii_case("public") {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "cannot drop schema public because it is required by the database system",
    ));
  }
  let (schema_id, schema_owner, table_li, view_li, sequence_li, enum_li) = {
    let dir = engine.catalog.dir.borrow();
    let Some(schema) = dir
      .schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        name,
      )
      .cloned()
    else {
      if stmt.if_exists {
        return Ok(());
      }
      return Err(pg_error(
        "3F000",
        format!("schema \"{name}\" does not exist"),
      ));
    };
    let schema_id = schema.schema_id;
    if schema_id == DEFAULT_SCHEMA_ID {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "cannot drop schema public because it is required by the database system",
      ));
    }
    let table_li: Vec<(TableId, String)> = dir
      .table_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|(_, table)| table.meta.schema_id == schema_id)
      .map(|(table_name, table)| (table.meta.table_id, table_name.to_owned()))
      .collect();
    let view_li: Vec<(String, u64)> = dir
      .view_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| (entry.meta.name.to_string(), u64::from(entry.meta.view_id)))
      .collect();
    let sequence_li: Vec<(String, u64)> = dir
      .sequence_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|entry| entry.meta.schema_id == schema_id)
      .map(|entry| {
        (
          entry.meta.name.to_string(),
          u64::from(entry.meta.pg_oid.get()),
        )
      })
      .collect();
    let enum_li: Vec<(String, u64)> = dir
      .enum_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
      )
      .filter(|item| item.schema_id == schema_id)
      .map(|item| (item.name.to_string(), u64::from(item.pg_oid)))
      .collect();
    (
      schema_id,
      schema.owner_role_id,
      table_li,
      view_li,
      sequence_li,
      enum_li,
    )
  };
  require_object_owner(auth, schema_owner, name)?;
  let routine_meta_li = engine.tier2.routine_meta_li_for_schema(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
  );
  let ext_li = engine.plugin.host.ext_li_in_schema(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
  );
  let c_func_li = engine.plugin.host.c_func_li_in_schema(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
  );
  let non_empty = !table_li.is_empty()
    || !view_li.is_empty()
    || !sequence_li.is_empty()
    || !enum_li.is_empty()
    || !routine_meta_li.is_empty()
    || !ext_li.is_empty()
    || !c_func_li.is_empty();
  if non_empty && stmt.behavior != Some(DropBehavior::Cascade) {
    return Err(pg_error(
      "2BP01",
      format!("cannot drop schema {name} because other objects depend on it"),
    ));
  }
  if !ext_li.is_empty() && !auth.is_superuser && !auth.is_system {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "permission denied to drop extension",
    ));
  }
  for (table_id, table_name) in &table_li {
    // Resolve descendants by logical table id so a child in another schema is
    // dropped by its exact qualified name.
    let mut child_route_li = Vec::new();
    let mut stack = engine.tier2.partition_child_li(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      *table_id,
    );
    while let Some(route) = stack.pop() {
      let child_id = TableId::new(route.table_id);
      if engine.tier2.is_partitioned(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_id,
      ) {
        stack.extend(engine.tier2.partition_child_li(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          child_id,
        ));
      }
      child_route_li.push(route);
    }
    stage_partition_detach(engine, auth, *table_id, budget).await?;
    let _dropped = drop_one_table_in(engine, auth, schema_id, table_name, budget).await?;
    for route in child_route_li {
      let child_id = TableId::new(route.table_id);
      let child = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          child_id,
        )
        .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string()));
      if let Some((child_schema, child_name)) = child {
        stage_partition_detach(engine, auth, child_id, budget).await?;
        let _child_dropped =
          drop_one_table_in(engine, auth, child_schema, &child_name, budget).await?;
      }
    }
    engine.tier2.drop_partition_scheme(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      *table_id,
    );
    engine.tier2.detach_partition_child_parent(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      *table_id,
    );
  }
  // Commit the schema-row and owned-object deletion before mutating in-memory
  // directory state.
  engine
    .catalog
    .kv
    .delete_schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      schema_id,
      budget,
    )
    .await
    .map_err(store_diag)?;
  engine.tier2.drop_schema_routine_li(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    schema_id,
  );
  for (ext_name, _) in ext_li {
    drop_extension_scope(
      PluginDdl {
        engine,
        auth,
        txn: plugin_txn,
        budget,
      },
      None,
      &ext_name,
      false,
    )
    .await?;
  }
  let scope = engine.plugin_scope_for_tenant(auth.tenant_id, DatabaseId::new(auth.db_id.get()));
  for (func_name, _) in c_func_li {
    if !engine.plugin.host.other_db_c_func_reference(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &func_name,
    ) {
      engine.plugin.host.remove_c_func(scope, &func_name);
    }
    let _taken = engine.plugin.host.take_c_func_meta(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      &func_name,
    );
  }
  if plugin_txn.is_none() {
    let mut reg = engine.plugin.reg.borrow_mut();
    engine.plugin.host.unload_scope_if_idle(scope, &mut reg);
  }
  for (_, obj_id) in &view_li {
    purge_obj_acl_and_owner(engine, auth, ObjAclKind::View, *obj_id, budget).await;
  }
  for (_, obj_id) in &sequence_li {
    purge_obj_acl_and_owner(engine, auth, ObjAclKind::Sequence, *obj_id, budget).await;
  }
  for (_, obj_id) in &enum_li {
    purge_obj_acl_and_owner(engine, auth, ObjAclKind::Type, *obj_id, budget).await;
  }
  purge_obj_acl_and_owner(engine, auth, ObjAclKind::Schema, schema_id.get(), budget).await;
  {
    let mut dir = engine.catalog.dir.borrow_mut();
    for (view_name, _) in &view_li {
      dir.drop_view_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        view_name,
      );
    }
    for (sequence_name, _) in &sequence_li {
      dir.drop_sequence_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        sequence_name,
      );
    }
    for (enum_name, _) in &enum_li {
      dir.drop_enum_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        schema_id,
        enum_name,
      );
    }
    dir.drop_schema(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      name,
    );
  }
  Ok(())
}
