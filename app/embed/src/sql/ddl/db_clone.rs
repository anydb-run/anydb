//! Template database cloning for `CREATE DATABASE ... TEMPLATE ...`.

use anydb_base::{DatabaseId, EngineKind, IndexId, TableId, TenantId};
use ihash::{HashMap, HashMapExt};

use super::{
  context::{PluginDdl, SCAN_LIMIT},
  extension::install_builtin_scope,
  prelude::*,
  routine::persist_routine_obj,
};
#[cfg(not(feature = "mock"))]
use crate::error::Error as EmbedError;
use crate::{
  engine::{DefaultAclKey, DefaultAclPayload, TableAclPayload},
  sql::exec_bridge::row_handle_for_insert,
};

/// Copies schemas, enums, sequences, tables (+ rows), views, extensions and routines
/// from `src_db_id` into the newly created `dst_db_id`.
pub(super) async fn clone_database_from_template(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  dst_owner_role_id: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let tenant_id = auth.tenant_id;
  let dst_auth = SessionIdentity {
    db_id: dst_db_id,
    role_id: dst_owner_role_id,
    ..auth.clone()
  };

  clone_schemas(
    engine,
    tenant_id,
    src_db_id,
    dst_db_id,
    dst_owner_role_id,
    budget,
  )
  .await?;
  clone_enums(engine, tenant_id, src_db_id, dst_db_id, budget).await?;
  clone_sequences(engine, tenant_id, src_db_id, dst_db_id, budget).await?;
  let table_map = clone_tables(
    engine,
    tenant_id,
    src_db_id,
    dst_db_id,
    dst_owner_role_id,
    budget,
  )
  .await?;
  clone_views(engine, tenant_id, src_db_id, dst_db_id, &table_map, budget).await?;
  clone_extensions(engine, &dst_auth, tenant_id, src_db_id, budget).await?;
  clone_routines(engine, &dst_auth, tenant_id, src_db_id, dst_db_id, budget).await?;
  clone_acl_state(engine, tenant_id, src_db_id, dst_db_id, &table_map, budget).await?;
  engine.bump_catalog_epoch();
  Ok(())
}

async fn clone_acl_state(
  engine: &EngineCtx,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  table_map: &HashMap<TableId, TableId>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let is_strict = engine.acl.borrow().is_db_acl_strict(tenant_id, src_db_id);
  if is_strict {
    engine.acl.borrow_mut().mark_db_strict(tenant_id, dst_db_id);
    catalog_store::persist_db_acl_strict(&engine.catalog, tenant_id, dst_db_id, budget)
      .await
      .map_err(store_diag)?;
  }
  for (&old_id, &new_id) in table_map {
    let entries = engine
      .acl
      .borrow()
      .table_acl_entries_for(tenant_id, src_db_id, old_id);
    for (role_id, bits) in entries {
      let total = engine
        .acl
        .borrow_mut()
        .grant_table_priv(tenant_id, dst_db_id, new_id, role_id, bits);
      let payload = TableAclPayload {
        table_id: new_id,
        role_id,
        bits: total,
      };
      catalog_store::persist_table_acl(&engine.catalog, tenant_id, dst_db_id, &payload, budget)
        .await
        .map_err(store_diag)?;
    }
  }
  let def_entries = engine
    .acl
    .borrow()
    .default_acl_entries_for_db(tenant_id, src_db_id);
  for entry in def_entries {
    let total = engine.acl.borrow_mut().grant_default_priv(
      DefaultAclKey {
        tenant_id,
        db_id: dst_db_id,
        owner_id: entry.owner_id,
        schema_id: entry.schema_id,
        obj_kind: entry.obj_kind,
        grantee_id: entry.grantee_id,
      },
      entry.bits,
    );
    let payload = DefaultAclPayload {
      bits: total,
      ..entry
    };
    catalog_store::persist_default_acl(&engine.catalog, tenant_id, dst_db_id, &payload, budget)
      .await
      .map_err(store_diag)?;
  }
  Ok(())
}

async fn clone_schemas(
  engine: &EngineCtx,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  dst_owner_role_id: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_li: Vec<SchemaMeta> = engine
    .dir
    .borrow()
    .schema_li(tenant_id, src_db_id)
    .cloned()
    .collect();
  for mut schema in schema_li {
    schema.db_id = dst_db_id;
    schema.owner_role_id = dst_owner_role_id;
    catalog_store::persist_schema_row(&engine.catalog, tenant_id, &schema, budget)
      .await
      .map_err(store_diag)?;
    engine.dir.borrow_mut().insert_schema(tenant_id, schema);
  }
  Ok(())
}

async fn clone_enums(
  engine: &EngineCtx,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let enum_li: Vec<EnumTypeMeta> = engine
    .dir
    .borrow()
    .enum_li(tenant_id, src_db_id)
    .cloned()
    .collect();
  for mut item in enum_li {
    item.pg_oid = engine
      .alloc_oid(tenant_id, dst_db_id, budget)
      .await
      .map_err(store_diag)?;
    item.array_oid = engine
      .alloc_oid(tenant_id, dst_db_id, budget)
      .await
      .map_err(store_diag)?;
    catalog_store::persist_enum_row(&engine.catalog, tenant_id, dst_db_id, &item, budget)
      .await
      .map_err(store_diag)?;
    engine
      .dir
      .borrow_mut()
      .insert_enum(tenant_id, dst_db_id, item);
  }
  Ok(())
}

async fn clone_sequences(
  engine: &EngineCtx,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let seq_li: Vec<SequenceEntry> = engine
    .dir
    .borrow()
    .sequence_li(tenant_id, src_db_id)
    .cloned()
    .collect();
  for mut entry in seq_li {
    entry.meta.pg_oid = engine
      .alloc_oid(tenant_id, dst_db_id, budget)
      .await
      .map_err(store_diag)?;
    catalog_store::persist_sequence_row(&engine.catalog, tenant_id, dst_db_id, &entry, budget)
      .await
      .map_err(store_diag)?;
    if entry.current_val != 0 || entry.meta.start != 1 {
      let base_val = if entry.called {
        entry.current_val
      } else {
        entry.meta.start.saturating_sub(1)
      };
      let (key, kind) = engine
        .sequence_auto_key(
          tenant_id,
          dst_db_id,
          entry.meta.schema_id,
          entry.meta.name.as_str(),
          entry.meta.pg_oid,
        )
        .map_err(store_diag)?;
      engine
        .auto_id
        .force_rebase_budget(key, kind, base_val, budget)
        .await
        .map_err(store_diag)?;
    }
    engine
      .dir
      .borrow_mut()
      .insert_sequence(tenant_id, dst_db_id, entry);
  }
  Ok(())
}

async fn clone_tables(
  engine: &EngineCtx,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  dst_owner_role_id: RoleId,
  budget: TimeoutBudget,
) -> PgResult<HashMap<TableId, TableId>> {
  let table_li: Vec<(String, EmbedTable)> = engine
    .dir
    .borrow()
    .table_li(tenant_id, src_db_id)
    .map(|(name, embed)| (name.to_owned(), embed.clone()))
    .collect();
  let mut id_map = HashMap::with_capacity(table_li.len());
  for (table_name, embed) in table_li {
    let mut index_li = Vec::with_capacity(embed.meta.index_li.len());
    for mut idx in embed.meta.index_li.clone() {
      let idx_oid = engine
        .alloc_oid(tenant_id, dst_db_id, budget)
        .await
        .map_err(store_diag)?;
      idx.pg_oid = idx_oid;
      idx.index_id = IndexId::new(u64::from(idx_oid));
      index_li.push(idx);
    }
    let dst_meta = engine
      .create_table_with_ext(
        tenant_id,
        dst_db_id,
        CreateTableSpec {
          schema_id: embed.meta.schema_id,
          name: table_name.clone(),
          column_li: embed.meta.column_li.clone(),
          constraint_li: embed.meta.constraint_li.clone(),
          index_li,
          owner: dst_owner_role_id,
          temporary: embed.meta.temporary,
          unlogged: embed.meta.unlogged,
        },
        TableExt {
          identity_col: embed.identity_col,
          fk_li: &embed.fk_li,
        },
        budget,
      )
      .await
      .map_err(store_diag)?;
    id_map.insert(embed.meta.table_id, dst_meta.table_id);

    copy_table_rows(engine, &embed.meta, &dst_meta, budget).await?;

    engine.dir.borrow_mut().insert_table(
      tenant_id,
      dst_db_id,
      table_name,
      EmbedTable {
        meta: dst_meta,
        identity_col: embed.identity_col,
        policy_li: embed.policy_li,
        fk_li: embed.fk_li,
      },
    );
  }
  Ok(id_map)
}

async fn copy_table_rows(
  engine: &EngineCtx,
  src_meta: &TableMeta,
  dst_meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let src_store = TableStore::new(src_meta.clone(), handle_col(src_meta)).map_err(store_diag)?;
  let dst_store = TableStore::new(dst_meta.clone(), handle_col(dst_meta)).map_err(store_diag)?;
  let projection = src_store.full_projection();
  let cfg = SqlTxnCfg::new().with_budget(budget);
  let mut txn = open_ephemeral_txn(engine, cfg).await?;
  let pair_li = pinned(|| src_store.scan(&mut txn, None, None, SCAN_LIMIT, &projection))
    .await
    .map_err(store_diag)?;
  if !pair_li.is_empty() {
    for (_, value_li) in pair_li {
      let handle = row_handle_for_insert(engine, dst_meta, &value_li, budget).await?;
      dst_store
        .insert(&mut txn, &handle, &value_li)
        .map_err(store_diag)?;
    }
    txn.commit().await.map_err(store_diag)?;
  }
  Ok(())
}

async fn open_ephemeral_txn(engine: &EngineCtx, cfg: SqlTxnCfg) -> PgResult<SqlTxn> {
  match &engine.real_client {
    Some(client) => SqlTxn::begin_tikv(client.clone(), cfg)
      .await
      .map_err(store_diag),
    #[cfg(feature = "mock")]
    None => SqlTxn::begin_mock(engine.cluster.clone(), engine.keyspace.clone(), cfg)
      .await
      .map_err(store_diag),
    #[cfg(not(feature = "mock"))]
    None => Err(store_diag(EmbedError::Config(String::from(
      "no TiKV client is attached to this engine",
    )))),
  }
}

async fn clone_views(
  engine: &EngineCtx,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  table_map: &HashMap<TableId, TableId>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let view_li: Vec<ViewEntry> = engine
    .dir
    .borrow()
    .view_li(tenant_id, src_db_id)
    .cloned()
    .collect();
  for mut entry in view_li {
    entry.meta.view_id = engine
      .alloc_view_id(tenant_id, dst_db_id, budget)
      .await
      .map_err(store_diag)?;
    entry.backing_table = entry
      .backing_table
      .and_then(|old_id| table_map.get(&old_id).copied());
    catalog_store::persist_view_row(&engine.catalog, tenant_id, dst_db_id, &entry, budget)
      .await
      .map_err(store_diag)?;
    engine
      .dir
      .borrow_mut()
      .insert_view(tenant_id, dst_db_id, entry);
  }
  Ok(())
}

async fn clone_extensions(
  engine: &EngineCtx,
  dst_auth: &SessionIdentity,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let installed = {
    let reg = engine.plugin_reg.borrow();
    engine
      .plugin_host
      .installed_extension_li(&reg, tenant_id, src_db_id)
  };
  for ext in installed {
    if !engine
      .plugin_host
      .is_ext_installed(tenant_id, src_db_id, &ext.name)
    {
      continue;
    }
    let has_builtin = engine.plugin_reg.borrow().has_builtin(&ext.name);
    if !has_builtin {
      continue;
    }
    let pext = PersistedExtension {
      name: ext.name.clone(),
      schema: ext.schema.clone(),
      version: ext.version.clone(),
      relocatable: ext.relocatable,
      comment: ext.comment.clone(),
      from_native_abi: false,
    };
    install_builtin_scope(
      PluginDdl {
        engine,
        auth: dst_auth,
        txn: None,
        budget,
      },
      &ext.name,
      InstallExtOpt {
        schema: Some(pext.schema.as_str()),
        version: Some(pext.version.as_str()),
        if_not_exists: true,
        cascade: true,
      },
      &pext,
    )
    .await?;
  }
  Ok(())
}

async fn clone_routines(
  engine: &EngineCtx,
  dst_auth: &SessionIdentity,
  tenant_id: TenantId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  for (_, src) in engine.tier2.pl_function_src_li(tenant_id, src_db_id) {
    let sig_text = engine
      .tier2
      .register_function_sig(tenant_id, dst_db_id, &src, true)
      .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    persist_routine_obj(engine, dst_auth, &sig_text, &src, budget).await?;
  }
  for routine in engine.tier2.sql_function_li(tenant_id, src_db_id) {
    let src = routine.src.clone();
    let sig_text = engine
      .tier2
      .register_sql_function_sig(tenant_id, dst_db_id, routine, true)
      .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
    persist_routine_obj(engine, dst_auth, &sig_text, &src, budget).await?;
  }
  Ok(())
}

/// Ensures `tenant_store` has a role record using the engine kind constant.
pub(super) async fn resolve_role_by_name(
  engine: &EngineCtx,
  tenant_id: TenantId,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<anydb_tenant::TenantRole> {
  engine
    .tenant_store()
    .map_err(store_diag)?
    .get_role_by_name(tenant_id, EngineKind::Pg, name, budget)
    .await
    .map_err(store_diag)?
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("role \"{name}\" does not exist"),
      )
      .into()
    })
}
