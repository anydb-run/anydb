//! Template database cloning for `CREATE DATABASE ... TEMPLATE ...`.

use core::mem::take;

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::{DatabaseId, IndexId, OrgId, TableId, tso_to_hlc_u64};
use anydb_catalog::autoid_key;
use anydb_spi_kv::KvStore;
use anydb_spi_type::{DatabaseId as AnydbSpiTypeDatabaseId, PrincipalId};
use ihash::{HashMap, HashMapExt};

pub(super) use super::db_clone_acl::{resolve_database_id, resolve_role_by_name};
use super::{
  db_clone_acl::{CloneIdMap, clone_acl_state},
  prelude::*,
};
use crate::{
  engine,
  engine::{SequenceEntry, auto_id_key_for_column},
  sql::{dml_host::scan::TablePageCursor, exec_bridge::row_handle_for_insert},
};

mod ext_routine;
use ext_routine::{clone_extension_li, clone_routine_li};

/// Copies schemas, enums, tables (+ rows), sequences, views, extensions and routines
/// from `src_db_id` into the newly created `dst_db_id`.
pub(super) async fn clone_database_from_template<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  dst_owner_role_id: RoleId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let org_id = engine::OrgId::new(auth.tenant_id.get());
  let Some(dst_principal_id) = PrincipalId::new(dst_owner_role_id.get()) else {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "destination database owner role id must be non-zero",
    ));
  };
  let dst_auth = SessionIdentity {
    db_id: AnydbSpiTypeDatabaseId::new(dst_db_id.get()),
    principal_id: dst_principal_id,
    ..auth.clone()
  };

  let res: PgResult<()> = async {
    // Both scopes must be resident before the clone steps read or register
    // routines and extensions. A non-drop invalidation keeps the resident view
    // readable for the rest of the clone, so no mid-step reload is needed.
    engine
      .ensure_db_loaded(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .ensure_db_loaded(org_id, src_db_id, budget)
      .await
      .map_err(engine_diag)?;

    clone_schema_li(engine, org_id, src_db_id, dst_db_id, budget).await?;
    let enum_map = clone_enum_li(engine, org_id, src_db_id, dst_db_id, budget).await?;
    let table_map = clone_table_li(
      engine,
      CloneScope {
        org_id,
        src_db_id,
        dst_db_id,
      },
      &enum_map,
      budget,
    )
    .await?;
    // Sequences are cloned after tables so their persisted ownership can be
    // remapped onto the cloned table identifiers.
    let seq_map =
      clone_sequence_li(engine, org_id, src_db_id, dst_db_id, &table_map, budget).await?;
    let view_map = clone_view_li(engine, org_id, src_db_id, dst_db_id, &table_map, budget).await?;
    clone_extension_li(engine, &dst_auth, org_id, src_db_id, budget).await?;
    clone_routine_li(engine, &dst_auth, org_id, src_db_id, dst_db_id, budget).await?;
    clone_acl_state(
      engine,
      org_id,
      src_db_id,
      dst_db_id,
      CloneIdMap {
        table: &table_map,
        enum_oid: &enum_map,
        seq_oid: &seq_map,
        view_id: &view_map,
      },
      budget,
    )
    .await?;
    Ok(())
  }
  .await;

  if let Err(err) = res {
    if let Err(clean_err) =
      super::database_role::drop_database_by_id(engine, auth, dst_db_id, budget).await
    {
      log::warn!(
        "anydb: failed to clean up partially cloned database {} of org {}: {} ({})",
        dst_db_id.get(),
        org_id.get(),
        clean_err.message,
        clean_err.sqlstate
      );
    }
    return Err(err);
  }

  engine.bump_catalog_epoch(org_id, dst_db_id, None);
  engine.invalidate_org_cache(org_id);
  Ok(())
}

async fn clone_schema_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let schema_li: Vec<SchemaMeta> = engine
    .catalog
    .dir
    .borrow()
    .schema_li(org_id, src_db_id)
    .cloned()
    .collect();
  for mut schema in schema_li {
    // PostgreSQL cloning preserves the source owner and ACL; rewriting the
    // owner to the cloning role would silently escalate or downgrade every
    // object created under that schema.
    schema.db_id = dst_db_id;
    catalog_store::persist_schema_row(&engine.catalog.kv, org_id, &schema, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_schema(org_id, schema);
  }
  Ok(())
}

/// Clones every enum type and returns the source-to-target OID mapping.
async fn clone_enum_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<HashMap<u32, u32>> {
  let enum_li: Vec<EnumTypeMeta> = engine
    .catalog
    .dir
    .borrow()
    .enum_li(org_id, src_db_id)
    .cloned()
    .collect();
  let mut oid_map = HashMap::with_capacity(enum_li.len());
  for mut item in enum_li {
    let src_oid = item.pg_oid;
    item.pg_oid = engine
      .alloc_oid(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    item.array_oid = engine
      .alloc_oid(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    oid_map.insert(src_oid, item.pg_oid);
    catalog_store::persist_enum_row(&engine.catalog.kv, org_id, dst_db_id, &item, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_enum(org_id, dst_db_id, item);
  }
  Ok(oid_map)
}

async fn clone_sequence_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  table_map: &HashMap<TableId, TableId>,
  budget: TimeoutBudget,
) -> PgResult<HashMap<u32, u32>> {
  let seq_li: Vec<SequenceEntry> = engine
    .catalog
    .dir
    .borrow()
    .sequence_li(org_id, src_db_id)
    .cloned()
    .collect();
  let mut seq_map = HashMap::with_capacity(seq_li.len());
  for mut entry in seq_li {
    let src_oid = entry.meta.pg_oid.get();
    // `nextval` advances the live cursor without updating the catalog row on
    // every tick; when this core has not observed any `nextval` yet (`!called`),
    // reconcile the persisted catalog row.
    if !entry.called
      && let Some(persisted) =
        persisted_sequence_entry(engine, org_id, src_db_id, &entry, budget).await?
    {
      entry.current_val = persisted.current_val;
      entry.called = persisted.called;
    }
    // Another core may have advanced the durable watermark beyond this core's
    // `current_val`. The destination must start above every reserved value, so
    // the source watermark always participates in the ceiling, including on a
    // hot clone core that already ran `nextval`.
    let (src_key, _) = engine
      .sequence_auto_key(
        org_id,
        src_db_id,
        entry.meta.schema_id,
        entry.meta.name.as_str(),
        entry.meta.pg_oid,
      )
      .map_err(engine_diag)?;
    if let Some(wm) = read_autoid_watermark(engine, src_key, budget).await?
      && ((entry.meta.increment >= 0 && wm >= entry.current_val)
        || (entry.meta.increment < 0 && wm <= entry.current_val))
    {
      entry.current_val = wm;
      entry.called = true;
    }
    let base_val = if entry.called {
      entry
        .current_val
        .saturating_add(entry.meta.increment.saturating_sub(1))
    } else if entry.binds_column_auto_id && entry.current_val <= 0 && entry.meta.increment > 0 {
      0
    } else {
      entry.current_val.saturating_sub(1)
    };
    if let Some((src_table_id, col_id)) = entry.owned_by {
      let dst_table_id = *table_map.get(&src_table_id).ok_or_else(|| {
        pg_error(
          SQLSTATE_INTERNAL_ERROR,
          format!(
            "cloned sequence \"{}\" lost its owning table",
            entry.meta.name.as_str()
          ),
        )
      })?;
      entry.owned_by = Some((dst_table_id, col_id));
    }
    entry.meta.pg_oid = engine
      .alloc_nonzero_oid(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    seq_map.insert(src_oid, entry.meta.pg_oid.get());
    catalog_store::persist_sequence_row(&engine.catalog.kv, org_id, dst_db_id, &entry, budget)
      .await
      .map_err(engine_diag)?;
    let (key, kind) = cloned_sequence_key(engine, org_id, dst_db_id, &entry)?;
    engine
      .catalog
      .auto_id
      .force_rebase_budget(key, kind, base_val, budget)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_sequence(org_id, dst_db_id, entry);
  }
  Ok(seq_map)
}

/// Resolves the distributed key of one cloned sequence from its stored owner.
///
/// The destination sequence is not resident yet, so the caller relies on the
/// persisted binding and the already cloned table instead of a lookup. Only a
/// sequence created for a `SERIAL`/identity column shares the column key; an
/// `OWNED BY` association alone keeps the independent `(0, pg_oid)` key.
fn cloned_sequence_key<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  entry: &SequenceEntry,
) -> PgResult<(AutoIdKey, AutoIdKind)> {
  let Some((table_id, col_id)) = entry.owned_by.filter(|_| entry.binds_column_auto_id) else {
    let key = AutoIdKey::column(org_id.get(), db_id.get(), 0, entry.meta.pg_oid.get());
    return Ok((key, AutoIdKind::Int8));
  };
  let dir = engine.catalog.dir.borrow();
  let table = dir.table_by_id(org_id, db_id, table_id).ok_or_else(|| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      format!(
        "cloned sequence \"{}\" lost its owning table",
        entry.meta.name.as_str()
      ),
    )
  })?;
  auto_id_key_for_column(&table.meta, col_id).map_err(engine_diag)
}

/// Reads the durable KV `AutoId` watermark of one sequence or identity key.
async fn read_autoid_watermark<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  key: AutoIdKey,
  budget: TimeoutBudget,
) -> PgResult<Option<i64>> {
  let kv = engine.kv_backend();
  let ts = engine
    .store
    .tso
    .tso()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let raw_key = autoid_key(
    key.org_id(),
    key.db_id(),
    key.kind(),
    key.object_id(),
    key.sub_id(),
  );
  let deadline = budget
    .effective_deadline_checked()
    .map_err(|err| Box::new(err.to_diag()))?;
  let val_li = kv
    .batch_get(&[raw_key.as_slice()], Some(tso_to_hlc_u64(ts)), deadline)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(
    val_li
      .first()
      .and_then(|val| val.as_deref())
      .and_then(|raw| raw.try_into().ok().map(i64::from_be_bytes)),
  )
}

/// Reads the durable state behind one in-memory sequence, when a row exists.
async fn persisted_sequence_entry<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  entry: &SequenceEntry,
  budget: TimeoutBudget,
) -> PgResult<Option<SequenceEntry>> {
  let Some(obj) = engine
    .catalog
    .kv
    .get_seq(
      org_id,
      src_db_id,
      entry.meta.schema_id,
      u64::from(entry.meta.pg_oid.get()),
      budget,
    )
    .await
    .map_err(|err| engine_diag(err.into()))?
  else {
    return Ok(None);
  };
  let decoded = catalog_store::decode_sequence_entry(&obj).map_err(engine_diag)?;
  Ok(Some(decoded))
}

/// Source and target identity of one database clone.
#[derive(Clone, Copy)]
struct CloneScope {
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
}

async fn clone_table_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  scope: CloneScope,
  enum_map: &HashMap<u32, u32>,
  budget: TimeoutBudget,
) -> PgResult<HashMap<TableId, TableId>> {
  let CloneScope {
    org_id,
    src_db_id,
    dst_db_id,
  } = scope;
  let table_li: Vec<(String, EmbedTable)> = engine
    .catalog
    .dir
    .borrow()
    .table_li(org_id, src_db_id)
    .map(|(name, embed)| (name.to_owned(), embed.clone()))
    .collect();
  let mut id_map = HashMap::with_capacity(table_li.len());
  let mut idx_oid_map = HashMap::new();
  // Allocate all ids before resolving edges. Templates may contain cycles.
  let mut prepared = Vec::with_capacity(table_li.len());
  for (table_name, embed) in table_li {
    let mut column_li = embed.meta.column_li.clone();
    for column in &mut column_li {
      if let Some(src_oid) = column.enum_type_oid
        && let Some(dst_oid) = enum_map.get(&src_oid)
      {
        column.enum_type_oid = Some(*dst_oid);
      }
    }
    let mut index_li = Vec::with_capacity(embed.meta.index_li.len());
    for mut index in embed.meta.index_li.clone() {
      let src_oid = index.pg_oid;
      let index_oid = engine
        .alloc_oid(org_id, dst_db_id, budget)
        .await
        .map_err(engine_diag)?;
      idx_oid_map.insert(src_oid, index_oid);
      index.pg_oid = index_oid;
      index.index_id = IndexId::new(u64::from(index_oid));
      index_li.push(index);
    }
    let dst_meta = engine
      .prepare_table_meta(
        org_id,
        dst_db_id,
        CreateTableSpec {
          schema_id: embed.meta.schema_id,
          name: table_name.clone(),
          column_li,
          constraint_li: embed.meta.constraint_li.clone(),
          index_li,
          owner: embed.meta.owner,
          temporary: embed.meta.temporary,
          unlogged: embed.meta.unlogged,
        },
        embed.identity_col,
        budget,
      )
      .await
      .map_err(engine_diag)?;
    id_map.insert(embed.meta.table_id, dst_meta.table_id);

    prepared.push((table_name, embed, dst_meta));
  }
  for (table_name, mut embed, mut dst_meta) in prepared {
    for fk in &mut embed.meta.foreign_key_li {
      // Cloned tables are standalone until partition routing is cloned.
      fk.parent_oid = None;
      fk.ref_table_id = *id_map
        .get(&fk.ref_table_id)
        .ok_or_else(|| internal("foreign key parent missing from template database"))?;
    }
    for (_, idx_oid, _) in &mut embed.fk_conindid_li {
      if *idx_oid != 0
        && let Some(&dst_idx) = idx_oid_map.get(idx_oid)
      {
        *idx_oid = dst_idx;
      }
    }
    dst_meta.foreign_key_li = take(&mut embed.meta.foreign_key_li);
    let dst_meta = engine
      .publish_table(dst_meta, &embed.fk_li, None, &embed.fk_conindid_li, budget)
      .await
      .map_err(engine_diag)?;
    copy_table_rows(engine, scope, &embed.meta, &dst_meta, budget).await?;

    if let Some(col_id) = embed.identity_col {
      let (src_key, _) = auto_id_key_for_column(&embed.meta, col_id).map_err(engine_diag)?;
      let (dst_key, kind) = auto_id_key_for_column(&dst_meta, col_id).map_err(engine_diag)?;
      if let Some(wm) = read_autoid_watermark(engine, src_key, budget).await?
        && wm > 0
      {
        engine
          .catalog
          .auto_id
          .force_rebase_budget(dst_key, kind, wm, budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
      }
    }

    let policy_li =
      clone_table_policy_li(engine, org_id, dst_db_id, &dst_meta, &embed, budget).await?;
    engine.catalog.dir.borrow_mut().insert_table(
      org_id,
      dst_db_id,
      table_name,
      EmbedTable {
        meta: dst_meta,
        identity_col: embed.identity_col,
        temp_owner: None,
        policy_li,
        fk_li: embed.fk_li,
        fk_conindid_li: embed.fk_conindid_li,
      },
    );
  }
  Ok(id_map)
}

/// Clones the row-security policies of one table and registers them in Tier-2.
async fn clone_table_policy_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  dst_db_id: DatabaseId,
  dst_meta: &TableMeta,
  src: &EmbedTable,
  budget: TimeoutBudget,
) -> PgResult<Vec<PolicyMeta>> {
  let mut out = Vec::with_capacity(src.policy_li.len());
  for meta in &src.policy_li {
    let policy_id = u64::from(
      engine
        .alloc_oid(org_id, dst_db_id, budget)
        .await
        .map_err(engine_diag)?,
    );
    let mut cloned = meta.clone();
    cloned.table_id = dst_meta.table_id;
    let policy_cmd = match cloned.command {
      PolicyCommand::All => PolicyCmd::All,
      PolicyCommand::Select => PolicyCmd::Select,
      PolicyCommand::Insert => PolicyCmd::Insert,
      PolicyCommand::Update => PolicyCmd::Update,
      PolicyCommand::Delete => PolicyCmd::Delete,
    };
    let rls = if cloned.permissive {
      RlsPolicy::permissive(policy_id, dst_meta.table_id.get(), policy_cmd)
    } else {
      RlsPolicy::restrictive(policy_id, dst_meta.table_id.get(), policy_cmd)
    };
    catalog_store::persist_policy_row(
      &engine.catalog.kv,
      catalog_store::MetaKey {
        org_id,
        db_id: dst_db_id,
        schema_id: dst_meta.schema_id,
        object_id: policy_id,
      },
      &cloned,
      &rls,
      budget,
    )
    .await
    .map_err(engine_diag)?;
    engine
      .tier2
      .record_policy_id(dst_meta.table_id.get(), cloned.name.as_str(), policy_id);
    engine.tier2.store_policy(dst_meta.table_id.get(), rls);
    out.push(cloned);
  }
  Ok(out)
}

async fn copy_table_rows<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  _scope: CloneScope,
  src_meta: &TableMeta,
  dst_meta: &TableMeta,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let src_store = TableStore::new(src_meta.clone(), handle_col(src_meta))
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let dst_store = TableStore::new(dst_meta.clone(), handle_col(dst_meta))
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  let projection = src_store.full_projection();
  let mut read_txn = open_ephemeral_txn(engine, budget).await?;
  let mut cursor = TablePageCursor::new();
  let mut row_buf = Vec::with_capacity(projection.len());
  while let Some(page) = cursor
    .next_page(&mut read_txn, &src_store, &projection)
    .await?
  {
    if page.is_empty() {
      continue;
    }
    let mut write_txn = open_ephemeral_txn(engine, budget).await?;
    write_txn
      .ensure_write_xid()
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    for (_, value_li) in page {
      row_buf.clear();
      row_buf.extend(projection.iter().copied().zip(value_li));
      let handle = row_handle_for_insert(engine, dst_meta, &row_buf, budget).await?;
      dst_store
        .insert(&mut write_txn, &handle, &row_buf)
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    }
    write_txn
      .commit()
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  }
  read_txn
    .commit()
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  Ok(())
}

async fn open_ephemeral_txn<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  budget: TimeoutBudget,
) -> PgResult<SqlTxn<B>> {
  let mut txn = SqlTxn::begin(
    engine.backend.clone(),
    SqlTxnCfg::new()
      .with_keyspace_id(engine.store.keyspace.id())
      .with_budget(budget),
  )
  .await
  .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  engine.attach_schema_validator(&mut txn);
  Ok(txn)
}

async fn clone_view_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  src_db_id: DatabaseId,
  dst_db_id: DatabaseId,
  table_map: &HashMap<TableId, TableId>,
  budget: TimeoutBudget,
) -> PgResult<HashMap<u32, u32>> {
  let view_li: Vec<ViewEntry> = engine
    .catalog
    .dir
    .borrow()
    .view_li(org_id, src_db_id)
    .cloned()
    .collect();
  let mut view_map = HashMap::with_capacity(view_li.len());
  for mut entry in view_li {
    let src_view_id = entry.meta.view_id;
    entry.meta.view_id = engine
      .alloc_view_id(org_id, dst_db_id, budget)
      .await
      .map_err(engine_diag)?;
    view_map.insert(src_view_id, entry.meta.view_id);
    entry.backing_table = entry
      .backing_table
      .and_then(|old_id| table_map.get(&old_id).copied());
    entry.refresh_fence = None;
    catalog_store::persist_view_row(&engine.catalog.kv, org_id, dst_db_id, &entry, budget)
      .await
      .map_err(engine_diag)?;
    engine
      .catalog
      .dir
      .borrow_mut()
      .insert_view(org_id, dst_db_id, entry);
  }
  Ok(view_map)
}
