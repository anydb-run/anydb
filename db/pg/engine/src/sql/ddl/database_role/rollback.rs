//! Rollback and eviction helpers shared by database DDL paths.

use anydb_base::{DatabaseId, TenantId, Tso};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::KvClient;

use crate::sql::ddl::{prelude::*, storage::drop_one_table_in};

/// Removes every catalog and in-memory artifact of a database whose creation
/// failed halfway, so `CREATE DATABASE` stays all-or-nothing.
pub(super) async fn rollback_created_database<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  let table_name_li: Vec<String> = engine
    .catalog
    .dir
    .borrow()
    .table_li(auth.tenant_id, db_id)
    .map(|(table_name, _)| table_name.to_owned())
    .collect();
  let db_auth = SessionIdentity {
    db_id,
    ..auth.clone()
  };
  for table_name in table_name_li {
    let schema_id = engine
      .catalog
      .dir
      .borrow()
      .table(auth.tenant_id, db_id, &table_name)
      .map(|entry| entry.meta.schema_id);
    if let Some(schema_id) = schema_id
      && let Err(err) = drop_one_table_in(engine, &db_auth, schema_id, &table_name, budget).await
    {
      log::warn!(
        "anydb: rollback could not drop table {table_name} of database {}: {} ({})",
        db_id.get(),
        err.message,
        err.sqlstate
      );
    }
  }
  match engine
    .catalog
    .kv
    .delete_database_ts(auth.tenant_id, db_id, budget)
    .await
  {
    Ok(drop_ts) => evict_dropped_db(engine, auth.tenant_id, db_id, drop_ts),
    Err(err) => {
      // The durable rows may still exist, so the next load will observe them;
      // the local partial view must not survive the failed creation. The
      // existence and drop fences are preserved: zeroing them would let a
      // delayed `DatabaseDropped` evict a later recreation of this database.
      log::warn!(
        "anydb: rollback failed to delete database {} of tenant {}: {err}",
        db_id.get(),
        auth.tenant_id.get()
      );
      engine.evict_stale_db_gen(auth.tenant_id, db_id);
      engine
        .catalog
        .dir
        .borrow_mut()
        .drop_database(auth.tenant_id, db_id);
      engine.invalidate_tenant_cache(auth.tenant_id);
    }
  }
}

/// Evicts the local view of one dropped database unless a concurrent recreate
/// already advanced its existence fence.
pub(super) fn evict_dropped_db<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  drop_ts: Tso,
) {
  if engine.is_stale_db_drop(tenant_id, db_id, drop_ts) {
    return;
  }
  evict_dropped_db_unfenced(engine, tenant_id, db_id, drop_ts);
}

/// Drops every per-core object of one database and records the drop timestamp.
fn evict_dropped_db_unfenced<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  drop_ts: Tso,
) {
  engine.invalidate_tenant_cache(tenant_id);
  // The scope eviction must run while the directory still lists this
  // database's tables, so `evict_db_scope_inner` can read their identifiers and
  // evict the matching `table_store` and Tier-2 state. Only the directory-level
  // metadata is removed afterwards.
  engine.evict_db_scope_at(tenant_id, db_id, drop_ts);
  engine
    .catalog
    .dir
    .borrow_mut()
    .drop_database(tenant_id, db_id);
  let _ = engine.bump_catalog_epoch(tenant_id, db_id, None);
  // Evict every per-database cache after the durable rows are gone, so a
  // database recreated under the same name starts from empty state and the
  // shared extension registry releases installations no other DB references.
  engine.tier2.drop_db_state(tenant_id, db_id);
  {
    let mut reg = engine.plugin.reg.borrow_mut();
    engine.plugin.host.drop_db_state(tenant_id, db_id, &mut reg);
  }
  engine
    .catalog
    .sequence
    .borrow_mut()
    .clear_db(tenant_id, db_id);
  engine.catalog.acl.borrow_mut().clear_db(tenant_id, db_id);
}
