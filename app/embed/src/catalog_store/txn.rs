//! Catalog mutations that co-persist an open `GcTask` in one transaction.
//!
//! A range may only be queued for safe-point destruction by the transaction
//! that makes it unreachable. Committing the metadata row and the task in two
//! transactions leaves a crash window where the row is gone but the range is
//! never destroyed. These helpers therefore build the whole mutation batch,
//! including the open task (`drop_ts = 0`, `drop_start_ts = start_ts`), and
//! commit it with `Assertion::NotExist`. The caller finalises the task with the
//! returned commit timestamp, exactly like `anydb_ddl`.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_catalog::{
  Catalog, Error as AnydbCatalogError, MetaKind, ObjHeader, TableExtList, TableKey, TableMeta,
  commit_mutation_li_at, db_key, gc_task_key, meta_object_key, obj_key, oid_key, oid_value,
};
use anydb_ddl::GcTask;
use anydb_kv::{GetReq, KvBackend, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;

use crate::error::{Error, Result};

/// One committed metadata mutation plus the task it made durable.
pub(crate) struct GcCommit {
  /// The same task with `drop_ts` filled in.
  pub task: GcTask,
}

/// Deletes one table bundle and writes its open GC task atomically.
///
/// The task must already carry a unique `task_id`, physical table and ranges;
/// its `drop_start_ts` is overwritten with the transaction start so a repair
/// scan can finalise it at the correct snapshot.
pub(crate) async fn delete_table_with_gc(
  catalog: &Catalog<KvBackend>,
  key: TableKey,
  pg_oid: u32,
  meta_del_li: &[(MetaKind, u64)],
  mut task: GcTask,
  budget: TimeoutBudget,
) -> Result<GcCommit> {
  let backend = catalog.backend();
  let start_ts = backend.tso().await?;
  task.drop_start_ts = start_ts;
  let (tenant_id, db_id, schema_id, table_id) = key.typed();
  let db_row_key = db_key(tenant_id.get(), db_id.get());
  let obj = obj_key(
    tenant_id.get(),
    db_id.get(),
    schema_id.get(),
    table_id.get(),
  );
  let mut mutation_li = vec![
    MutationEntry::lock(&db_row_key),
    MutationEntry::delete(&obj),
  ];
  if pg_oid != 0 {
    mutation_li.push(MutationEntry::delete(&oid_key(
      tenant_id.get(),
      db_id.get(),
      pg_oid,
    )));
  }
  for (kind, object_id) in meta_del_li {
    mutation_li.push(MutationEntry::delete(&meta_object_key(
      kind.table_id(),
      tenant_id.get(),
      db_id.get(),
      schema_id.get(),
      *object_id,
    )));
  }
  push_open_task(&mut mutation_li, &task)?;
  let commit_ts =
    commit_mutation_li_at(backend, start_ts, mutation_li, &obj, budget, "internal_ddl").await?;
  task.drop_ts = commit_ts;
  catalog.cache().remove(key);
  Ok(GcCommit { task })
}

/// Upserts one table descriptor and every open GC task atomically.
pub(crate) async fn put_table_with_gc(
  catalog: &Catalog<KvBackend>,
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
  mut task_li: Vec<GcTask>,
  budget: TimeoutBudget,
) -> Result<(u64, Vec<GcTask>)> {
  let backend = catalog.backend();
  let start_ts = backend.tso().await?;
  for task in &mut task_li {
    task.drop_start_ts = start_ts;
  }
  let db_row_key = db_key(meta.tenant_id.get(), meta.db_id.get());
  let obj = obj_key(
    meta.tenant_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  // Read the database row and the current descriptor at the transaction start
  // timestamp. The descriptor version and catalog epoch give the commit an
  // explicit CAS instead of relying only on optimistic write-write detection,
  // which cannot see a concurrent writer that touched the same key before this
  // transaction started.
  let raw_li = backend
    .get(GetReq {
      key_li: vec![db_row_key.clone(), obj.clone()],
      ts: start_ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some("internal_ddl".into()),
    })
    .await?;
  let mut raw_iter = raw_li.into_iter();
  let db_raw = raw_iter.next().flatten();
  let obj_raw = raw_iter.next().flatten();
  if db_raw.is_none() {
    return Err(Error::Catalog(AnydbCatalogError::DatabaseNotFound {
      tenant_id: meta.tenant_id,
      db_id: meta.db_id,
    }));
  }
  let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
  let observed = catalog.cache().observed_epoch(key);
  let assertion = match obj_raw.as_deref().map(ObjHeader::decode).transpose()? {
    Some(header) => {
      // A descriptor version never moves backwards. A multi-action
      // `ALTER TABLE` may bump it by more than one before persisting, and an
      // extension snapshot rewrite commits at the version the descriptor
      // already reached, so allow any non-regressing version.
      if header.table_version > meta.table_version {
        return Err(Error::Catalog(AnydbCatalogError::InvalidTable {
          reason: "concurrent ddl changed the table descriptor",
        }));
      }
      if header.catalog_epoch > catalog_epoch {
        return Err(Error::Catalog(AnydbCatalogError::InvalidTable {
          reason: "catalog epoch regressed",
        }));
      }
      Assertion::Exist
    }
    None => {
      if meta.table_version > 1 {
        return Err(Error::Catalog(AnydbCatalogError::InvalidTable {
          reason: "table descriptor disappeared before its update",
        }));
      }
      Assertion::NotExist
    }
  };
  let mut mutation_li = vec![
    MutationEntry::lock(&db_row_key),
    MutationEntry::put(&obj, &meta.encode_with_ext(catalog_epoch, ext_li)?)
      .with_assertion(assertion),
  ];
  if meta.pg_oid != 0 {
    mutation_li.push(MutationEntry::put(
      &oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid),
      &oid_value(
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      ),
    ));
  }
  for task in &task_li {
    push_open_task(&mut mutation_li, task)?;
  }
  let commit_ts =
    commit_mutation_li_at(backend, start_ts, mutation_li, &obj, budget, "internal_ddl").await?;
  for task in &mut task_li {
    task.drop_ts = commit_ts;
  }
  let _ = catalog
    .cache()
    .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
  Ok((commit_ts, task_li))
}

/// Appends the open task row with its not-exist assertion.
fn push_open_task(mutation_li: &mut Vec<MutationEntry>, task: &GcTask) -> Result<()> {
  let key = gc_task_key(task.tenant_id, task.task_id);
  mutation_li.push(MutationEntry::put(&key, &task.encode()?).with_assertion(Assertion::NotExist));
  Ok(())
}
