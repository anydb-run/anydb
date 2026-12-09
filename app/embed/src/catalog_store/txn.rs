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

use anydb_base::{TimeoutBudget, tso_physical_ms};
use anydb_catalog::{
  Catalog, Error as AnydbCatalogError, MetaKind, ObjHeader, SchemaDiff, SchemaDiffKind, SchemaVer,
  TableExtList, TableKey, TableMeta, commit_mutation_li_at, db_key, gc_task_key, is_cas_conflict,
  meta_object_key, obj_key, oid_key, oid_value, schema_diff_key, schema_ver_key,
};
use anydb_ddl::GcTask;
use anydb_kv::{GetReq, KvBackend, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;

use crate::error::{Error, Result};

/// Maximum retries when `put_table_with_gc` contends on `SYS_SCHEMA_VER`.
const SCHEMA_CAS_RETRY_CNT: u32 = 4;

/// Inputs for an atomic descriptor + GC task persistence transaction.
pub(crate) struct PutTableGcReq<'a> {
  pub meta: &'a TableMeta,
  pub catalog_epoch: u64,
  pub ext_li: &'a TableExtList,
  pub expected_table_version: Option<u64>,
  pub bump_schema_ver: bool,
  pub task_li: Vec<GcTask>,
}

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
  req: PutTableGcReq<'_>,
  budget: TimeoutBudget,
) -> Result<(u64, Vec<GcTask>)> {
  let PutTableGcReq {
    meta,
    catalog_epoch,
    ext_li,
    expected_table_version,
    bump_schema_ver,
    mut task_li,
  } = req;
  let backend = catalog.backend();
  let db_row_key = db_key(meta.tenant_id.get(), meta.db_id.get());
  let obj = obj_key(
    meta.tenant_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  let ver_key = schema_ver_key(meta.tenant_id.get(), meta.db_id.get());
  let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
  let max_attempts = if bump_schema_ver {
    SCHEMA_CAS_RETRY_CNT
  } else {
    1
  };
  let encoded_ext = meta.encode_with_ext(catalog_epoch, ext_li)?;

  for attempt in 0..max_attempts {
    let start_ts = backend.tso().await?;
    for task in &mut task_li {
      task.drop_start_ts = start_ts;
    }
    let key_li = if bump_schema_ver {
      vec![db_row_key.clone(), obj.clone(), ver_key.clone()]
    } else {
      vec![db_row_key.clone(), obj.clone()]
    };
    // Read the database row, descriptor header, and optional schema version at
    // `start_ts` so explicit CAS guards detect any prior overwrite or conflict.
    let raw_li = backend
      .get(GetReq {
        key_li,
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
    let ver_raw = raw_iter.next().flatten();
    if db_raw.is_none() {
      return Err(Error::Catalog(AnydbCatalogError::DatabaseNotFound {
        tenant_id: meta.tenant_id,
        db_id: meta.db_id,
      }));
    }
    let observed = catalog.cache().observed_epoch(key);
    let assertion = match (
      expected_table_version,
      obj_raw.as_deref().map(ObjHeader::decode).transpose()?,
    ) {
      (Some(expected), Some(header)) => {
        if header.table_version != expected || meta.table_version <= expected {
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
      (Some(_), None) => {
        return Err(Error::Catalog(AnydbCatalogError::InvalidTable {
          reason: "table descriptor disappeared before its update",
        }));
      }
      (None, Some(header)) => {
        // Non-CAS extension rewrites advance monotonically or persist the
        // version the descriptor already reached.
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
      (None, None) => {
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
      MutationEntry::put(&obj, &encoded_ext).with_assertion(assertion),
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
    if bump_schema_ver {
      let current_ver = ver_raw.as_deref().map(SchemaVer::decode).transpose()?;
      let next_ver = current_ver.map_or(1, |ver| ver.version.saturating_add(1));
      let ver_assertion = if current_ver.is_some() {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let ver_val = SchemaVer {
        version: next_ver,
        updated_ts_ms: tso_physical_ms(start_ts),
      };
      let diff = SchemaDiff {
        version: next_ver,
        kind: SchemaDiffKind::Alter,
        tenant_id: meta.tenant_id,
        db_id: meta.db_id,
        schema_id: meta.schema_id,
        old_schema_id: None,
        table_id: meta.table_id,
        old_table_id: None,
        payload: Vec::new(),
      };
      mutation_li
        .push(MutationEntry::put(&ver_key, &ver_val.encode()).with_assertion(ver_assertion));
      mutation_li.push(
        MutationEntry::put(
          &schema_diff_key(meta.tenant_id.get(), meta.db_id.get(), next_ver),
          &diff.encode()?,
        )
        .with_assertion(Assertion::NotExist),
      );
    }
    for task in &task_li {
      push_open_task(&mut mutation_li, task)?;
    }
    match commit_mutation_li_at(backend, start_ts, mutation_li, &obj, budget, "internal_ddl").await
    {
      Ok(commit_ts) => {
        for task in &mut task_li {
          task.drop_ts = commit_ts;
        }
        let _ = catalog
          .cache()
          .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
        return Ok((commit_ts, task_li));
      }
      Err(err) if bump_schema_ver && attempt + 1 < max_attempts && is_cas_conflict(&err) => {
        hio::maybe_yield().await;
      }
      Err(err) => return Err(Error::Kv(err)),
    }
  }
  Err(Error::Catalog(AnydbCatalogError::InvalidTable {
    reason: "schema version CAS retry limit exhausted",
  }))
}

/// Appends the open task row with its not-exist assertion.
fn push_open_task(mutation_li: &mut Vec<MutationEntry>, task: &GcTask) -> Result<()> {
  let key = gc_task_key(task.tenant_id, task.task_id);
  mutation_li.push(MutationEntry::put(&key, &task.encode()?).with_assertion(Assertion::NotExist));
  Ok(())
}
