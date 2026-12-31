//! Table lifecycle and descriptor CAS writes.

use anydb_autoid::AutoIdKey;
use anydb_base::{OwnedDatum, TimeoutBudget, hlc_to_tso_u64, tso_physical_ms};
use anydb_catalog::{
  AUTOID_KIND_COLUMN, Catalog, CatalogMutation, CatalogNameKind, CatalogOp, ColumnMeta,
  Error as CatalogError, FIRST_USER_OID, SYS_SCHEMA_DIFF, SchemaDiff, SchemaDiffKind, TableExtList,
  TableMeta, autoid_key, db_key, gc_task_open_key, meta_name_key, obj_key, oid_key, schema_key,
  table_id_of,
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_store::ssi_table_range;
use hio_exec::maybe_yield;
use hio_sync::AbortToken;
use log::warn;
use ordkey::next_key;

use super::{
  DdlExecutor, DdlOutcome, ResetTableByte, detached_abort, is_retryable_write, table_pair_li,
  validate_column_li, validate_same_identity, validate_table,
};
use crate::{
  error::{Error, Result, commit_ddl_txn_mutations},
  gc::{GcTask, physical_range_li},
  job::TableLease,
};

/// Retries a batch watermark reset before surfacing the conflict.
const IDENTITY_RESET_RETRY_CNT: u32 = 8;

/// Whether one column owns a distributed auto-increment watermark.
fn is_auto_increment_column(meta: &TableMeta, column: &ColumnMeta) -> bool {
  if column.dropped {
    return false;
  }
  if meta.identity_col == Some(column.col_id) {
    return true;
  }
  matches!(
    &column.default_val,
    Some(OwnedDatum::Text(expr)) if is_nextval_default(expr.as_str())
  )
}

/// Whether a default expression calls `nextval(...)`.
fn is_nextval_default(expr: &str) -> bool {
  let bytes = expr.as_bytes();
  const NAME: &[u8] = b"nextval";
  let mut cursor = 0;
  while let Some(offset) = bytes.get(cursor..).and_then(|tail| {
    tail
      .windows(NAME.len())
      .position(|item| item.eq_ignore_ascii_case(NAME))
  }) {
    let mut pos = cursor.saturating_add(offset).saturating_add(NAME.len());
    while bytes.get(pos).is_some_and(u8::is_ascii_whitespace) {
      pos = pos.saturating_add(1);
    }
    if bytes.get(pos) == Some(&b'(') {
      return true;
    }
    cursor = pos;
  }
  false
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Publishes one table descriptor and its reverse OID row atomically.
  pub async fn create_table(&self, meta: &TableMeta, budget: TimeoutBudget) -> Result<DdlOutcome> {
    self
      .create_table_with_ext(meta, &TableExtList::default(), budget)
      .await
  }

  /// Publishes one table descriptor with explicit dialect extensions.
  pub async fn create_table_with_ext(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    let (commit_ts, _fence) = self
      .retry_schema_cas(budget, |txn, start_ts| async move {
        let prep: Result<_> = async {
          let mut parent_li = self.lock_parent_key_in_txn(&txn, meta, budget).await?;
          let mut mutation_li =
            table_pair_li(meta, self.catalog_epoch(meta.org_id, meta.db_id), ext_li)?;
          // A concurrent CREATE of the same object or OID must conflict instead
          // of being silently overwritten.
          for entry in &mut mutation_li {
            entry.cond = WriteCond::IfAbsent;
          }
          mutation_li.append(&mut parent_li);
          let (fence, schema_li) = self
            .schema_mutation_in_txn(&txn, meta, start_ts, SchemaDiffKind::Create, budget)
            .await?;
          mutation_li.extend(schema_li);
          Ok((mutation_li, fence))
        }
        .await;
        let (mutation_li, fence) = match prep {
          Ok(ok) => ok,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        };
        let commit_ts = self.commit_schema_txn(txn, mutation_li, budget).await?;
        Ok((commit_ts, fence))
      })
      .await?;
    // A pure `CREATE TABLE` publishes a new key with `WriteCond::IfAbsent` and
    // is observed by every node through CDC, so it needs no MDL acknowledgement
    // round: there is no prior descriptor whose readers could be stale.
    Ok(DdlOutcome {
      commit_ts,
      table_version: meta.table_version,
      old_phys_table_id: meta.phys_table_id,
      new_phys_table_id: Some(meta.phys_table_id),
      gc_task_id: None,
      reset_byte_li: Vec::new(),
    })
  }

  /// Reads the parent rows and locks the schema row of one descriptor inside `txn`.
  async fn lock_parent_key_in_txn(
    &self,
    txn: &B::Txn,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<Vec<CatalogMutation>> {
    let deadline = budget.effective_deadline_checked()?;
    let db = db_key(meta.org_id.get(), meta.db_id.get());
    let schema = schema_key(meta.org_id.get(), meta.db_id.get(), meta.schema_id.get());
    let raw_li = txn
      .batch_get(&[db.as_slice(), schema.as_slice()], deadline)
      .await?;
    let mut raw_iter = raw_li.into_iter();
    if raw_iter.next().flatten().is_none() {
      return Err(Error::InvalidTable("parent database is not published"));
    }
    if raw_iter.next().flatten().is_none() {
      return Err(Error::InvalidTable("parent schema is not published"));
    }
    // Locking the schema row makes a concurrent DROP SCHEMA conflict instead of
    // orphaning the new table; the database read above is only an existence
    // check.
    Ok(vec![
      CatalogMutation::lock(&schema).with_cond(WriteCond::IfPresent),
    ])
  }

  /// Swaps the physical identity of a table in one catalog transaction.
  pub async fn truncate_table(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    self
      .truncate_table_with_opt(meta, false, false, budget)
      .await
  }

  /// Swaps the physical identity of a table and records the explicit truncate
  /// operation (`table_id`, actual committed `table_version`, physical ids,
  /// `pg_oid`, and `CASCADE`/`RESTART IDENTITY` flags) in the same catalog
  /// transaction.
  pub async fn truncate_table_with_opt(
    &self,
    meta: &TableMeta,
    cascade: bool,
    restart_identity: bool,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    // Allocate the replacement identity exactly once. Allocating inside the CAS
    // retry would leak one physical table id per conflict.
    let deadline = budget.effective_deadline_checked()?;
    let probe_txn = self.backend.begin(deadline).await?;
    let probe_ts = match hlc_to_tso_u64(probe_txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = probe_txn.rollback().await;
        return Err(err.into());
      }
    };
    let probe = match self.read_current_in_txn(&probe_txn, meta, budget).await {
      Ok((probe, _)) => {
        let _ = probe_txn.rollback().await;
        probe
      }
      Err(err) => {
        let _ = probe_txn.rollback().await;
        return Err(err);
      }
    };
    validate_same_identity(&probe, meta)?;
    if probe.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    let now_ms = tso_physical_ms(probe_ts);
    let catalog = Catalog::with_meta_usage(self.backend.clone(), self.meta_usage.clone())?;
    let alloc = catalog
      .alloc_database_phys_table_id(meta.org_id, meta.db_id, budget, || async {
        self
          .alloc
          .next_phys_extent(now_ms, budget)
          .await
          .map_err(Error::from)
      })
      .await
      .map_err(|err| match err {
        Error::Catalog(inner) if matches!(*inner, CatalogError::DatabaseNotFound { .. }) => {
          Error::InvalidTable("parent database is not published")
        }
        other => other,
      })?;
    let candidate_phys = Some(alloc.phys_table_id);
    let task_id = self.next_task_id(probe_ts, budget).await?;
    let (outcome, fence) = self
      .retry_schema_cas(budget, |txn, start_ts| async move {
        let prep: Result<_> = async {
          let (current, ext_li) = self.read_current_in_txn(&txn, meta, budget).await?;
          validate_same_identity(&current, meta)?;
          if current.table_version != meta.table_version {
            return Err(Error::InvalidTable(
              "concurrent ddl changed the table descriptor",
            ));
          }
          let mut next = current.clone();
          next.table_version = next.table_version.saturating_add(1);
          let new_phys = candidate_phys.ok_or(Error::InvalidTable(
            "truncate identity changed concurrently",
          ))?;
          next.phys_table_id = new_phys;
          let old_phys = current.phys_table_id;
          let range_li = physical_range_li(old_phys);
          let mut task = GcTask::new(task_id, current.org_id.get(), start_ts, old_phys, range_li);
          task.stamp_keyspace(self.keyspace(), self.keyspace_slot);
          let (fence, mut mutation_li) = self
            .schema_mutation_in_txn(&txn, &next, start_ts, SchemaDiffKind::Alter, budget)
            .await?;
          let trunc_payload =
            Catalog::<B>::encode_truncate_diff_payload(&next, old_phys, cascade, restart_identity);
          let mut stamped_diff = false;
          for entry in &mut mutation_li {
            if table_id_of(&entry.key) == Some(SYS_SCHEMA_DIFF)
              && let CatalogOp::Put(raw) = &mut entry.op
            {
              let mut diff = SchemaDiff::decode(raw)?;
              diff.payload = trunc_payload.clone();
              *raw = diff.encode()?;
              stamped_diff = true;
            }
          }
          if !stamped_diff {
            return Err(Error::InvalidTable(
              "truncate catalog transaction missing schema diff entry",
            ));
          }
          let obj = obj_key(
            next.org_id.get(),
            next.db_id.get(),
            next.schema_id.get(),
            next.table_id.get(),
          );
          mutation_li.push(
            CatalogMutation::put(
              &obj,
              &next.encode_with_ext(self.catalog_epoch(next.org_id, next.db_id), &ext_li)?,
            )
            .with_cond(WriteCond::IfPresent),
          );
          let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
          mutation_li
            .push(CatalogMutation::put(&gc_key, &task.encode()?).with_cond(WriteCond::IfAbsent));
          Ok((mutation_li, next, current, old_phys, new_phys, task, fence))
        }
        .await;
        let (mutation_li, next, current, old_phys, new_phys, task, mut fence) = match prep {
          Ok(ok) => ok,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        };
        let commit_ts = self.commit_schema_txn(txn, mutation_li, budget).await?;
        fence.epoch = commit_ts;
        if let Err(err) = self.finalise_task(&task, commit_ts, budget).await {
          warn!(
            "GC task {} stayed open after its DDL committed: {err}",
            task.task_id
          );
        }
        let outcome = DdlOutcome {
          commit_ts,
          table_version: next.table_version,
          old_phys_table_id: old_phys,
          new_phys_table_id: Some(new_phys),
          gc_task_id: Some(task_id),
          reset_byte_li: vec![ResetTableByte::for_table(&current)],
        };
        Ok((outcome, fence))
      })
      .await?;
    let abort = detached_abort();
    self.wait_schema_convergence(fence, budget, &abort).await?;
    // SSI epochs of the retired identity are purged in bounded batches; the
    // GC task already owns the same range, so partial cleanup stays reclaimable.
    if let Err(err) = self
      .purge_ssi_range(outcome.old_phys_table_id, budget)
      .await
    {
      warn!(
        "SSI epochs of truncated table {} stayed for GC: {err}",
        meta.table_id.get()
      );
    }
    // The swapped physical identity invalidates every cached window even when
    // identity continues; `restart_identity` rewrites the durable watermark.
    self.invalidate_table_auto_id(meta);
    Ok(outcome)
  }

  /// Detaches one table descriptor and durably queues every one of its ranges.
  pub async fn drop_table(&self, meta: &TableMeta, budget: TimeoutBudget) -> Result<DdlOutcome> {
    self.drop_table_inner(meta, true, budget).await
  }

  /// Detaches one table descriptor without a per-table GC task.
  ///
  /// Database and org teardown queue one task per owning `PhysExtent`, so the
  /// per-table task would be redundant `O(T)` work.
  pub async fn drop_table_without_gc(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    self.drop_table_inner(meta, false, budget).await
  }

  async fn drop_table_inner(
    &self,
    meta: &TableMeta,
    queue_gc: bool,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    validate_table(meta)?;
    let (outcome, fence) = self
      .retry_schema_cas(budget, |txn, start_ts| async move {
        let prep: Result<_> = async {
          let (current, _ext_li) = self.read_current_in_txn(&txn, meta, budget).await?;
          validate_same_identity(&current, meta)?;
          if current.table_version != meta.table_version {
            return Err(Error::InvalidTable(
              "concurrent ddl changed the table descriptor",
            ));
          }
          let range_li = physical_range_li(current.phys_table_id);
          let task_id = if queue_gc {
            Some(self.next_task_id(start_ts, budget).await?)
          } else {
            None
          };
          let task = task_id.map(|task_id| {
            let mut task = GcTask::new(
              task_id,
              current.org_id.get(),
              start_ts,
              current.phys_table_id,
              range_li,
            );
            task.stamp_keyspace(self.keyspace(), self.keyspace_slot);
            task
          });
          let (fence, mut mutation_li) = self
            .schema_mutation_in_txn(&txn, &current, start_ts, SchemaDiffKind::Drop, budget)
            .await?;
          let obj = obj_key(
            current.org_id.get(),
            current.db_id.get(),
            current.schema_id.get(),
            current.table_id.get(),
          );
          mutation_li.push(CatalogMutation::delete(&obj).with_cond(WriteCond::IfPresent));
          let name = meta_name_key(
            current.org_id.get(),
            current.db_id.get(),
            current.schema_id.get(),
            CatalogNameKind::Table,
            current.name.as_str(),
          );
          mutation_li.push(CatalogMutation::delete(&name).with_cond(WriteCond::IfPresent));
          if current.pg_oid >= FIRST_USER_OID {
            let oid = oid_key(current.org_id.get(), current.db_id.get(), current.pg_oid);
            mutation_li.push(CatalogMutation::delete(&oid).with_cond(WriteCond::IfPresent));
          }
          if let Some(task) = task.as_ref() {
            let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
            mutation_li
              .push(CatalogMutation::put(&gc_key, &task.encode()?).with_cond(WriteCond::IfAbsent));
          }
          Ok((mutation_li, current, task_id, task, fence))
        }
        .await;
        let (mutation_li, current, task_id, task, mut fence) = match prep {
          Ok(ok) => ok,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        };
        let commit_ts = self.commit_schema_txn(txn, mutation_li, budget).await?;
        fence.epoch = commit_ts;
        if let Some(task) = task.as_ref()
          && let Err(err) = self.finalise_task(task, commit_ts, budget).await
        {
          warn!(
            "GC task {} stayed open after its DDL committed: {err}",
            task.task_id
          );
        }
        let outcome = DdlOutcome {
          commit_ts,
          table_version: current.table_version,
          old_phys_table_id: current.phys_table_id,
          new_phys_table_id: None,
          gc_task_id: task_id,
          reset_byte_li: vec![ResetTableByte::for_table(&current)],
        };
        Ok((outcome, fence))
      })
      .await?;
    let abort = detached_abort();
    self.wait_schema_convergence(fence, budget, &abort).await?;
    // SSI epochs are purged in bounded batches after the descriptor drop has
    // committed. The GC task covers the same physical range, so a partial
    // purge only leaves reclaimable metadata instead of failing the drop.
    if let Err(err) = self.purge_ssi_range(meta.phys_table_id, budget).await {
      warn!(
        "SSI epochs of dropped table {} stayed for GC: {err}",
        meta.table_id.get()
      );
    }
    // The table is gone, so its column watermarks no longer belong to any
    // relation and are removed instead of waiting for the next identity reuse.
    self.remove_table_auto_id(meta, budget).await;
    Ok(outcome)
  }

  /// Publishes a changed descriptor without changing the physical identity.
  pub async fn alter_table(&self, meta: &TableMeta, budget: TimeoutBudget) -> Result<DdlOutcome> {
    self.alter_table_with_abort(meta, budget, None).await
  }

  /// Publishes a changed descriptor while honoring an outer abort token.
  pub async fn alter_table_with_abort(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
    abort: Option<&AbortToken>,
  ) -> Result<DdlOutcome> {
    let (_current, ext_li) = self.read_current_latest(meta, budget).await?;
    self
      .alter_table_with_ext_abort(meta, &ext_li, budget, abort)
      .await
  }

  /// Publishes a descriptor with explicit dialect extensions.
  pub async fn alter_table_with_ext(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    self
      .alter_table_with_ext_abort(meta, ext_li, budget, None)
      .await
  }

  async fn alter_table_with_ext_abort(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
    abort: Option<&AbortToken>,
  ) -> Result<DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    let (outcome, fence) = self
      .retry_schema_cas(budget, |txn, start_ts| async move {
        let prep: Result<_> = async {
          let (current, _) = self.read_current_in_txn(&txn, meta, budget).await?;
          validate_same_identity(&current, meta)?;
          if current.table_version != meta.table_version {
            return Err(Error::InvalidTable(
              "concurrent ddl changed the table descriptor",
            ));
          }
          if current.pg_oid != meta.pg_oid {
            return Err(Error::InvalidTable("alter cannot change the pg_oid"));
          }
          let mut next = meta.clone();
          next.table_version = current.table_version.saturating_add(1);
          let (fence, mut mutation_li) = self
            .schema_mutation_in_txn(&txn, &next, start_ts, SchemaDiffKind::Alter, budget)
            .await?;
          let obj = obj_key(
            next.org_id.get(),
            next.db_id.get(),
            next.schema_id.get(),
            next.table_id.get(),
          );
          mutation_li.push(
            CatalogMutation::put(
              &obj,
              &next.encode_with_ext(self.catalog_epoch(next.org_id, next.db_id), ext_li)?,
            )
            .with_cond(WriteCond::IfPresent),
          );
          Ok((mutation_li, next, fence))
        }
        .await;
        let (mutation_li, next, mut fence) = match prep {
          Ok(ok) => ok,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        };
        let commit_ts = self.commit_schema_txn(txn, mutation_li, budget).await?;
        fence.epoch = commit_ts;
        let outcome = DdlOutcome {
          commit_ts,
          table_version: next.table_version,
          old_phys_table_id: next.phys_table_id,
          new_phys_table_id: Some(next.phys_table_id),
          gc_task_id: None,
          reset_byte_li: Vec::new(),
        };
        Ok((outcome, fence))
      })
      .await?;
    let detached = detached_abort();
    let abort = abort.unwrap_or(&detached);
    self.wait_schema_convergence(fence, budget, abort).await?;
    Ok(outcome)
  }

  /// Removes every SSI range-epoch key of one table in bounded batches so one
  /// transaction never exceeds the batch byte budget.
  async fn purge_ssi_range(&self, phys_table_id: i64, budget: TimeoutBudget) -> Result<()> {
    const SSI_DELETE_PAGE: usize = 1_024;
    let (begin, end) = ssi_table_range(phys_table_id).to_kv_bounds();
    let mut cursor = begin;
    loop {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.backend.begin(deadline).await?;
      let page = match txn
        .scan(
          &KeyRange::forward(cursor.clone(), end.clone(), SSI_DELETE_PAGE),
          deadline,
        )
        .await
      {
        Ok(page) => page,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      let full_page = page.len() == SSI_DELETE_PAGE;
      let last = page.last().map(|pair| pair.key.clone());
      if page.is_empty() {
        let _ = txn.rollback().await;
        break;
      }
      let mutation_li: Vec<CatalogMutation> = page
        .into_iter()
        .map(|pair| CatalogMutation::delete(&pair.key))
        .collect();
      commit_ddl_txn_mutations(&self.backend, txn, mutation_li, budget).await?;
      if !full_page {
        break;
      }
      let Some(last_key) = last else {
        break;
      };
      let next = next_key(&last_key);
      if (!end.is_empty() && next >= end) || next <= cursor {
        break;
      }
      cursor = next;
    }
    Ok(())
  }

  /// Allocates one globally unique GC task identifier.
  pub(super) async fn next_task_id(&self, ts: u64, budget: TimeoutBudget) -> Result<u64> {
    let raw = self
      .alloc
      .next_gc_task_id(tso_physical_ms(ts), budget)
      .await?;
    u64::try_from(raw).map_err(|_| Error::InvalidTable("GC task id overflow"))
  }

  /// Drops the cached windows of every auto-increment column of one table.
  fn invalidate_table_auto_id(&self, meta: &TableMeta) {
    self
      .alloc
      .invalidate_table(meta.org_id.get(), meta.db_id.get(), meta.table_id.get());
  }

  /// Removes the durable watermarks of every auto-increment column of one table.
  async fn remove_table_auto_id(&self, meta: &TableMeta, budget: TimeoutBudget) {
    let (org_id, db_id, table_id) = (meta.org_id.get(), meta.db_id.get(), meta.table_id.get());
    self.alloc.invalidate_table(org_id, db_id, table_id);
    if let Err(err) = self
      .alloc
      .remove_table(org_id, db_id, table_id, budget)
      .await
    {
      warn!("auto-id watermarks of table {table_id} stayed: {err}");
    }
  }

  /// Resets every auto-increment column of one table to restart at one.
  ///
  /// Only identity columns and columns with a `nextval` default own a column
  /// watermark. All of them are rewritten in one conditional transaction, and
  /// a table without such a column writes no `SYS_AUTOID` row at all.
  pub async fn restart_identity(&self, meta: &TableMeta, budget: TimeoutBudget) -> Result<()> {
    validate_table(meta)?;
    let (org_id, db_id, table_id) = (meta.org_id.get(), meta.db_id.get(), meta.table_id.get());
    let key_li: Vec<Vec<u8>> = meta
      .column_li
      .iter()
      .filter(|column| is_auto_increment_column(meta, column))
      .map(|column| {
        autoid_key(
          org_id,
          db_id,
          AUTOID_KIND_COLUMN,
          table_id,
          u64::from(column.col_id.get()),
        )
      })
      .collect();
    if key_li.is_empty() {
      return Ok(());
    }
    let zero = 0_i64.to_be_bytes();
    let mut retry = 0_u32;
    loop {
      let deadline = budget.effective_deadline_checked()?;
      let sys_backend = self.sys_backend();
      let txn = sys_backend.begin(deadline).await?;
      let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
      let seen_li = match txn.batch_get(&key_ref_li, deadline).await {
        Ok(li) => li,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      let mutation_li: Vec<CatalogMutation> = key_li
        .iter()
        .zip(seen_li.iter())
        .map(|(key, seen)| {
          let cond = if seen.is_some() {
            WriteCond::IfPresent
          } else {
            WriteCond::IfAbsent
          };
          CatalogMutation::put(key, &zero).with_cond(cond)
        })
        .collect();
      match commit_ddl_txn_mutations(sys_backend, txn, mutation_li, budget).await {
        Ok(_) => break,
        Err(err) if is_retryable_write(&err) && retry < IDENTITY_RESET_RETRY_CNT => {
          retry = retry.saturating_add(1);
          maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
    for column in &meta.column_li {
      if is_auto_increment_column(meta, column) {
        self.alloc.invalidate(AutoIdKey::column(
          org_id,
          db_id,
          table_id,
          column.col_id.get(),
        ));
      }
    }
    Ok(())
  }

  /// Finalises an open task with the real commit timestamp.
  pub(super) async fn finalise_task(
    &self,
    task: &GcTask,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mut finalised = task.clone();
    finalised.drop_ts = commit_ts;
    self.gc.finalise(&self.backend, &finalised, budget).await
  }

  /// Publishes one descriptor phase update fenced by a held shard lease.
  ///
  /// The lease check and its optional renewal share the transaction with the
  /// descriptor write, so a takeover committed between the two rejects the
  /// whole update instead of letting a fenced builder advance the state machine.
  pub(super) async fn write_table_cas_fenced(
    &self,
    meta: &mut TableMeta,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<u64> {
    let (commit_ts, fence) = self
      .write_table_cas_inner(meta, Some(lease), budget)
      .await?;
    self.wait_schema_convergence(fence, budget, abort).await?;
    Ok(commit_ts)
  }
}
