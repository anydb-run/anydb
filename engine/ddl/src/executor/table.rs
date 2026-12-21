//! Table lifecycle and descriptor CAS writes.

use std::time::Instant;

use anydb_autoid::AutoIdKey;
use anydb_base::{OwnedDatum, ScopeId, TimeoutBudget, next_key, tso_physical_ms};
use anydb_catalog::{
  AUTOID_KIND_COLUMN, CatalogNameKind, ColumnMeta, FIRST_USER_OID, SchemaDiffKind, TableExtList,
  TableMeta, autoid_key, db_key, gc_task_open_key, meta_name_key, obj_key, oid_key, schema_key,
};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::{ssi_scope_range, ssi_table_range};
use hio::maybe_yield;
use hio_sync::AbortToken;
use log::warn;

use super::{
  DdlExecutor, ResetTableByte, SchemaEpoch, detached_abort, index_id_li, is_retryable_write,
  table_pair_li, validate_column_li, validate_same_identity, validate_table,
};
use crate::{
  error::{Error, Result},
  gc::{GcTask, physical_range_li, scope_range_li},
  job::{TableLease, commit_mutation_li_at},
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

impl<B: KvClient> DdlExecutor<B> {
  /// Publishes one table descriptor and its reverse OID row atomically.
  pub async fn create_table(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<super::DdlOutcome> {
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
  ) -> Result<super::DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    let (commit_ts, _fence) = self
      .retry_schema_cas(budget, |start_ts| async move {
        let mut parent_li = self.lock_parent_key_li(meta, start_ts, budget).await?;
        let mut mutation_li =
          table_pair_li(meta, self.catalog_epoch(meta.org_id, meta.db_id), ext_li)?;
        // A concurrent CREATE of the same object or OID must conflict instead
        // of being silently overwritten.
        for entry in &mut mutation_li {
          entry.assertion = Some(Assertion::NotExist);
        }
        mutation_li.append(&mut parent_li);
        let (fence, schema_li) = self
          .schema_mutation_li(meta, start_ts, SchemaDiffKind::Create, budget)
          .await?;
        mutation_li.extend(schema_li);
        let commit_ts = self.commit_schema_li(start_ts, mutation_li, budget).await?;
        Ok((commit_ts, fence))
      })
      .await?;
    // A pure `CREATE TABLE` publishes a new key with a `NotExist` assertion and
    // is observed by every node through CDC, so it needs no MDL acknowledgement
    // round: there is no prior descriptor whose readers could be stale.
    Ok(super::DdlOutcome {
      commit_ts,
      table_version: meta.table_version,
      old_phys_table_id: meta.phys_table_id,
      new_phys_table_id: Some(meta.phys_table_id),
      old_scope_id: meta.scope_id.map(ScopeId::get),
      new_scope_id: meta.scope_id.map(ScopeId::get),
      gc_task_id: None,
      reset_byte_li: Vec::new(),
    })
  }

  /// Reads the parent rows and locks the schema row of one descriptor.
  ///
  /// The schema row already encodes the owning database, so it alone fences a
  /// concurrent `DROP DATABASE`/`DROP SCHEMA`. Locking the database row as well
  /// would serialize every concurrent `CREATE TABLE` of one database on a
  /// single key for no additional safety.
  async fn lock_parent_key_li(
    &self,
    meta: &TableMeta,
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<MutationEntry>> {
    let db = db_key(meta.org_id.get(), meta.db_id.get());
    let schema = schema_key(meta.org_id.get(), meta.db_id.get(), meta.schema_id.get());
    let raw_li = self
      .backend
      .get(GetReq {
        key_li: vec![db.clone(), schema.clone()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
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
      MutationEntry::lock(&schema).with_assertion(Assertion::Exist),
    ])
  }

  /// Swaps the physical identity of a table in one catalog transaction.
  pub async fn truncate_table(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<super::DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    // Allocate the replacement identity exactly once. Allocating inside the CAS
    // retry would leak one physical table or scope id per conflict.
    let probe_ts = self.backend.tso().await?;
    let (probe, _) = self.read_current(meta, probe_ts, budget).await?;
    validate_same_identity(&probe, meta)?;
    if probe.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    let now_ms = tso_physical_ms(probe_ts);
    let candidate_scope = match probe.scope_id {
      Some(_) => Some(self.alloc.next_scope_id(now_ms, budget).await?),
      None => None,
    };
    let candidate_phys = match probe.scope_id {
      Some(_) => None,
      None => Some(
        self
          .alloc_database_phys_table_id(meta.org_id, meta.db_id, now_ms, budget)
          .await?,
      ),
    };
    let task_id = self.next_task_id(probe_ts, budget).await?;
    let (outcome, fence) = self
      .retry_schema_cas(budget, |start_ts| async move {
        let (current, ext_li) = self.read_current(meta, start_ts, budget).await?;
        validate_same_identity(&current, meta)?;
        if current.table_version != meta.table_version {
          return Err(Error::InvalidTable(
            "concurrent ddl changed the table descriptor",
          ));
        }
        let index_id_li = index_id_li(&current)?;
        let mut next = current.clone();
        next.table_version = next.table_version.saturating_add(1);
        let (old_phys, new_phys, old_scope, new_scope, range_li) = match current.scope_id {
          Some(scope) => {
            let next_scope = candidate_scope.ok_or(Error::InvalidTable(
              "truncate identity changed concurrently",
            ))?;
            next.scope_id = Some(next_scope);
            (
              current.phys_table_id,
              current.phys_table_id,
              Some(scope.get()),
              Some(next_scope.get()),
              scope_range_li(current.phys_table_id, scope.get(), &index_id_li),
            )
          }
          None => {
            let next_phys = candidate_phys.ok_or(Error::InvalidTable(
              "truncate identity changed concurrently",
            ))?;
            next.phys_table_id = next_phys;
            (
              current.phys_table_id,
              next_phys,
              None,
              None,
              physical_range_li(current.phys_table_id),
            )
          }
        };
        let mut task = GcTask::new(
          task_id,
          current.org_id.get(),
          start_ts,
          old_phys,
          old_scope,
          range_li,
        );
        task.stamp_keyspace(self.backend().keyspace(), self.keyspace_slot);
        let (mut fence, mut mutation_li) = self
          .schema_mutation_li(&next, start_ts, SchemaDiffKind::Alter, budget)
          .await?;
        let obj = obj_key(
          next.org_id.get(),
          next.db_id.get(),
          next.schema_id.get(),
          next.table_id.get(),
        );
        mutation_li.push(
          MutationEntry::put(
            &obj,
            &next.encode_with_ext(self.catalog_epoch(next.org_id, next.db_id), &ext_li)?,
          )
          .with_assertion(Assertion::Exist),
        );
        let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
        mutation_li
          .push(MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist));
        let commit_ts = self.commit_schema_li(start_ts, mutation_li, budget).await?;
        fence.epoch = commit_ts;
        if let Err(err) = self.finalise_task(&task, commit_ts, budget).await {
          warn!(
            "GC task {} stayed open after its DDL committed: {err}",
            task.task_id
          );
        }
        let outcome = super::DdlOutcome {
          commit_ts,
          table_version: next.table_version,
          old_phys_table_id: old_phys,
          new_phys_table_id: Some(new_phys),
          old_scope_id: old_scope,
          new_scope_id: new_scope,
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
      .purge_ssi_range(
        outcome.old_phys_table_id,
        outcome.old_scope_id.map(ScopeId::new),
        budget,
      )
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
  pub async fn drop_table(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<super::DdlOutcome> {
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
  ) -> Result<super::DdlOutcome> {
    self.drop_table_inner(meta, false, budget).await
  }

  async fn drop_table_inner(
    &self,
    meta: &TableMeta,
    queue_gc: bool,
    budget: TimeoutBudget,
  ) -> Result<super::DdlOutcome> {
    validate_table(meta)?;
    let (outcome, fence) = self
      .retry_schema_cas(budget, |start_ts| async move {
        let (current, _ext_li) = self.read_current(meta, start_ts, budget).await?;
        validate_same_identity(&current, meta)?;
        if current.table_version != meta.table_version {
          return Err(Error::InvalidTable(
            "concurrent ddl changed the table descriptor",
          ));
        }
        let index_id_li = index_id_li(&current)?;
        let range_li = match current.scope_id {
          Some(scope) => scope_range_li(current.phys_table_id, scope.get(), &index_id_li),
          None => physical_range_li(current.phys_table_id),
        };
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
            current.scope_id.map(ScopeId::get),
            range_li,
          );
          task.stamp_keyspace(self.backend().keyspace(), self.keyspace_slot);
          task
        });
        let (mut fence, mut mutation_li) = self
          .schema_mutation_li(&current, start_ts, SchemaDiffKind::Drop, budget)
          .await?;
        let obj = obj_key(
          current.org_id.get(),
          current.db_id.get(),
          current.schema_id.get(),
          current.table_id.get(),
        );
        mutation_li.push(MutationEntry::delete(&obj).with_assertion(Assertion::Exist));
        let name = meta_name_key(
          current.org_id.get(),
          current.db_id.get(),
          current.schema_id.get(),
          CatalogNameKind::Table,
          current.name.as_str(),
        );
        mutation_li.push(MutationEntry::delete(&name).with_assertion(Assertion::Exist));
        if current.pg_oid >= FIRST_USER_OID {
          let oid = oid_key(current.org_id.get(), current.db_id.get(), current.pg_oid);
          mutation_li.push(MutationEntry::delete(&oid).with_assertion(Assertion::Exist));
        }
        if let Some(task) = task.as_ref() {
          let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
          mutation_li
            .push(MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist));
        }
        let commit_ts = self.commit_schema_li(start_ts, mutation_li, budget).await?;
        fence.epoch = commit_ts;
        if let Some(task) = task.as_ref()
          && let Err(err) = self.finalise_task(task, commit_ts, budget).await
        {
          warn!(
            "GC task {} stayed open after its DDL committed: {err}",
            task.task_id
          );
        }
        let outcome = super::DdlOutcome {
          commit_ts,
          table_version: current.table_version,
          old_phys_table_id: current.phys_table_id,
          new_phys_table_id: None,
          old_scope_id: current.scope_id.map(ScopeId::get),
          new_scope_id: None,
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
    if let Err(err) = self
      .purge_ssi_range(meta.phys_table_id, meta.scope_id, budget)
      .await
    {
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
  pub async fn alter_table(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<super::DdlOutcome> {
    let start_ts = self.backend.tso().await?;
    let (_current, ext_li) = self.read_current(meta, start_ts, budget).await?;
    self.alter_table_with_ext(meta, &ext_li, budget).await
  }

  /// Publishes a descriptor with explicit dialect extensions.
  pub async fn alter_table_with_ext(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<super::DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    let (outcome, fence) = self
      .retry_schema_cas(budget, |start_ts| async move {
        let (current, _) = self.read_current(meta, start_ts, budget).await?;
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
        let (mut fence, mut mutation_li) = self
          .schema_mutation_li(&next, start_ts, SchemaDiffKind::Alter, budget)
          .await?;
        let obj = obj_key(
          next.org_id.get(),
          next.db_id.get(),
          next.schema_id.get(),
          next.table_id.get(),
        );
        mutation_li.push(
          MutationEntry::put(
            &obj,
            &next.encode_with_ext(self.catalog_epoch(next.org_id, next.db_id), ext_li)?,
          )
          .with_assertion(Assertion::Exist),
        );
        let commit_ts = self.commit_schema_li(start_ts, mutation_li, budget).await?;
        fence.epoch = commit_ts;
        let outcome = super::DdlOutcome {
          commit_ts,
          table_version: next.table_version,
          old_phys_table_id: next.phys_table_id,
          new_phys_table_id: Some(next.phys_table_id),
          old_scope_id: next.scope_id.map(ScopeId::get),
          new_scope_id: next.scope_id.map(ScopeId::get),
          gc_task_id: None,
          reset_byte_li: Vec::new(),
        };
        Ok((outcome, fence))
      })
      .await?;
    let abort = detached_abort();
    self.wait_schema_convergence(fence, budget, &abort).await?;
    Ok(outcome)
  }

  /// Removes every SSI range-epoch key below one table or scope range in
  /// bounded batches so one transaction never exceeds the batch byte budget.
  async fn purge_ssi_range(
    &self,
    phys_table_id: i64,
    scope_id: Option<ScopeId>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    const SSI_DELETE_PAGE: u32 = 1_024;
    let (begin, end) = match scope_id {
      Some(scope) => ssi_scope_range(phys_table_id, Some(scope)).to_kv_bounds(),
      None => ssi_table_range(phys_table_id).to_kv_bounds(),
    };
    let mut cursor = begin;
    loop {
      let start_ts = self.backend.tso().await?;
      let page = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: SSI_DELETE_PAGE,
          ts: start_ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_DDL_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?;
      let full_page = page.len() == SSI_DELETE_PAGE as usize;
      let last = page.last().map(|(k, _)| k.clone());
      if page.is_empty() {
        break;
      }
      let mutation_li: Vec<MutationEntry> = page
        .into_iter()
        .map(|(key, _)| MutationEntry::delete(&key))
        .collect();
      commit_mutation_li_at(&self.backend, mutation_li, start_ts, budget).await?;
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
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      let sys_backend = self.sys_backend();
      let start_ts = sys_backend.tso().await?;
      let seen_li = self
        .sys_backend
        .get(GetReq {
          key_li: key_li.clone(),
          ts: start_ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(crate::INTERNAL_DDL_SOURCE),
        })
        .await?;
      let mutation_li: Vec<MutationEntry> = key_li
        .iter()
        .zip(seen_li.iter())
        .map(|(key, seen)| {
          let assertion = if seen.is_some() {
            Assertion::Exist
          } else {
            Assertion::NotExist
          };
          MutationEntry::put(key, &zero).with_assertion(assertion)
        })
        .collect();
      match commit_mutation_li_at(sys_backend, mutation_li, start_ts, budget).await {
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
  /// The lease check and its optional renewal share the timestamp and the
  /// transaction with the descriptor write, so a takeover committed between
  /// the two rejects the whole update instead of letting a fenced builder
  /// advance the state machine.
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

  /// Shared implementation of the fenced and unfenced descriptor CAS write.
  async fn write_table_cas_inner(
    &self,
    meta: &mut TableMeta,
    lease: Option<&TableLease<'_, B>>,
    budget: TimeoutBudget,
  ) -> Result<(u64, SchemaEpoch)> {
    let (next, fence, commit_ts) = self
      .retry_schema_cas(budget, |start_ts| {
        let snapshot = meta.clone();
        async move {
          let (current, ext_li) = self
            .read_table(
              (
                snapshot.org_id.get(),
                snapshot.db_id.get(),
                snapshot.schema_id.get(),
                snapshot.table_id.get(),
              ),
              start_ts,
              budget,
            )
            .await?
            .ok_or(Error::TableNotFound(snapshot.table_id.get()))?;
          if current.phys_table_id != snapshot.phys_table_id
            || current.scope_id != snapshot.scope_id
          {
            return Err(Error::InvalidTable(
              "concurrent ddl changed the physical table identity",
            ));
          }
          if current.table_version != snapshot.table_version {
            return Err(Error::InvalidTable(
              "concurrent ddl changed the table descriptor",
            ));
          }
          for index in &snapshot.index_li {
            for column in index.key_col_li.iter().chain(index.include_col_li.iter()) {
              if current.column(*column).is_none() {
                return Err(Error::InvalidTable(
                  "an index column was dropped by a concurrent DDL",
                ));
              }
            }
          }
          let mut next = snapshot;
          next.table_version = current.table_version.saturating_add(1);
          let (mut fence, mut mutation_li) = self
            .schema_mutation_li(&next, start_ts, SchemaDiffKind::Alter, budget)
            .await?;
          let obj = obj_key(
            next.org_id.get(),
            next.db_id.get(),
            next.schema_id.get(),
            next.table_id.get(),
          );
          mutation_li.push(
            MutationEntry::put(
              &obj,
              &next.encode_with_ext(self.catalog_epoch(next.org_id, next.db_id), &ext_li)?,
            )
            .with_assertion(Assertion::Exist),
          );
          if let Some(lease) = lease {
            mutation_li.extend(lease.fence_mutation_li(start_ts, true, budget).await?);
          }
          let commit_ts = self.commit_schema_li(start_ts, mutation_li, budget).await?;
          fence.epoch = commit_ts;
          Ok((next, fence, commit_ts))
        }
      })
      .await?;
    *meta = next;
    Ok((commit_ts, fence))
  }
}
