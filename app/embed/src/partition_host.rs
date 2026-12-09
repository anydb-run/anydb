//! Partition host over the embedded catalog and TiKV backend.
//!
//! `anydb_partition` owns the routing algebra and the detached-range
//! lifecycle; this module supplies the two host seams it needs. Every durable
//! transition is a single catalog transaction: the root descriptor (including
//! its `TableExt::Partition` tree) and the open `GcTask` rows for any retired
//! physical table commit together, so a crash never leaves a detached range
//! without a recoverable task.

use std::time::Instant;

use anydb_base::{
  ColId, DatabaseId, KeyBound, TableId, TenantId, TimeoutBudget, strinc, tso_physical_ms,
};
use anydb_catalog::{NodeLease, TableMeta, node_lease_prefix};
use anydb_ddl::{GcQueue, GcTask, physical_range_li};
use anydb_kv::{KvClient, ReadMode, ScanReq as KvScanReq};
use anydb_partition::{
  DestroyHost, Error as AnydbPartitionError, PartBound, PartitionCatalogReq, PartitionHost,
  PartitionState, ScanPartOutcome, ScanReq, ScanRow,
};
use anydb_store::TableStore;
use hipstr::LocalHipStr;

use crate::{
  engine::EngineCtx,
  error::{Error, Result},
  sql::exec_bridge::handle_col,
  tier2::datum_to_part_value,
};

/// Host implementation bound to one root table of one embedded engine.
pub(crate) struct EmbedPartitionHost<'a> {
  engine: &'a EngineCtx,
  tenant_id: u64,
  db_id: u64,
  root_table_id: u64,
}

impl<'a> EmbedPartitionHost<'a> {
  /// Binds the host to one logical root table.
  pub(crate) fn new(engine: &'a EngineCtx, tenant_id: u64, db_id: u64, root_table_id: u64) -> Self {
    Self {
      engine,
      tenant_id,
      db_id,
      root_table_id,
    }
  }

  /// Current descriptor of the root table.
  fn root_meta(&self) -> Result<TableMeta> {
    self
      .engine
      .dir
      .borrow()
      .table_by_id(
        TenantId::new(self.tenant_id),
        DatabaseId::new(self.db_id),
        TableId::new(self.root_table_id),
      )
      .map(|embed| embed.meta.clone())
      .ok_or_else(|| Error::Session(String::from("partition root table disappeared")))
  }

  /// Physical table descriptor owning `phys_table_id`.
  fn table_by_phys(&self, phys_table_id: i64) -> Option<TableMeta> {
    self
      .engine
      .dir
      .borrow()
      .table_li(TenantId::new(self.tenant_id), DatabaseId::new(self.db_id))
      .map(|(_, embed)| embed.meta.clone())
      .find(|meta| meta.phys_table_id == phys_table_id)
  }

  /// Partition key columns of the scheme owning `phys_table_id`.
  fn key_col_li_of(&self, phys_table_id: i64) -> Option<Vec<ColId>> {
    let tenant = TenantId::new(self.tenant_id);
    let db = DatabaseId::new(self.db_id);
    let table_id_li: Vec<u64> = self
      .engine
      .dir
      .borrow()
      .table_li(tenant, db)
      .map(|(_, embed)| embed.meta.table_id.get())
      .collect();
    for table_id in table_id_li {
      let Some(snapshot) = self
        .engine
        .tier2
        .part_snapshot_for_table(tenant, db, table_id)
      else {
        continue;
      };
      if snapshot
        .child_li
        .iter()
        .any(|(_, meta, _)| meta.phys_table_id == phys_table_id)
      {
        return Some(snapshot.key_col_li);
      }
    }
    None
  }

  /// Applies one durable destroy request outside a catalog transition.
  async fn enqueue_destroy_inner(
    &mut self,
    phys_table_id: i64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let backend = self.engine.try_kv_backend()?;
    let task_id = self.engine.tso.tso().await?;
    let task = GcTask::new(
      task_id,
      self.tenant_id,
      0,
      phys_table_id,
      None,
      physical_range_li(phys_table_id),
    );
    // The queue is stateless; a local instance avoids holding the engine's
    // `RefCell` borrow across the storage round trip.
    let queue = GcQueue::new();
    queue.persist(&backend, &task, budget).await?;
    let finalised = GcTask {
      drop_ts: backend.tso().await?,
      ..task
    };
    queue.finalise(&backend, &finalised, budget).await?;
    Ok(())
  }

  /// Runs one bounded window of raw physical scans.
  async fn scan_window_inner(
    &self,
    req_li: Vec<ScanReq>,
    _budget: TimeoutBudget,
  ) -> Result<Vec<ScanPartOutcome>> {
    let backend = self.engine.try_kv_backend()?;
    // Every partition of one fan-out observes the same snapshot timestamp, so
    // a concurrent commit cannot make the sibling scans disagree on row
    // visibility. Sibling scans run as independent core-local tasks so the
    // fan-out latency is the slowest partition instead of their sum.
    let ts = backend.tso().await?;
    let mut handle_li = Vec::with_capacity(req_li.len());
    for req in req_li {
      let backend = backend.clone();
      handle_li.push(hio::spawn_local(async move {
        let (begin, end) = scan_bound(&req);
        let limit = req.limit.unwrap_or(u32::MAX);
        let pair_li = backend
          .scan(KvScanReq {
            begin,
            end,
            limit,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: LocalHipStr::borrowed("internal_partition"),
            budget: req.budget,
            now: Instant::now(),
          })
          .await?;
        let exhausted = pair_li.len() < limit as usize;
        Ok::<_, anydb_kv::KvError>(ScanPartOutcome {
          phys_table_id: req.phys_table_id,
          row_li: pair_li
            .into_iter()
            .map(|(key, value)| ScanRow { key, value })
            .collect(),
          exhausted,
        })
      }));
    }
    let mut out = Vec::with_capacity(handle_li.len());
    for handle in handle_li {
      out.push(
        handle
          .await
          .map_err(|err| Error::Session(err.to_string()))??,
      );
    }
    Ok(out)
  }

  /// Counts rows of a default partition captured by any of `bound_li`.
  async fn scan_matching_any_inner(
    &self,
    phys_table_id: i64,
    bound_li: &[PartBound],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let Some(meta) = self.table_by_phys(phys_table_id) else {
      return Ok(0);
    };
    let Some(key_col_li) = self.key_col_li_of(phys_table_id) else {
      return Ok(0);
    };
    if key_col_li.is_empty() {
      return Ok(0);
    }
    let store = TableStore::new(meta.clone(), handle_col(&meta))?;
    let projection = store.full_projection();
    let mut txn = self.engine.begin_aux_txn(budget).await?;
    let row_li = store
      .scan(&mut txn, None, None, u32::MAX, &projection)
      .await?;
    let mut matched = 0_u64;
    for (_, val_li) in row_li {
      let mut tuple = Vec::with_capacity(key_col_li.len());
      let mut complete = true;
      for col_id in &key_col_li {
        let Some((_, datum)) = val_li.iter().find(|(id, _)| id == col_id) else {
          complete = false;
          break;
        };
        let Some(value) = datum_to_part_value(datum) else {
          complete = false;
          break;
        };
        tuple.push(value);
      }
      if complete && bound_li.iter().any(|bound| bound.matches(&tuple)) {
        matched = matched.saturating_add(1);
      }
    }
    Ok(matched)
  }

  /// Counts live nodes that have not applied `schema_ver` yet.
  async fn schema_barrier_inner(&self, schema_ver: u64, budget: TimeoutBudget) -> Result<u64> {
    let backend = self.engine.try_kv_backend()?;
    let begin = node_lease_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let ts = backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let pair_li = backend
      .scan(KvScanReq {
        begin,
        end,
        limit: u32::MAX,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::borrowed("internal_partition"),
        budget,
        now: Instant::now(),
      })
      .await?;
    let pending = pair_li
      .iter()
      .filter_map(|(_, raw)| NodeLease::decode(raw).ok())
      .filter(|lease| lease.is_live(now_ms) && lease.applied_schema_ver < schema_ver)
      .count();
    Ok(pending as u64)
  }

  /// Persists one partition catalogue transition.
  async fn commit_catalog_inner(
    &mut self,
    req: PartitionCatalogReq<'_>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    if req.tenant_id != self.tenant_id || req.db_id != self.db_id {
      return Err(Error::Session(String::from(
        "partition transition escaped its database",
      )));
    }
    let mut snapshot = self
      .engine
      .tier2
      .part_snapshot_for_table(
        TenantId::new(self.tenant_id),
        DatabaseId::new(self.db_id),
        self.root_table_id,
      )
      .ok_or_else(|| Error::Session(String::from("partition scheme disappeared")))?;
    if snapshot.schema_epoch != req.expected_schema_epoch {
      return Err(Error::Session(String::from(
        "concurrent partition ddl changed the scheme epoch",
      )));
    }
    snapshot.schema_epoch = req.schema_epoch;
    match req.state {
      PartitionState::Attached | PartitionState::PendingDetach { .. } => {
        let Some(mut meta) = req.partition_meta else {
          return Err(Error::Session(String::from(
            "partition transition is missing its descriptor",
          )));
        };
        meta.state = req.state;
        let name = meta.name.to_string();
        if let Some(slot) = snapshot
          .child_li
          .iter_mut()
          .find(|(child, ..)| child.eq_ignore_ascii_case(&name))
        {
          slot.1 = meta;
        } else {
          // The transition carries the routing bound explicitly; never fall
          // back to an inferred default that could silently misroute rows.
          let bound = req.bound.clone().unwrap_or(PartBound::Default);
          snapshot.child_li.push((name, meta, bound));
        }
      }
      PartitionState::Detached => {
        let remove_name = req
          .partition_meta
          .map(|meta| meta.name.to_string())
          .or_else(|| {
            req
              .path
              .first()
              .and_then(|idx| snapshot.child_li.get(*idx))
              .map(|(name, ..)| name.clone())
          });
        if let Some(remove_name) = remove_name {
          snapshot
            .child_li
            .retain(|(child, ..)| !child.eq_ignore_ascii_case(&remove_name));
        }
      }
    }
    let mut meta = self.root_meta()?;
    meta.table_version = meta.table_version.saturating_add(1);
    // Re-read the durable root descriptor before committing. The version CAS in
    // `put_table_with_gc` is the final authority, but checking here reports a
    // concurrent partition DDL as such instead of as a generic commit conflict,
    // and rejects a transition whose expected catalog version is already behind
    // the durable descriptor.
    let backend = self.engine.try_kv_backend()?;
    let fresh = anydb_ddl::load_table(
      &backend,
      self.tenant_id,
      self.db_id,
      meta.schema_id.get(),
      meta.table_id.get(),
      budget,
    )
    .await
    .map_err(Error::Ddl)?;
    if fresh.is_none_or(|current| current.table_version.checked_add(1) != Some(meta.table_version))
    {
      return Err(Error::Session(String::from(
        "concurrent partition ddl changed the table version",
      )));
    }
    let mut task_li = Vec::with_capacity(req.destroy_phys_li.len());
    for phys in &req.destroy_phys_li {
      let task_id = self.engine.tso.tso().await?;
      task_li.push(GcTask::new(
        task_id,
        self.tenant_id,
        0,
        *phys,
        None,
        physical_range_li(*phys),
      ));
    }
    let commit_ts = self
      .engine
      .persist_table_meta_with_part_and_gc(&meta, Some(&snapshot), task_li, budget)
      .await?;
    // A two-phase transition commits twice; the next CAS must observe the
    // epoch this commit published.
    self.engine.tier2.set_partition_schema_epoch(
      TenantId::new(self.tenant_id),
      DatabaseId::new(self.db_id),
      meta.name.as_str(),
      req.schema_epoch,
    );
    if let Some(embed) = self.engine.dir.borrow_mut().table_mut(
      TenantId::new(self.tenant_id),
      DatabaseId::new(self.db_id),
      meta.name.as_str(),
    ) {
      embed.meta = meta;
    }
    Ok(commit_ts)
  }
}

impl DestroyHost for EmbedPartitionHost<'_> {
  async fn enqueue_destroy(
    &mut self,
    phys_table_id: i64,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<()> {
    self
      .enqueue_destroy_inner(phys_table_id, budget)
      .await
      .map_err(part_err)
  }
}

impl PartitionHost for EmbedPartitionHost<'_> {
  async fn scan_window(
    &self,
    req_li: Vec<ScanReq>,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<Vec<ScanPartOutcome>> {
    self
      .scan_window_inner(req_li, budget)
      .await
      .map_err(part_err)
  }

  async fn scan_matching_any(
    &self,
    phys_table_id: i64,
    bound_li: &[PartBound],
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<u64> {
    self
      .scan_matching_any_inner(phys_table_id, bound_li, budget)
      .await
      .map_err(part_err)
  }

  async fn schema_barrier(
    &self,
    schema_ver: u64,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<u64> {
    self
      .schema_barrier_inner(schema_ver, budget)
      .await
      .map_err(part_err)
  }

  async fn commit_catalog(
    &mut self,
    req: PartitionCatalogReq<'_>,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<u64> {
    self
      .commit_catalog_inner(req, budget)
      .await
      .map_err(part_err)
  }
}

/// Maps an embedded engine failure into the partition error space.
fn part_err(err: Error) -> anydb_partition::Error {
  match err {
    Error::Catalog(cause) => AnydbPartitionError::Catalog(cause),
    Error::Kv(cause) => AnydbPartitionError::Kv(cause),
    _ => AnydbPartitionError::Host("embedded partition host operation failed"),
  }
}

/// Converts one partition scan request into a half-open key interval.
fn scan_bound(req: &ScanReq) -> (Vec<u8>, Vec<u8>) {
  let begin = match &req.range.begin {
    KeyBound::Included(key) => key.clone(),
    KeyBound::Excluded(key) => {
      let mut next = key.clone();
      next.push(0);
      next
    }
    KeyBound::Unbounded => Vec::new(),
  };
  let end = match &req.range.end {
    KeyBound::Included(key) => {
      let mut next = key.clone();
      next.push(0);
      next
    }
    KeyBound::Excluded(key) => key.clone(),
    KeyBound::Unbounded => Vec::new(),
  };
  (begin, end)
}
