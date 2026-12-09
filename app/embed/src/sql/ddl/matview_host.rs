//! `anydb_ddl::MatViewHost` implementation backed by `EngineCtx` and TiKV.

use std::time::Instant;

use anydb_base::{DatabaseId, IndexId, SchemaId, TenantId, TimeoutBudget, strinc};
use anydb_catalog::{Error, TableKey, TableMeta, commit_mutation_li_at, gc_task_key};
use anydb_ddl::{
  DestroyHost, DiffOutcome, DiffReq, Error as DdlError, GcQueue, GcTask, MatViewHost,
  Result as DdlResult, SnapshotPage, SnapshotPageReq, SnapshotRow, SwapPhysReq, physical_range_li,
};
use anydb_index::{Handle, IndexEntry, IndexSpec, index_prefix};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::{TableStore, encode_row};
use hipstr::LocalHipStr;

use super::context::KeyPair;
use crate::{
  catalog_store,
  engine::{EngineCtx, ViewEntry},
  error::Error as EmbedError,
  sql::exec_bridge::handle_col,
};

/// Maps an embedded engine error into a DDL host error, preserving CAS races.
fn embed_to_ddl(err: EmbedError, view_id: u64, expected_epoch: u64) -> DdlError {
  match err {
    EmbedError::Kv(kv) => DdlError::Kv(kv),
    EmbedError::Catalog(cat) => {
      if matches!(cat, Error::InvalidTable { .. } | Error::SchemaFence { .. }) {
        DdlError::RefreshEpochChanged {
          view_id,
          expected: expected_epoch,
        }
      } else {
        DdlError::Catalog(cat)
      }
    }
    EmbedError::Store(st) => DdlError::Store(st),
    EmbedError::AutoId(id) => DdlError::AutoId(id),
    // A nested DDL failure already carries a precise diagnostic and SQLSTATE.
    EmbedError::Ddl(ddl) => ddl,
    // Everything else has no typed counterpart but still carries a meaningful
    // message; keep it instead of collapsing to a fixed generic string.
    other => DdlError::HostMsg(other.to_string()),
  }
}

/// Embedded materialized-view refresh host bound to one view and engine core.
pub(super) struct EmbedMatViewHost<'a> {
  engine: &'a EngineCtx,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  view_id: u32,
  view_name: String,
  backing_meta: TableMeta,
  unique_index_id: Option<IndexId>,
  fence_token: u64,
}

impl<'a> EmbedMatViewHost<'a> {
  pub(super) fn new(
    engine: &'a EngineCtx,
    entry: &ViewEntry,
    backing_meta: TableMeta,
    unique_index_id: Option<IndexId>,
    fence_token: u64,
  ) -> Self {
    Self {
      engine,
      tenant_id: backing_meta.tenant_id,
      db_id: backing_meta.db_id,
      schema_id: entry.meta.schema_id,
      view_id: entry.meta.view_id,
      view_name: entry.meta.name.to_string(),
      backing_meta,
      unique_index_id,
      fence_token,
    }
  }

  /// Backing descriptor after the most recent swap (including its new
  /// physical table id and version).
  pub(super) fn backing_meta(&self) -> &TableMeta {
    &self.backing_meta
  }

  fn refresh_fence(
    &self,
    expected_epoch: u64,
    fence_token: u64,
  ) -> catalog_store::ViewRefreshFence {
    catalog_store::ViewRefreshFence {
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      schema_id: self.schema_id,
      view_id: self.view_id,
      expected_epoch,
      fence_token,
    }
  }

  fn unique_spec_for(&self, meta: &TableMeta, index_id: i64) -> DdlResult<IndexSpec> {
    let target_id =
      u64::try_from(index_id).map_err(|_| DdlError::InvalidMatView("negative index id"))?;
    let idx_meta = meta
      .index(IndexId::new(target_id))
      .ok_or(DdlError::Host("concurrent unique index disappeared"))?;
    Ok(IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      idx_meta,
      None,
      None,
    )?)
  }

  fn active_unique_index_id(&self) -> DdlResult<IndexId> {
    self
      .unique_index_id
      .ok_or(DdlError::Host("missing unique index for concurrent diff"))
  }

  async fn enqueue_and_finalise_ranges(
    &self,
    phys_table_id: i64,
    range_li: Vec<KeyPair>,
    budget: TimeoutBudget,
  ) -> DdlResult<()> {
    if range_li.is_empty() {
      return Ok(());
    }
    let backend = self
      .engine
      .try_kv_backend()
      .map_err(|_| DdlError::Host("no TiKV client is attached to this engine"))?;
    let task_id = self.engine.tso.tso().await?;
    let start_ts = self.engine.tso.tso().await?;
    let mut task = GcTask::new(
      task_id,
      self.tenant_id.get(),
      start_ts,
      phys_table_id,
      None,
      range_li,
    );
    let gc_key = gc_task_key(task.tenant_id, task.task_id);
    let mutation_li =
      vec![MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist)];
    let commit_ts = commit_mutation_li_at(
      &backend,
      start_ts,
      mutation_li,
      &gc_key,
      budget,
      "internal_ddl",
    )
    .await?;
    task.drop_ts = commit_ts;
    if let Err(err) = GcQueue::new().finalise(&backend, &task, budget).await {
      log::warn!(
        "GC task {} stayed open after matview cleanup committed: {err}",
        task.task_id
      );
    }
    Ok(())
  }
}

impl DestroyHost for EmbedMatViewHost<'_> {
  async fn enqueue_destroy(&mut self, phys_table_id: i64, budget: TimeoutBudget) -> DdlResult<()> {
    let range_li = physical_range_li(phys_table_id);
    self
      .enqueue_and_finalise_ranges(phys_table_id, range_li, budget)
      .await
  }
}

impl MatViewHost for EmbedMatViewHost<'_> {
  async fn swap_phys_table(&mut self, req: SwapPhysReq, budget: TimeoutBudget) -> DdlResult<()> {
    let entry = self
      .engine
      .dir
      .borrow()
      .view_in(self.tenant_id, self.db_id, self.schema_id, &self.view_name)
      .cloned()
      .ok_or(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: 0,
      })?;
    if self.backing_meta.phys_table_id != req.old_phys_table_id {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: entry.refresh_epoch,
      });
    }
    let mut next_meta = self.backing_meta.clone();
    next_meta.phys_table_id = req.new_phys_table_id;
    next_meta.scope_id = None;
    next_meta.table_version = next_meta.table_version.saturating_add(1);

    let mut range_li = Vec::new();
    for phys_id in &req.destroy_phys_li {
      range_li.extend(physical_range_li(*phys_id));
    }
    let mut task_li = Vec::new();
    if !range_li.is_empty() {
      let task_id = self.engine.tso.tso().await?;
      task_li.push(GcTask::new(
        task_id,
        self.tenant_id.get(),
        0,
        req.old_phys_table_id,
        None,
        range_li,
      ));
    }
    // The descriptor and the view row must move together: a crash between two
    // transactions could publish a view pointing at a table whose metadata was
    // never committed, or vice versa.
    let embed = self
      .engine
      .dir
      .borrow()
      .table_by_id(self.tenant_id, self.db_id, next_meta.table_id)
      .cloned()
      .ok_or(DdlError::HostMsg(String::from(
        "materialized-view backing table disappeared before swap",
      )))?;
    let mut gin_li = self
      .engine
      .tier2
      .gin_snapshot_li_for_table(next_meta.table_id.get());
    let mut hnsw_li = self
      .engine
      .tier2
      .hnsw_snapshot_li_for_table(next_meta.table_id.get());
    // Persist the extension payload against the physical table that becomes
    // visible, so a reload never points these indexes at the retired table.
    for gin in &mut gin_li {
      gin.phys_table_id = next_meta.phys_table_id;
    }
    for hnsw in &mut hnsw_li {
      hnsw.phys_table_id = next_meta.phys_table_id;
      hnsw.scope_id = next_meta.scope_id;
    }
    let part_entry = self.engine.tier2.part_snapshot_for_table(
      self.tenant_id,
      self.db_id,
      next_meta.table_id.get(),
    );
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      &gin_li,
      &hnsw_li,
    );
    let catalog_epoch = self.engine.db_epoch(self.tenant_id, self.db_id);
    let fence = self.refresh_fence(entry.refresh_epoch, self.fence_token);
    let Some((next_entry, committed_tasks)) = catalog_store::swap_matview_atomic(
      &self.engine.catalog,
      catalog_store::SwapMatViewReq {
        fence,
        next_meta: &next_meta,
        expected_table_version: self.backing_meta.table_version,
        catalog_epoch,
        ext_li: &ext_li,
        task_li,
      },
      budget,
    )
    .await
    .map_err(|err| embed_to_ddl(err, req.view_id, entry.refresh_epoch))?
    else {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: entry.refresh_epoch,
      });
    };
    if let Ok(backend) = self.engine.try_kv_backend() {
      let queue = GcQueue::new();
      for task in &committed_tasks {
        if let Err(err) = queue.finalise(&backend, task, budget).await {
          log::warn!(
            "GC task {} stayed open after matview swap: {err}",
            task.task_id
          );
        }
      }
    }
    self.engine.catalog.cache().remove(TableKey::new(
      self.tenant_id,
      self.db_id,
      next_meta.schema_id,
      next_meta.table_id,
    ));
    self
      .engine
      .table_store
      .borrow_mut()
      .remove(&next_meta.table_id);

    {
      let mut dir = self.engine.dir.borrow_mut();
      if let Some(slot) = dir.table_mut_in(
        self.tenant_id,
        self.db_id,
        next_meta.schema_id,
        next_meta.name.as_str(),
      ) {
        slot.meta = next_meta.clone();
      }
      dir.insert_view(self.tenant_id, self.db_id, next_entry);
    }
    self.backing_meta = next_meta;
    Ok(())
  }

  async fn read_ts(&self, _budget: TimeoutBudget) -> DdlResult<u64> {
    self.engine.tso.tso().await.map_err(DdlError::Kv)
  }

  async fn scan_page(
    &self,
    req: SnapshotPageReq,
    budget: TimeoutBudget,
  ) -> DdlResult<SnapshotPage> {
    let backend = self
      .engine
      .try_kv_backend()
      .map_err(|_| DdlError::Host("no TiKV client is attached to this engine"))?;
    let mut snap_meta = self.backing_meta.clone();
    snap_meta.phys_table_id = req.phys_table_id;
    snap_meta.scope_id = None;

    let spec = self.unique_spec_for(&snap_meta, req.index.index_id)?;
    let store = TableStore::new(snap_meta.clone(), handle_col(&snap_meta))?;
    let idx_prefix = index_prefix(req.phys_table_id, spec.index_id, None)?;
    let idx_end = strinc(&idx_prefix).unwrap_or_default();
    let mut begin = Vec::with_capacity(idx_prefix.len() + req.cursor.len());
    begin.extend_from_slice(&idx_prefix);
    begin.extend_from_slice(&req.cursor);

    let pair_li = backend
      .scan(ScanReq {
        begin,
        end: idx_end,
        limit: req.limit,
        ts: req.read_ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::borrowed("internal_ddl"),
        budget,
        now: Instant::now(),
      })
      .await?;
    let exhausted = pair_li.len() < req.limit as usize;
    if pair_li.is_empty() {
      return Ok(SnapshotPage {
        row_li: Vec::new(),
        exhausted: true,
      });
    }

    let mut suffix_li = Vec::with_capacity(pair_li.len());
    let mut row_key_li = Vec::with_capacity(pair_li.len());
    for (raw_idx_key, raw_idx_val) in pair_li {
      let suffix = raw_idx_key
        .strip_prefix(idx_prefix.as_slice())
        .ok_or(DdlError::Host("matview snapshot key escaped index prefix"))?
        .to_vec();
      let decoded = spec.decode(&IndexEntry {
        key: raw_idx_key,
        value: raw_idx_val,
      })?;
      row_key_li.push(store.row_key(&decoded.handle));
      suffix_li.push(suffix);
    }

    let raw_row_li = backend
      .get(GetReq {
        key_li: row_key_li,
        ts: req.read_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::borrowed("internal_ddl")),
      })
      .await?;
    let full_proj = store.full_projection();
    let mut row_li = Vec::with_capacity(suffix_li.len());
    for (key, raw_opt) in suffix_li.into_iter().zip(raw_row_li) {
      let raw = raw_opt.ok_or(DdlError::Host(
        "matview base row missing during snapshot scan",
      ))?;
      let val_li = store.decode(&raw, &full_proj)?;
      // Canonical encoding omits `xmin`, so identical payloads across the live
      // table and fresh staging table compare byte-equal.
      let value = encode_row(&val_li)?;
      row_li.push(SnapshotRow { key, value });
    }
    Ok(SnapshotPage { row_li, exhausted })
  }

  async fn apply_diff(&mut self, req: DiffReq, budget: TimeoutBudget) -> DdlResult<DiffOutcome> {
    if self.backing_meta.phys_table_id != req.expected_phys_table_id {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: req.expected_refresh_epoch,
      });
    }
    let fence = self.refresh_fence(req.expected_refresh_epoch, self.fence_token);
    let valid = catalog_store::verify_view_refresh_fence(&self.engine.catalog, fence, budget)
      .await
      .map_err(|err| embed_to_ddl(err, req.view_id, req.expected_refresh_epoch))?;
    if !valid {
      return Err(DdlError::RefreshEpochChanged {
        view_id: req.view_id,
        expected: req.expected_refresh_epoch,
      });
    }

    let index_id = self.active_unique_index_id()?;
    let index_id_i64 =
      i64::try_from(index_id.get()).map_err(|_| DdlError::InvalidMatView("index id overflow"))?;
    let spec = self.unique_spec_for(&self.backing_meta, index_id_i64)?;
    let store = TableStore::new(self.backing_meta.clone(), handle_col(&self.backing_meta))?;
    let full_proj = store.full_projection();
    let idx_prefix = index_prefix(self.backing_meta.phys_table_id, spec.index_id, None)?;

    let mut deleted = 0_u64;
    let mut updated = 0_u64;
    let mut inserted = 0_u64;

    if !req.delete_key_li.is_empty() || !req.update_li.is_empty() || !req.insert_li.is_empty() {
      let mut txn = self
        .engine
        .begin_aux_txn(budget)
        .await
        .map_err(|err| embed_to_ddl(err, req.view_id, req.expected_refresh_epoch))?;
      for key_suffix in &req.delete_key_li {
        let mut full_key = Vec::with_capacity(idx_prefix.len() + key_suffix.len());
        full_key.extend_from_slice(&idx_prefix);
        full_key.extend_from_slice(key_suffix);
        if let Some(idx_val) = txn.get(&full_key).await? {
          let decoded = spec.decode(&IndexEntry {
            key: full_key,
            value: idx_val,
          })?;
          if store.delete(&mut txn, &decoded.handle).await? {
            deleted = deleted.saturating_add(1);
          }
        }
      }
      for row in &req.update_li {
        let mut full_key = Vec::with_capacity(idx_prefix.len() + row.key.len());
        full_key.extend_from_slice(&idx_prefix);
        full_key.extend_from_slice(&row.key);
        let idx_val = txn
          .get(&full_key)
          .await?
          .ok_or(DdlError::RefreshEpochChanged {
            view_id: req.view_id,
            expected: req.expected_refresh_epoch,
          })?;
        let decoded = spec.decode(&IndexEntry {
          key: full_key,
          value: idx_val,
        })?;
        let val_li = store.decode(&row.value, &full_proj)?;
        if store.update(&mut txn, &decoded.handle, &val_li).await? {
          updated = updated.saturating_add(1);
        }
      }
      for row in &req.insert_li {
        let row_id = self
          .engine
          .alloc_row_id(self.tenant_id, self.db_id, budget)
          .await
          .map_err(|err| embed_to_ddl(err, req.view_id, req.expected_refresh_epoch))?;
        let handle = Handle::Int(row_id);
        let val_li = store.decode(&row.value, &full_proj)?;
        store.insert(&mut txn, &handle, &val_li)?;
        inserted = inserted.saturating_add(1);
      }
      txn.commit().await?;
    }

    let mut refresh_epoch = req.expected_refresh_epoch;
    if req.final_chunk {
      let mut destroy_ranges = Vec::new();
      for phys_id in &req.destroy_phys_li {
        destroy_ranges.extend(physical_range_li(*phys_id));
      }
      let mut task_li = Vec::new();
      if !destroy_ranges.is_empty() {
        let task_id = self.engine.tso.tso().await?;
        let task_phys = req
          .destroy_phys_li
          .first()
          .copied()
          .unwrap_or(req.expected_phys_table_id);
        task_li.push(GcTask::new(
          task_id,
          self.tenant_id.get(),
          0,
          task_phys,
          None,
          destroy_ranges,
        ));
      }
      let Some((next_entry, committed_tasks)) =
        catalog_store::finish_view_refresh(&self.engine.catalog, fence, task_li, budget)
          .await
          .map_err(|err| embed_to_ddl(err, req.view_id, req.expected_refresh_epoch))?
      else {
        return Err(DdlError::RefreshEpochChanged {
          view_id: req.view_id,
          expected: req.expected_refresh_epoch,
        });
      };
      if let Ok(backend) = self.engine.try_kv_backend() {
        let queue = GcQueue::new();
        for task in &committed_tasks {
          if let Err(err) = queue.finalise(&backend, task, budget).await {
            log::warn!(
              "GC task {} stayed open after concurrent matview refresh: {err}",
              task.task_id
            );
          }
        }
      }
      refresh_epoch = next_entry.refresh_epoch;
      self
        .engine
        .dir
        .borrow_mut()
        .insert_view(self.tenant_id, self.db_id, next_entry);
    }

    Ok(DiffOutcome {
      deleted,
      updated,
      inserted,
      refresh_epoch,
    })
  }

  async fn begin_refresh(
    &mut self,
    view_id: u64,
    expected_refresh_epoch: u64,
    budget: TimeoutBudget,
  ) -> DdlResult<()> {
    let token = self.engine.tso.tso().await?;
    let fence = self.refresh_fence(expected_refresh_epoch, token);
    let Some(claimed) = catalog_store::claim_view_refresh(&self.engine.catalog, fence, budget)
      .await
      .map_err(|err| embed_to_ddl(err, view_id, expected_refresh_epoch))?
    else {
      return Err(DdlError::RefreshEpochChanged {
        view_id,
        expected: expected_refresh_epoch,
      });
    };
    self.fence_token = token;
    self
      .engine
      .dir
      .borrow_mut()
      .insert_view(self.tenant_id, self.db_id, claimed);
    Ok(())
  }

  async fn abort_refresh(
    &mut self,
    view_id: u64,
    expected_refresh_epoch: u64,
    published_chunk: bool,
    budget: TimeoutBudget,
  ) -> DdlResult<()> {
    let fence = self.refresh_fence(expected_refresh_epoch, self.fence_token);
    if let Some(updated) =
      catalog_store::abort_view_refresh(&self.engine.catalog, fence, published_chunk, budget)
        .await
        .map_err(|err| embed_to_ddl(err, view_id, expected_refresh_epoch))?
    {
      self
        .engine
        .dir
        .borrow_mut()
        .insert_view(self.tenant_id, self.db_id, updated);
    }
    Ok(())
  }
}
