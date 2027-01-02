//! Partition host over the embedded catalog and KV backend.
//!
//! `anydb_partition` owns the routing algebra and the detached-range
//! lifecycle; this module supplies the two host seams it needs. Every durable
//! transition is a single catalog transaction: the root descriptor (including
//! its `TableExt::Partition` tree) and the open `GcTask` rows for any retired
//! physical table commit together, so a crash never leaves a detached range
//! without a recoverable task.

use anydb_base::{
  ColId, DatabaseId, Error as BaseError, KeyBound, OrgId, TableId, TimeoutBudget, tso_to_hlc_u64,
};
use anydb_catalog::TableMeta;
use anydb_ddl::{Error as DdlError, GcTask, SchemaEpoch, physical_range_li};
use anydb_partition::{
  Error as AnydbPartitionError, PartBound, PartitionCatalogReq, PartitionHost, PartitionState,
  ScanPartOutcome, ScanReq, ScanRow,
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::{Error as StoreError, TableStore};
use anydb_tuple::RowKeyAad;
use hio_sync::{AbortSource, AbortToken};

use crate::{
  Error, Result,
  engine::EngineCtx,
  sql::{EmbedTable, exec_bridge::handle_col},
  tier2::try_datum_to_part_value,
};

/// Bounded page size when scanning a default partition during attach validation.
const MATCH_SCAN_PAGE: u32 = 1_024;

/// Host implementation bound to one root table of one embedded engine.
pub struct EmbedPartitionHost<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  engine: &'a EngineCtx<B, P>,
  org_id: u64,
  db_id: u64,
  root_table_id: u64,
  abort: Option<AbortToken>,
  attached: Option<(&'a EmbedTable, Box<EmbedTable>)>,
  retire_phys_id: Option<i64>,
}

impl<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedPartitionHost<'a, B, P> {
  /// Binds the host to one logical root table.
  pub fn new(engine: &'a EngineCtx<B, P>, org_id: u64, db_id: u64, root_table_id: u64) -> Self {
    Self {
      engine,
      org_id,
      db_id,
      root_table_id,
      abort: None,
      attached: None,
      retire_phys_id: None,
    }
  }

  /// Binds a statement cancellation token to this host.
  pub fn with_abort(mut self, abort: AbortToken) -> Self {
    self.abort = Some(abort);
    self
  }

  /// Publish the inherited keys and the routing change under one version fence.
  pub(crate) fn with_attached_fk(mut self, root: &'a EmbedTable, child: Box<EmbedTable>) -> Self {
    self.attached = Some((root, child));
    self
  }

  /// Retires one replaced physical table id atomically alongside the partition commit.
  pub(crate) fn with_retired_phys(mut self, phys_table_id: i64) -> Self {
    self.retire_phys_id = Some(phys_table_id);
    self
  }

  /// Current descriptor of the root table.
  fn root_table(&self) -> Result<EmbedTable> {
    self
      .engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(self.org_id),
        DatabaseId::new(self.db_id),
        TableId::new(self.root_table_id),
      )
      .cloned()
      .ok_or_else(|| Error::Session(Box::new(String::from("partition root table disappeared"))))
  }

  /// Physical table descriptor owning `phys_table_id`.
  fn table_by_phys(&self, phys_table_id: i64) -> Option<TableMeta> {
    self
      .engine
      .catalog
      .dir
      .borrow()
      .table_li(OrgId::new(self.org_id), DatabaseId::new(self.db_id))
      .map(|(_, embed)| embed.meta.clone())
      .find(|meta| meta.phys_table_id == phys_table_id)
  }

  /// Partition parent descriptor and key columns of the scheme owning `phys_table_id`.
  fn key_col_li_of(&self, phys_table_id: i64) -> Option<(TableMeta, Vec<ColId>)> {
    let org = OrgId::new(self.org_id);
    let db = DatabaseId::new(self.db_id);
    let mut stack = vec![self.root_table_id];
    let mut steps = 0_usize;
    while let Some(table_id) = stack.pop() {
      steps = steps.saturating_add(1);
      if steps > 1_024 {
        break;
      }
      let Some(snapshot) = self.engine.tier2.part_snapshot_for_table(org, db, table_id) else {
        continue;
      };
      if snapshot.root_phys_table_id == phys_table_id
        || snapshot
          .child_li
          .iter()
          .any(|(_, meta, _)| meta.phys_table_id == phys_table_id)
      {
        let parent_meta = self
          .engine
          .catalog
          .dir
          .borrow()
          .table_by_id(org, db, TableId::new(snapshot.root_table_id))
          .map(|embed| embed.meta.clone())?;
        return Some((parent_meta, snapshot.key_col_li));
      }
      for (_, meta, _) in snapshot.child_li {
        stack.push(meta.table_id);
      }
    }
    None
  }

  /// Runs one bounded window of raw physical scans.
  async fn scan_window_inner(
    &self,
    req_li: Vec<ScanReq>,
    _budget: TimeoutBudget,
  ) -> Result<Vec<ScanPartOutcome>> {
    let backend = self.engine.kv_backend();
    // Every partition of one fan-out observes the same snapshot timestamp, so
    // a concurrent commit cannot make the sibling scans disagree on row
    // visibility. Sibling scans run as independent core-local tasks so the
    // fan-out latency is the slowest partition instead of their sum.
    let ts = self.engine.store.tso.tso().await?;
    let read_ts = tso_to_hlc_u64(ts);
    let mut handle_li = Vec::with_capacity(req_li.len());
    for req in req_li {
      let backend = backend.clone();
      handle_li.push(hio_exec::spawn_local(async move {
        req.budget.check_now().map_err(scan_budget_err)?;
        let (begin, end) = scan_bound(&req);
        let limit = req.limit.unwrap_or(u32::MAX);
        let deadline = req
          .budget
          .effective_deadline_checked()
          .map_err(scan_budget_err)?;
        let pair_li = backend
          .scan(
            &KeyRange::forward(begin, end, limit as usize),
            Some(read_ts),
            deadline,
          )
          .await?;
        let exhausted = pair_li.len() < limit as usize;
        Ok::<_, Error>(ScanPartOutcome {
          phys_table_id: req.phys_table_id,
          row_li: pair_li
            .into_iter()
            .map(|pair| ScanRow {
              key: pair.key,
              value: pair.val,
            })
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
          .map_err(|err| Error::Session(Box::new(err.to_string())))??,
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
      return Err(Error::Session(Box::new(format!(
        "default partition physical table {phys_table_id} disappeared"
      ))));
    };
    let Some((parent_meta, parent_key_col_li)) = self.key_col_li_of(phys_table_id) else {
      return Err(Error::Session(Box::new(format!(
        "default partition physical table {phys_table_id} has no partition key metadata"
      ))));
    };
    if parent_key_col_li.is_empty() {
      return Err(Error::Session(Box::new(format!(
        "default partition physical table {phys_table_id} has an empty partition key"
      ))));
    }
    // Parent and attached child descriptors keep independent ColId spaces, and
    // ATTACH allows a different column order, so resolve every key column by
    // name before decoding child rows.
    let mut key_col_li = Vec::with_capacity(parent_key_col_li.len());
    for parent_col_id in parent_key_col_li {
      let parent_col = parent_meta.column(parent_col_id).ok_or_else(|| {
        Error::Session(Box::new(format!(
          "partition key column {parent_col_id:?} is missing from parent table"
        )))
      })?;
      let child_col = meta
        .column_li
        .iter()
        .find(|column| !column.dropped && column.name.as_str() == parent_col.name.as_str())
        .ok_or_else(|| {
          Error::Session(Box::new(format!(
            "default partition \"{}\" is missing partition key column \"{}\"",
            meta.name.as_str(),
            parent_col.name.as_str()
          )))
        })?;
      key_col_li.push(child_col.col_id);
    }
    let store = TableStore::new(meta.clone(), handle_col(&meta))?;
    let mut txn = self.engine.begin_aux_txn(budget).await?;
    let (mut cursor, stop) = store.row_span(None, None);
    let mut matched = 0_u64;
    loop {
      let pair_li = txn
        .scan_scoped(meta.phys_table_id, (&cursor, &stop), MATCH_SCAN_PAGE, false)
        .await?;
      let page_len = pair_li.len();
      let Some(mut last_key) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      for (key, raw) in pair_li {
        let val_li = store.decode(&raw, &key_col_li, RowKeyAad::new(txn.keyspace_id(), &key))?;
        let mut tuple = Vec::with_capacity(key_col_li.len());
        for col_id in &key_col_li {
          let Some((_, datum)) = val_li.iter().find(|(id, _)| id == col_id) else {
            return Err(Error::Session(Box::new(format!(
              "partition key column {col_id:?} is missing from default partition \"{}\"",
              meta.name.as_str()
            ))));
          };
          let value = try_datum_to_part_value(datum).map_err(|err| {
            Error::Session(Box::new(format!(
              "default partition \"{}\" has an invalid partition key: {err}",
              meta.name.as_str()
            )))
          })?;
          tuple.push(value);
        }
        if bound_li.iter().any(|bound| bound.matches(&tuple)) {
          matched = matched.saturating_add(1);
        }
      }
      if page_len < MATCH_SCAN_PAGE as usize {
        break;
      }
      last_key.push(0);
      if !stop.is_empty() && last_key >= stop {
        break;
      }
      cursor = last_key;
    }
    Ok(matched)
  }

  /// Waits until every live node applied `schema_ver`.
  ///
  /// The pending-detach transition was committed by this node, so the local
  /// core may prove that exact fence without raising the node's consumed
  /// control watermark. Peer nodes must still report a consumed watermark at or
  /// above the fence through their durable leases; a lagging node only keeps
  /// the barrier alive until its lease expires.
  async fn schema_barrier_inner(&self, schema_ver: u64, budget: TimeoutBudget) -> Result<u64> {
    let executor = self
      .engine
      .ddl_executor()
      .map_err(|err| Error::Ddl(Box::new(err)))?;
    let fence = SchemaEpoch {
      org_id: OrgId::new(self.org_id),
      db_id: DatabaseId::new(self.db_id),
      epoch: schema_ver,
    };
    let detached = AbortSource::new().token();
    let abort = self.abort.as_ref().unwrap_or(&detached);
    executor
      .schema_barrier_with_local_commit(fence, budget, abort)
      .await
      .map_err(|err| Error::Ddl(Box::new(err)))?;
    Ok(0)
  }

  /// Persists one partition catalogue transition.
  async fn commit_catalog_inner(
    &mut self,
    req: PartitionCatalogReq<'_>,
    budget: TimeoutBudget,
  ) -> anydb_partition::Result<u64> {
    if req.org_id != self.org_id || req.db_id != self.db_id {
      return Err(AnydbPartitionError::Host(
        "partition transition escaped its database",
      ));
    }
    let org = OrgId::new(self.org_id);
    let db = DatabaseId::new(self.db_id);
    let mut snapshot = self
      .engine
      .tier2
      .part_snapshot_for_table(org, db, self.root_table_id)
      .ok_or(AnydbPartitionError::Host("partition scheme disappeared"))?;
    if snapshot.schema_epoch != req.expected_schema_epoch {
      return Err(AnydbPartitionError::CatalogEpochChanged {
        expected: req.expected_schema_epoch,
        actual: snapshot.schema_epoch,
      });
    }
    snapshot.schema_epoch = req.schema_epoch;
    let (mut root, mut partition) = match self.attached.take() {
      Some((root, child)) => (root.clone(), Some(child)),
      None => (self.root_table().map_err(part_err)?, None),
    };
    match req.state {
      PartitionState::Attached | PartitionState::PendingDetach { .. } => {
        let Some(mut meta) = req.partition_meta else {
          return Err(AnydbPartitionError::InvalidBound(
            "partition transition is missing its descriptor",
          ));
        };
        meta.state = req.state;
        let name = meta.name.to_string();
        if let Some(slot) = snapshot.child_li.iter_mut().find(|(child, child_meta, _)| {
          if meta.table_id != 0 && child_meta.table_id != 0 {
            child_meta.table_id == meta.table_id
          } else {
            child == &name
          }
        }) {
          slot.1 = meta;
        } else {
          let Some(bound) = req.bound.clone() else {
            return Err(AnydbPartitionError::InvalidBound(
              "partition transition is missing its routing bound",
            ));
          };
          snapshot.child_li.push((name, meta, bound));
        }
      }
      PartitionState::Detached => {
        let index = if let Some(meta) = req.partition_meta {
          snapshot.child_li.iter().position(|(child, child_meta, _)| {
            if meta.table_id != 0 && child_meta.table_id != 0 {
              child_meta.table_id == meta.table_id
            } else {
              child == meta.name.as_str()
            }
          })
        } else {
          req
            .path
            .first()
            .copied()
            .filter(|idx| *idx < snapshot.child_li.len())
        };
        if let Some(index) = index {
          let (_, child, _) = snapshot.child_li.remove(index);
          // Only direct copies become local. Their own descendants keep the same parent OID.
          partition = self
            .engine
            .catalog
            .dir
            .borrow()
            .table_by_id(org, db, TableId::new(child.table_id))
            .filter(|table| {
              table
                .meta
                .foreign_key_li
                .iter()
                .any(|fk| fk.parent_oid.is_some())
            })
            .map(|table| {
              let mut copy = Box::new(table.clone());
              for fk in &mut copy.meta.foreign_key_li {
                fk.parent_oid = None;
              }
              copy
            });
        }
      }
    }
    if let Some(child) = &mut partition {
      child.meta.table_version = child.meta.table_version.saturating_add(1);
    }
    let mut destroy_phys_li = req.destroy_phys_li.clone();
    if let Some(retired) = self.retire_phys_id.take() {
      destroy_phys_li.push(retired);
    }
    let mut task_li = Vec::with_capacity(destroy_phys_li.len());
    for phys in &destroy_phys_li {
      let task_id = self
        .engine
        .store
        .tso
        .tso()
        .await
        .map_err(AnydbPartitionError::Kv)?;
      task_li.push(GcTask::new(
        task_id,
        self.org_id,
        0,
        *phys,
        physical_range_li(*phys),
      ));
    }
    let commit_ts = self
      .engine
      .persist_partition(&mut root, &snapshot, partition.as_deref(), task_li, budget)
      .await
      .map_err(part_err)?;
    if let Some(child) = partition {
      self.engine.evict_table_store(&child.meta);
      self.engine.catalog.dir.borrow_mut().insert_table(
        org,
        db,
        child.meta.name.to_string(),
        *child,
      );
    }
    let meta = root.meta;
    // Refresh both schema_epoch and child states in tier2 after storage accepts
    // the CAS commit so subsequent multi-step transitions observe them.
    if let Err(err) = self
      .engine
      .tier2
      .restore_partition_snapshot(org, db, &snapshot)
    {
      log::warn!(
        "failed to refresh partition snapshot {}: {err}",
        snapshot.parent
      );
    }
    if let Some(embed) =
      self
        .engine
        .catalog
        .dir
        .borrow_mut()
        .table_mut_in(org, db, meta.schema_id, meta.name.as_str())
    {
      embed.meta = meta;
    }
    Ok(commit_ts)
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> PartitionHost
  for EmbedPartitionHost<'_, B, P>
{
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
    self.commit_catalog_inner(req, budget).await
  }
}

/// Converts one partition scan budget failure into a structured engine error.
///
/// The budget check normally yields only a timeout; any other base failure is
/// preserved as the same base error instead of being rewritten as unavailable.
pub fn scan_budget_err(err: BaseError) -> Error {
  match err {
    BaseError::Timeout(kind) => Error::Timeout(kind),
    other => Error::Store(Box::new(StoreError::Base(other))),
  }
}

/// Maps an embedded engine failure into the partition error space.
pub fn part_err(err: Error) -> anydb_partition::Error {
  match err {
    Error::Catalog(cause) => AnydbPartitionError::Catalog(*cause),
    Error::Kv(cause) => AnydbPartitionError::Kv(*cause),
    Error::Store(cause) => match *cause {
      StoreError::Kv(kv) => AnydbPartitionError::Kv(kv),
      StoreError::Catalog(cat) => AnydbPartitionError::Catalog(cat),
      StoreError::Tuple(tup) => AnydbPartitionError::Tuple(tup),
      StoreError::Base(base) => AnydbPartitionError::Base(base),
      StoreError::Serialization(_) => AnydbPartitionError::Host("store serialization conflict"),
      StoreError::LockUnavailable(_) => AnydbPartitionError::Host("row lock is unavailable"),
      StoreError::Timeout(kind) => AnydbPartitionError::Timeout(kind),
      _ => AnydbPartitionError::Host("embedded table store operation failed"),
    },
    Error::Ddl(cause) => match *cause {
      DdlError::Kv(kv) => AnydbPartitionError::Kv(kv),
      DdlError::Catalog(cat) => AnydbPartitionError::Catalog(*cat),
      DdlError::Timeout(kind) => AnydbPartitionError::Timeout(kind),
      DdlError::UniqueViolation(idx) => {
        AnydbPartitionError::UniqueViolation(i64::try_from(idx).unwrap_or(i64::MAX))
      }
      _ => AnydbPartitionError::Host("embedded ddl operation failed"),
    },
    Error::Timeout(kind) => AnydbPartitionError::Timeout(kind),
    Error::Session(_) => AnydbPartitionError::Host("embedded session state mismatch"),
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
