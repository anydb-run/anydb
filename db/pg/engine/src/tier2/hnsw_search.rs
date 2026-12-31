//! Top-K HNSW ANN execution over the Tier-2 registry and base-table rows.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, OwnedDatum, TimeoutBudget, tso_to_hlc_u64};
use anydb_exec::{DataRow, Error as ExecError, Predicate, Result as ExecResult};
use anydb_index::{Handle, KvHnswQuery, VectorMetric};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::{ReadShape, SqlTxnHandle, TableStore};
use anydb_tuple::VectorFloat32Ref;
use ihash::HashSet;

use super::{HnswGraphConn, record_hnsw_index_usage};
use crate::engine::EngineCtx;

/// HNSW iterative-scan GUC mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HnswIterativeMode {
  /// Stop after the first candidate batch.
  Off,
  /// Expand batches without requiring a globally sorted frontier.
  RelaxedOrder,
  /// Expand batches while preserving nearest-first emission.
  StrictOrder,
}

/// Inputs for one HNSW ANN scan state.
pub(crate) struct HnswSearchReq<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(crate) engine: Rc<EngineCtx<B, P>>,
  pub(crate) index: Rc<KvHnswQuery<HnswGraphConn<B>>>,
  pub(crate) store: TableStore,
  pub(crate) txn: SqlTxnHandle<B>,
  pub(crate) projection: Vec<anydb_base::ColId>,
  pub(crate) residual: Option<Predicate>,
  pub(crate) metric: VectorMetric,
  pub(crate) query: Vec<f32>,
  pub(crate) vector_slot: usize,
  pub(crate) limit: usize,
  pub(crate) offset: usize,
  pub(crate) ef_search: usize,
  pub(crate) iterative: HnswIterativeMode,
  pub(crate) max_scan_tuples: usize,
  pub(crate) mem_limit: usize,
  pub(crate) budget: TimeoutBudget,
  pub(crate) org_id: OrgId,
  pub(crate) db_id: DatabaseId,
  pub(crate) phys_table_id: i64,
}

/// Async pull state of one HNSW ANN scan.
pub(crate) struct HnswSearchState<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  engine: Rc<EngineCtx<B, P>>,
  index: Rc<KvHnswQuery<HnswGraphConn<B>>>,
  store: TableStore,
  txn: SqlTxnHandle<B>,
  projection: Vec<anydb_base::ColId>,
  residual: Option<Predicate>,
  metric: VectorMetric,
  query: Vec<f32>,
  vector_slot: usize,
  limit: usize,
  offset: usize,
  ef_search: usize,
  iterative: HnswIterativeMode,
  max_scan_tuples: usize,
  mem_limit: usize,
  budget: TimeoutBudget,
  org_id: OrgId,
  db_id: DatabaseId,
  phys_table_id: i64,
  done: bool,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> HnswSearchState<B, P> {
  /// Creates a pull state for one HNSW ANN scan.
  pub(crate) fn new(req: HnswSearchReq<B, P>) -> Self {
    let HnswSearchReq {
      engine,
      index,
      store,
      txn,
      projection,
      residual,
      metric,
      query,
      vector_slot,
      limit,
      offset,
      ef_search,
      iterative,
      max_scan_tuples,
      mem_limit,
      budget,
      org_id,
      db_id,
      phys_table_id,
    } = req;
    Self {
      engine,
      index,
      store,
      txn,
      projection,
      residual,
      metric,
      query,
      vector_slot,
      limit,
      offset,
      ef_search: ef_search.max(1),
      iterative,
      max_scan_tuples: max_scan_tuples.max(1),
      mem_limit: mem_limit.max(1),
      budget,
      org_id,
      db_id,
      phys_table_id,
      done: false,
    }
  }

  /// Pulls the complete HNSW result set once; later pulls return `None`.
  pub(crate) async fn next_rows(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    let rows = self.run().await?;
    if rows.is_empty() {
      Ok(None)
    } else {
      Ok(Some(rows))
    }
  }

  /// Re-arms the state for a fresh pull after reset.
  pub(crate) fn reset(&mut self) {
    self.done = false;
  }

  fn scan_target(&self, need: usize) -> usize {
    let max_scan = self.max_scan_tuples.min(self.mem_limit).max(need).max(1);
    need.max(self.ef_search).max(1).min(max_scan)
  }

  fn max_target(&self, need: usize) -> usize {
    self.max_scan_tuples.min(self.mem_limit).max(need).max(1)
  }

  async fn run(&mut self) -> ExecResult<Vec<DataRow>> {
    let need = self.limit.saturating_add(self.offset);
    if need == 0 {
      return Ok(Vec::new());
    }
    let query_ref = VectorFloat32Ref::from_f32(&self.query)
      .map_err(|_| ExecError::Invalid("invalid HNSW query vector"))?;
    let snapshot_ts = {
      let lease = self.txn.lease()?;
      tso_to_hlc_u64(lease.stmt_read_ts())
    };
    let max_target = self.max_target(need);
    let mut target = self.scan_target(need);
    let mut seen = HashSet::default();
    let mut scored: Vec<(f64, DataRow)> = Vec::new();
    loop {
      let hits = self.search_batch(&self.query, target, snapshot_ts).await?;
      let reached_end = hits.len() < target;
      let mut new_node_li = Vec::new();
      for (node, _distance) in hits {
        if seen.insert(node) {
          new_node_li.push(node);
        }
      }
      if new_node_li.is_empty() {
        break;
      }
      let handle_li = self.handles_of_nodes(&new_node_li, snapshot_ts).await?;
      if !handle_li.is_empty() {
        let row_li = self.fetch_rows(&handle_li).await?;
        self.collect_scored(&query_ref, row_li, &mut scored)?;
      }
      if self.iterative == HnswIterativeMode::Off
        || reached_end
        || scored.len() >= need
        || target >= max_target
      {
        break;
      }
      let next = target.saturating_mul(2).min(max_target);
      if next <= target {
        break;
      }
      target = next;
    }
    scored.sort_by(|left, right| left.0.total_cmp(&right.0));
    scored.truncate(need);
    Ok(scored.into_iter().map(|(_, row)| row).collect())
  }

  async fn search_batch(
    &self,
    query: &[f32],
    target: usize,
    snapshot_ts: hlc_clock::HlcTs,
  ) -> ExecResult<Vec<(u64, f64)>> {
    let result = self
      .index
      .search_at(query, target, self.ef_search, snapshot_ts, self.budget)
      .await;
    record_hnsw_index_usage(&self.engine, self.org_id, self.db_id, &*self.index);
    Ok(result?)
  }

  async fn handles_of_nodes(
    &self,
    node_li: &[u64],
    snapshot_ts: hlc_clock::HlcTs,
  ) -> ExecResult<Vec<Handle>> {
    Ok(
      self
        .index
        .handles_of_nodes_at(node_li, snapshot_ts, self.budget)
        .await?,
    )
  }

  async fn fetch_rows(&self, handle_li: &[Handle]) -> ExecResult<Vec<DataRow>> {
    let mut lease = self.txn.lease()?;
    lease
      .track_read(ReadShape::Predicate, self.phys_table_id)
      .await?;
    let row_li = self
      .store
      .batch_get_projected_row_li(&mut lease, handle_li, &self.projection)
      .await?;
    Ok(row_li.into_iter().flatten().collect())
  }

  fn collect_scored(
    &self,
    query_ref: &VectorFloat32Ref<'_>,
    row_li: Vec<DataRow>,
    scored: &mut Vec<(f64, DataRow)>,
  ) -> ExecResult<()> {
    for row in row_li {
      if let Some(residual) = &self.residual
        && residual.test(&row)? != Some(true)
      {
        continue;
      }
      let Some(OwnedDatum::Vector(vector)) = row.get(self.vector_slot) else {
        continue;
      };
      let row_ref = VectorFloat32Ref::from_f32(vector.as_slice())
        .map_err(|_| ExecError::Invalid("invalid vector payload in HNSW scan"))?;
      let distance = match self.metric {
        VectorMetric::L2 => query_ref.l2_distance(row_ref),
        VectorMetric::Cosine => query_ref.cosine_distance(row_ref),
        VectorMetric::InnerProduct => query_ref.negative_inner_product(row_ref),
      }
      .map_err(|_| ExecError::Invalid("vector dimension mismatch in HNSW scan"))?;
      scored.push((distance, row));
    }
    Ok(())
  }
}
