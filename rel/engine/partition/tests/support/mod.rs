//! Deterministic in-memory host for the partition integration tests.

use core::{cell::Cell, future::Future};
use std::cell::RefCell;

use anydb_base::TimeoutBudget;
use anydb_partition::{
  Error, HASH_ALGO_PG_V1, HASH_LAYOUT_PG_V1, PartBound, PartValue, PartitionCatalogReq,
  PartitionHost, PartitionState, Result, ScanOrder, ScanPartOutcome, ScanReq, ScanRow,
};
use ihash::{HashMap, HashMapExt};

/// Rows and keys the host returns for one physical table.
#[derive(Debug, Default)]
pub struct ScanData {
  /// Rows returned by a physical scan.
  pub row_li: Vec<ScanRow>,
  /// Keys a default-partition overlap probe examines.
  pub matching_li: Vec<Vec<PartValue>>,
}

/// One committed catalog transition: epoch, expected epoch and published bound.
pub type CatalogTransition = (u64, u64, Option<PartBound>);

/// In-memory host shared by the partition and move tests.
pub struct MemHost {
  /// Per-physical-table scan data.
  pub table_li: HashMap<i64, ScanData>,
  /// Physical table scanned by every window, in call order.
  pub scan_log: RefCell<Vec<Vec<i64>>>,
  /// Live nodes that have not converged on the schema epoch.
  pub drain_cnt: Cell<u64>,
  /// Physical tables enqueued for GC.
  pub destroyed_li: RefCell<Vec<i64>>,
  /// Forces the next range enqueue to fail.
  pub fail_next_destroy: Cell<bool>,
  /// Makes every short scan report a non-exhausted page.
  pub short_page: Cell<bool>,
  /// Caps every page below the requested limit; zero means no extra cap.
  pub page_cap: Cell<u32>,
  /// Reverses every page to simulate a host that ignores scan ordering.
  pub reverse_page: Cell<bool>,
  /// Committed catalog transitions as `(schema_epoch, expected_epoch, bound)`.
  pub catalog_log: RefCell<Vec<CatalogTransition>>,
  /// Authoritative commit TSO returned by `commit_catalog`.
  pub commit_ts: Cell<u64>,
  /// Durable partition states recorded by `commit_catalog`.
  pub state_log: RefCell<Vec<PartitionState>>,
  /// Fence timestamps passed to `schema_barrier`.
  pub barrier_log: RefCell<Vec<u64>>,
}

impl MemHost {
  /// Builds an empty host.
  pub fn new() -> Self {
    Self {
      table_li: HashMap::new(),
      scan_log: RefCell::new(Vec::new()),
      drain_cnt: Cell::new(0),
      destroyed_li: RefCell::new(Vec::new()),
      fail_next_destroy: Cell::new(false),
      short_page: Cell::new(false),
      page_cap: Cell::new(0),
      reverse_page: Cell::new(false),
      catalog_log: RefCell::new(Vec::new()),
      commit_ts: Cell::new(1),
      state_log: RefCell::new(Vec::new()),
      barrier_log: RefCell::new(Vec::new()),
    }
  }
}

impl Default for MemHost {
  fn default() -> Self {
    Self::new()
  }
}

impl PartitionHost for MemHost {
  fn scan_window(
    &self,
    req_li: Vec<ScanReq>,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<ScanPartOutcome>>> {
    self
      .scan_log
      .borrow_mut()
      .push(req_li.iter().map(|req| req.phys_table_id).collect());
    let short = self.short_page.get();
    let out_li = req_li
      .into_iter()
      .map(|req| {
        let begin = req.range.begin.as_key().unwrap_or_default();
        let end = req.range.end.as_key().unwrap_or_default();
        let desc = req
          .order_col_li
          .first()
          .is_some_and(|col| col.order == ScanOrder::Desc);
        let mut row_li = self
          .table_li
          .get(&req.phys_table_id)
          .map_or_else(Vec::new, |data| {
            data
              .row_li
              .iter()
              .filter(|row| {
                (begin.is_empty() || row.key.as_slice() >= begin)
                  && (end.is_empty() || row.key.as_slice() < end)
              })
              .cloned()
              .collect()
          });
        if desc {
          row_li.reverse();
        }
        if self.reverse_page.get() {
          row_li.reverse();
        }
        let total = row_li.len();
        let mut limit = req.limit.map_or(usize::MAX, |limit| limit as usize);
        let cap = self.page_cap.get() as usize;
        if cap > 0 {
          limit = limit.min(cap);
        }
        row_li.truncate(limit);
        let has_more = row_li.len() < total;
        ScanPartOutcome {
          phys_table_id: req.phys_table_id,
          row_li,
          exhausted: !short && !has_more,
        }
      })
      .collect();
    async move { Ok(out_li) }
  }

  fn scan_matching_any(
    &self,
    phys_table_id: i64,
    bound_li: &[PartBound],
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>> {
    let res: Result<u64> = (|| {
      let Some(data) = self.table_li.get(&phys_table_id) else {
        return Ok(0);
      };
      let mut cnt = 0_u64;
      for key in &data.matching_li {
        let mut matched = false;
        for bound in bound_li {
          if bound.matches_versioned(key, HASH_ALGO_PG_V1, HASH_LAYOUT_PG_V1)? {
            matched = true;
            break;
          }
        }
        if matched {
          cnt = cnt.saturating_add(1);
        }
      }
      Ok(cnt)
    })();
    async move { res }
  }

  fn schema_barrier(
    &self,
    schema_ver: u64,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>> {
    self.barrier_log.borrow_mut().push(schema_ver);
    let cnt = self.drain_cnt.get();
    async move { Ok(cnt) }
  }

  async fn commit_catalog(
    &mut self,
    req: PartitionCatalogReq<'_>,
    _budget: TimeoutBudget,
  ) -> Result<u64> {
    let failed = self.fail_next_destroy.replace(false);
    if failed {
      return Err(Error::Host("destroy failed"));
    }
    let commit_ts = self.commit_ts.get();
    let recorded_state = match req.state {
      PartitionState::PendingDetach { .. } => PartitionState::PendingDetach {
        fence_ts: commit_ts,
      },
      other => other,
    };
    self.state_log.borrow_mut().push(recorded_state);
    self
      .destroyed_li
      .borrow_mut()
      .extend(req.destroy_phys_li.iter().copied());
    self.catalog_log.borrow_mut().push((
      req.schema_epoch,
      req.expected_schema_epoch,
      req.bound.clone(),
    ));
    Ok(commit_ts)
  }
}
