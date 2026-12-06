//! Deterministic in-memory host for the partition integration tests.

use core::{cell::Cell, future::Future};
use std::cell::RefCell;

use anydb_base::TimeoutBudget;
use anydb_partition::{
  DestroyHost, DiffOutcome, DiffReq, Error, IndexKey, IvmApplyReq, IvmHost, IvmLease, MatViewHost,
  MoveHost, PartBound, PartValue, PartitionCatalogReq, PartitionHost, Result, ScanOrder,
  ScanPartOutcome, ScanReq, ScanRow, SnapshotReq, SnapshotRow, SwapPhysReq, TriggerEvent,
  TriggerKind, UniqueProbe,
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

/// Configuration of the mock row-move transaction.
#[derive(Debug, Clone)]
pub struct MoveCfg {
  /// Whether the pessimistic lock finds the old row.
  pub lock_present: bool,
  /// Value the pessimistic lock returns.
  pub lock_value: Option<Vec<u8>>,
  /// Whether a destination uniqueness probe reports a conflict.
  pub unique_conflict: bool,
}

impl Default for MoveCfg {
  fn default() -> Self {
    Self {
      lock_present: true,
      lock_value: Some(b"old".to_vec()),
      unique_conflict: false,
    }
  }
}

/// Physical row key logged by the move host.
pub type LoggedRow = (i64, Vec<u8>);
/// Physical row insertion logged by the move host.
pub type LoggedRowPut = (i64, Vec<u8>, Vec<u8>);
/// Physical index operation logged by the move host.
pub type LoggedIndex = (i64, i64, Vec<u8>, Vec<u8>, bool);

/// One owned trigger event copied out of the borrowed coordinator payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoggedEvent {
  /// Event kind.
  pub kind: TriggerKind,
  /// Physical row key.
  pub key: Vec<u8>,
  /// Encoded Row v2 payload.
  pub value: Vec<u8>,
  /// Proposed new value.
  pub new_value: Option<Vec<u8>>,
}

/// Every mutation the move coordinator performed.
#[derive(Debug, Default)]
pub struct MoveLog {
  /// Number of savepoints created.
  pub savepoint_cnt: u32,
  /// Whether a successful move released its savepoint.
  pub released: bool,
  /// Whether a savepoint rollback ran.
  pub rolled_back: bool,
  /// Trigger events in firing order.
  pub trigger_li: Vec<TriggerKind>,
  /// Full trigger events, including OLD and NEW payloads.
  pub event_li: Vec<LoggedEvent>,
  /// Locked rows.
  pub locked_li: Vec<LoggedRow>,
  /// Deleted row keys.
  pub deleted_row_li: Vec<LoggedRow>,
  /// Inserted row keys and values.
  pub inserted_row_li: Vec<LoggedRowPut>,
  /// Deleted index entries.
  pub deleted_index_li: Vec<LoggedIndex>,
  /// Inserted index entries.
  pub inserted_index_li: Vec<LoggedIndex>,
  /// Uniqueness probes.
  pub probed_li: Vec<UniqueProbe>,
}

/// In-memory host shared by the partition, move, matview and IVM tests.
pub struct MemHost {
  /// Per-physical-table scan data.
  pub table_li: HashMap<i64, ScanData>,
  /// Physical table scanned by every window, in call order.
  pub scan_log: RefCell<Vec<Vec<i64>>>,
  /// Live nodes that have not converged on the schema epoch.
  pub drain_cnt: Cell<u64>,
  /// Physical tables enqueued for GC.
  pub destroyed_li: RefCell<Vec<i64>>,
  /// Row-move configuration.
  pub move_cfg: MoveCfg,
  /// Row-move log.
  pub move_log: MoveLog,
  /// Visible physical table of every materialized view.
  pub view_phys: HashMap<u64, i64>,
  /// Snapshot rows keyed by physical table.
  pub snapshot_li: HashMap<i64, Vec<SnapshotRow>>,
  /// Swap requests.
  pub swap_log: Vec<SwapPhysReq>,
  /// Symmetric-difference requests.
  pub diff_log: Vec<DiffReq>,
  /// Stored lease rows.
  pub lease_li: HashMap<Vec<u8>, Vec<u8>>,
  /// Forces the next compare-and-put to lose a race.
  pub fail_next_put: Cell<bool>,
  /// Forces the next range enqueue to fail.
  pub fail_next_destroy: Cell<bool>,
  /// Makes every short scan report a non-exhausted page.
  pub short_page: Cell<bool>,
  /// Caps every page below the requested limit; zero means no extra cap.
  pub page_cap: Cell<u32>,
  /// PD TSO physical millisecond reported by [`IvmHost::tso_ms`].
  pub now_ms: Cell<u64>,
}

impl MemHost {
  /// Builds an empty host.
  pub fn new() -> Self {
    Self {
      table_li: HashMap::new(),
      scan_log: RefCell::new(Vec::new()),
      drain_cnt: Cell::new(0),
      destroyed_li: RefCell::new(Vec::new()),
      move_cfg: MoveCfg::default(),
      move_log: MoveLog::default(),
      view_phys: HashMap::new(),
      snapshot_li: HashMap::new(),
      swap_log: Vec::new(),
      diff_log: Vec::new(),
      lease_li: HashMap::new(),
      fail_next_put: Cell::new(false),
      fail_next_destroy: Cell::new(false),
      short_page: Cell::new(false),
      page_cap: Cell::new(0),
      now_ms: Cell::new(1_000),
    }
  }
}

impl Default for MemHost {
  fn default() -> Self {
    Self::new()
  }
}

impl DestroyHost for MemHost {
  fn enqueue_destroy(
    &mut self,
    phys_table_id: i64,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    let failed = self.fail_next_destroy.replace(false);
    if !failed {
      self.destroyed_li.borrow_mut().push(phys_table_id);
    }
    async move {
      if failed {
        Err(Error::Host("destroy failed"))
      } else {
        Ok(())
      }
    }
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
    let cnt = self.table_li.get(&phys_table_id).map_or(0, |data| {
      data
        .matching_li
        .iter()
        .filter(|key| bound_li.iter().any(|bound| bound.matches(key)))
        .count() as u64
    });
    async move { Ok(cnt) }
  }

  fn schema_barrier(
    &self,
    _schema_ver: u64,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>> {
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
    self
      .destroyed_li
      .borrow_mut()
      .extend(req.destroy_phys_li.iter().copied());
    Ok(1)
  }
}

impl MoveHost for MemHost {
  fn savepoint(&mut self, _budget: TimeoutBudget) -> impl Future<Output = Result<()>> {
    self.move_log.savepoint_cnt += 1;
    async { Ok(()) }
  }

  fn rollback_to_savepoint(&mut self, _budget: TimeoutBudget) -> impl Future<Output = Result<()>> {
    self.move_log.rolled_back = true;
    async { Ok(()) }
  }

  async fn release_savepoint(&mut self, _budget: TimeoutBudget) -> Result<()> {
    self.move_log.released = true;
    Ok(())
  }

  async fn verify_catalog_epoch(&mut self, _epoch: u64, _budget: TimeoutBudget) -> Result<()> {
    Ok(())
  }

  fn lock_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<Vec<u8>>>> {
    self.move_log.locked_li.push((phys_table_id, key.to_vec()));
    let out = if self.move_cfg.lock_present {
      self.move_cfg.lock_value.clone()
    } else {
      None
    };
    async move { Ok(out) }
  }

  fn delete_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    self
      .move_log
      .deleted_row_li
      .push((phys_table_id, key.to_vec()));
    async { Ok(()) }
  }

  fn insert_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    value: &[u8],
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    self
      .move_log
      .inserted_row_li
      .push((phys_table_id, key.to_vec(), value.to_vec()));
    async { Ok(()) }
  }

  fn delete_index(
    &mut self,
    phys_table_id: i64,
    index_id: i64,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    self
      .move_log
      .deleted_index_li
      .push((phys_table_id, index_id, key.to_vec(), Vec::new(), false));
    async { Ok(()) }
  }

  fn insert_index(
    &mut self,
    phys_table_id: i64,
    index: &IndexKey,
    assert_not_exist: bool,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    self.move_log.inserted_index_li.push((
      phys_table_id,
      index.index_id,
      index.key.clone(),
      index.value.clone(),
      assert_not_exist,
    ));
    async { Ok(()) }
  }

  fn unique_probe(
    &mut self,
    req: UniqueProbe,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>> {
    self.move_log.probed_li.push(req);
    let out = self.move_cfg.unique_conflict;
    async move { Ok(out) }
  }

  fn fire_trigger(
    &mut self,
    event: TriggerEvent<'_>,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    self.move_log.trigger_li.push(event.kind);
    self.move_log.event_li.push(LoggedEvent {
      kind: event.kind,
      key: event.key.to_vec(),
      value: event.value.to_vec(),
      new_value: event.new_value.map(<[u8]>::to_vec),
    });
    async { Ok(()) }
  }
}

impl MatViewHost for MemHost {
  fn swap_phys_table(
    &mut self,
    req: SwapPhysReq,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    self.view_phys.insert(req.view_id, req.new_phys_table_id);
    self
      .destroyed_li
      .borrow_mut()
      .extend(req.destroy_phys_li.iter().copied());
    self.swap_log.push(req);
    async { Ok(()) }
  }

  async fn read_ts(&self, _budget: TimeoutBudget) -> Result<u64> {
    Ok(1)
  }

  fn scan_row_li(
    &self,
    req: SnapshotReq,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<SnapshotRow>>> {
    let out = self
      .snapshot_li
      .get(&req.phys_table_id)
      .cloned()
      .unwrap_or_default();
    async move { Ok(out) }
  }

  fn apply_diff(
    &mut self,
    req: DiffReq,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<DiffOutcome>> {
    let out = DiffOutcome {
      deleted: req.delete_key_li.len() as u64,
      updated: req.update_li.len() as u64,
      inserted: req.insert_li.len() as u64,
      refresh_epoch: req.expected_refresh_epoch.saturating_add(1),
    };
    self
      .destroyed_li
      .borrow_mut()
      .extend(req.destroy_phys_li.iter().copied());
    self.diff_log.push(req);
    async move { Ok(out) }
  }
}

impl IvmHost for MemHost {
  fn read_lease(
    &self,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<Vec<u8>>>> {
    let out = self.lease_li.get(key).cloned();
    async move { Ok(out) }
  }

  fn put_lease(
    &mut self,
    key: &[u8],
    value: &[u8],
    expect: Option<&[u8]>,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>> {
    let lost_race = self.fail_next_put.replace(false);
    let current = self.lease_li.get(key).map(|value| value.as_slice());
    let ok = !lost_race && current == expect;
    if ok {
      self.lease_li.insert(key.to_vec(), value.to_vec());
    }
    async move { Ok(ok) }
  }

  fn tso_ms(&self, _budget: TimeoutBudget) -> impl Future<Output = Result<u64>> {
    let now = self.now_ms.get();
    async move { Ok(now) }
  }

  fn apply_delta(
    &mut self,
    req: IvmApplyReq,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<bool>> {
    let ok = match self.lease_li.get(&req.lease_key) {
      Some(raw) => match IvmLease::decode(raw) {
        Ok(mut lease)
          if lease.owner == req.owner && lease.epoch == req.epoch && lease.is_live(req.now_ms) =>
        {
          lease.applied_ts = lease.applied_ts.max(req.applied_ts);
          let raw = lease.encode();
          self.lease_li.insert(req.lease_key, raw.to_vec());
          let _ = req.mutation_li;
          true
        }
        _ => false,
      },
      None => false,
    };
    async move { Ok(ok) }
  }
}
