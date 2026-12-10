//! Deterministic in-memory host for materialized-view and IVM tests.

use core::{cell::Cell, future::Future};
use std::{cell::RefCell, collections::hash_map::Entry};

use anydb_base::TimeoutBudget;
use anydb_ddl::{
  DiffOutcome, DiffReq, Error, IvmApplyReq, IvmHost, IvmLease, MatViewHost, Result, SnapshotPage,
  SnapshotPageReq, SnapshotRow, SwapPhysReq,
};
use anydb_engine_spi::DestroyHost;
use ihash::{HashMap, HashMapExt};

/// In-memory host shared by the materialized-view and IVM tests.
pub struct MemHost {
  /// Snapshot rows keyed by physical table, in unique-key order.
  pub snapshot_li: HashMap<i64, Vec<SnapshotRow>>,
  /// Swap requests.
  pub swap_log: Vec<SwapPhysReq>,
  /// Applied diff chunks.
  pub diff_log: Vec<DiffReq>,
  /// Held refresh fences, keyed by view.
  pub claim_li: HashMap<u64, u64>,
  /// Views whose partially applied refresh requires a full reload.
  pub needs_reload: RefCell<Vec<u64>>,
  /// Fails a diff after this many successful chunks.
  pub fail_apply_after: Cell<Option<usize>>,
  /// Stored lease rows.
  pub lease_li: HashMap<Vec<u8>, Vec<u8>>,
  /// Forces the next compare-and-put to lose a race.
  pub fail_next_put: Cell<bool>,
  /// Forces the next range enqueue to fail.
  pub fail_next_destroy: Cell<bool>,
  /// Forces the next refresh fence claim to fail.
  pub fail_begin_refresh: Cell<bool>,
  /// Forces the next read timestamp allocation to fail.
  pub fail_read_ts: Cell<bool>,
  /// PD TSO physical millisecond reported by [`IvmHost::tso_ms`].
  pub now_ms: Cell<u64>,
  /// Physical tables enqueued for GC.
  pub destroyed_li: RefCell<Vec<i64>>,
}

impl MemHost {
  /// Builds an empty host.
  pub fn new() -> Self {
    Self {
      snapshot_li: HashMap::new(),
      swap_log: Vec::new(),
      diff_log: Vec::new(),
      claim_li: HashMap::new(),
      needs_reload: RefCell::new(Vec::new()),
      fail_apply_after: Cell::new(None),
      lease_li: HashMap::new(),
      fail_next_put: Cell::new(false),
      fail_next_destroy: Cell::new(false),
      fail_begin_refresh: Cell::new(false),
      fail_read_ts: Cell::new(false),
      now_ms: Cell::new(1_000),
      destroyed_li: RefCell::new(Vec::new()),
    }
  }
}

impl Default for MemHost {
  fn default() -> Self {
    Self::new()
  }
}

impl DestroyHost for MemHost {
  type Error = Error;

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

impl MatViewHost for MemHost {
  fn swap_phys_table(
    &mut self,
    req: SwapPhysReq,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    self
      .destroyed_li
      .borrow_mut()
      .extend(req.destroy_phys_li.iter().copied());
    self.swap_log.push(req);
    async { Ok(()) }
  }

  fn read_ts(&self, _budget: TimeoutBudget) -> impl Future<Output = Result<u64>> {
    let failed = self.fail_read_ts.replace(false);
    async move {
      if failed {
        Err(Error::Host("injected read_ts failure"))
      } else {
        Ok(1)
      }
    }
  }

  fn scan_page(
    &self,
    req: SnapshotPageReq,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<SnapshotPage>> {
    let mut row_li: Vec<SnapshotRow> = self
      .snapshot_li
      .get(&req.phys_table_id)
      .map(|rows| {
        rows
          .iter()
          .filter(|row| row.key.as_slice() >= req.cursor.as_slice())
          .cloned()
          .collect()
      })
      .unwrap_or_default();
    row_li.sort_by(|left, right| left.key.cmp(&right.key));
    let limit = req.limit as usize;
    let exhausted = row_li.len() <= limit;
    row_li.truncate(limit);
    async move { Ok(SnapshotPage { row_li, exhausted }) }
  }

  fn apply_diff(
    &mut self,
    req: DiffReq,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<DiffOutcome>> {
    let result = if self.claim_li.get(&req.view_id).copied() != Some(req.expected_refresh_epoch) {
      Err(Error::RefreshEpochChanged {
        view_id: req.view_id,
        expected: req.expected_refresh_epoch,
      })
    } else if self.fail_apply_after.get().is_some_and(|left| left == 0) {
      self.fail_apply_after.set(None);
      Err(Error::Host("injected diff failure"))
    } else {
      if let Some(left) = self.fail_apply_after.get() {
        self.fail_apply_after.set(Some(left.saturating_sub(1)));
      }
      let out = DiffOutcome {
        deleted: req.delete_key_li.len() as u64,
        updated: req.update_li.len() as u64,
        inserted: req.insert_li.len() as u64,
        refresh_epoch: if req.final_chunk {
          req.expected_refresh_epoch.saturating_add(1)
        } else {
          req.expected_refresh_epoch
        },
      };
      self
        .destroyed_li
        .borrow_mut()
        .extend(req.destroy_phys_li.iter().copied());
      if req.final_chunk {
        self.claim_li.remove(&req.view_id);
      }
      self.diff_log.push(req);
      Ok(out)
    };
    async move { result }
  }

  fn begin_refresh(
    &mut self,
    view_id: u64,
    expected_refresh_epoch: u64,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    let result = if self.fail_begin_refresh.replace(false) {
      Err(Error::Host("injected begin_refresh failure"))
    } else {
      match self.claim_li.entry(view_id) {
        Entry::Vacant(slot) => {
          slot.insert(expected_refresh_epoch);
          Ok(())
        }
        Entry::Occupied(_) => Err(Error::RefreshEpochChanged {
          view_id,
          expected: expected_refresh_epoch,
        }),
      }
    };
    async move { result }
  }

  fn abort_refresh(
    &mut self,
    view_id: u64,
    expected_refresh_epoch: u64,
    published_chunk: bool,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    if self.claim_li.get(&view_id).copied() == Some(expected_refresh_epoch) {
      self.claim_li.remove(&view_id);
    }
    if published_chunk {
      self.needs_reload.borrow_mut().push(view_id);
    }
    async { Ok(()) }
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
          true
        }
        _ => false,
      },
      None => false,
    };
    async move { Ok(ok) }
  }
}
