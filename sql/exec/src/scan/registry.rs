// Shared cursor registry of virtual system-view scans.

/// Cursor state shared by every clone of one registry handle.
#[derive(Default)]
struct SysScanRegistryCore {
  next_id: u32,
  cursor_map: HashMap<u32, VecDeque<DataRow>>,
  open_cnt: usize,
}

/// Session-local registry of open virtual scan cursors.
///
/// One registry belongs to a [`crate::eval::SysEvalHost`], so every operator
/// sharing that host observes the same live-handle count.
#[derive(Clone, Default)]
pub struct SysScanRegistry {
  core: Rc<RefCell<SysScanRegistryCore>>,
}

impl SysScanRegistry {
  /// Registers one materialized cursor and returns its RAII handle.
  pub fn open(&self, row_li: Vec<DataRow>) -> SysScanHandle {
    let mut core = self.core.borrow_mut();
    let id = core.next_id;
    core.next_id = core.next_id.wrapping_add(1);
    core.cursor_map.insert(id, row_li.into());
    core.open_cnt = core.open_cnt.saturating_add(1);
    SysScanHandle {
      id,
      reg: self.clone(),
    }
  }

  /// Number of cursors that have not been closed yet.
  pub fn open_scan_cnt(&self) -> usize {
    self.core.borrow().open_cnt
  }

  /// Drains up to `limit` rows from one cursor.
  fn next_batch(&self, id: u32, limit: usize) -> Vec<DataRow> {
    let mut core = self.core.borrow_mut();
    let Some(cursor) = core.cursor_map.get_mut(&id) else {
      return Vec::new();
    };
    let take = limit.min(cursor.len());
    cursor.drain(..take).collect()
  }

  /// Removes one cursor and decrements the live-handle count.
  fn close(&self, id: u32) {
    let mut core = self.core.borrow_mut();
    if core.cursor_map.remove(&id).is_some() {
      core.open_cnt = core.open_cnt.saturating_sub(1);
    }
  }
}

/// RAII handle of one open virtual scan cursor.
///
/// Dropping the handle closes the cursor even when a parent operator stops
/// pulling early, so a `LIMIT` never leaks an unfinished scan.
pub struct SysScanHandle {
  id: u32,
  reg: SysScanRegistry,
}

impl SysScanHandle {
  /// Drains up to `limit` rows of this cursor.
  pub fn next_batch(&self, limit: usize) -> Vec<DataRow> {
    self.reg.next_batch(self.id, limit)
  }
}

impl Drop for SysScanHandle {
  fn drop(&mut self) {
    self.reg.close(self.id);
  }
}
