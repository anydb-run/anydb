//! Deterministic `KvStore` hook for `r16p03_backfill_sort_cleanup` tests.

use core::cell::RefCell;
use std::{collections::BTreeSet, env, fs, io, path::PathBuf, process, rc::Rc};

use anydb_mock_kv::spi::{ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::yield_now;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

#[derive(Clone)]
pub(super) enum HookMode {
  None,
  YieldOnRun,
  CancelOnFinalMerge { abort_src: Rc<AbortSource> },
}

struct HookState {
  before: BTreeSet<PathBuf>,
  mode: HookMode,
  saw_peak: bool,
  cancelled: bool,
}

#[derive(Clone)]
pub(super) struct SpillHookStore {
  inner: ScopedMemKvStore,
  state: Rc<RefCell<HookState>>,
}

pub(super) struct SpillHookTxn {
  inner: ScopedMemKvTxn,
  state: Rc<RefCell<HookState>>,
}

fn pid_spill_prefix() -> String {
  format!("anydb-backfill-{}-", process::id())
}

pub(super) fn list_pid_spill_dirs() -> Result<BTreeSet<PathBuf>, io::Error> {
  let prefix = pid_spill_prefix();
  let mut out = BTreeSet::new();
  for entry in fs::read_dir(env::temp_dir())? {
    let entry = entry?;
    let name = entry.file_name();
    if name.to_string_lossy().starts_with(&prefix) {
      out.insert(entry.path());
    }
  }
  Ok(out)
}

pub(super) fn find_finished_spill_run(before: &BTreeSet<PathBuf>) -> Option<PathBuf> {
  let current = list_pid_spill_dirs().ok()?;
  for dir in current.difference(before) {
    let mut bins: Vec<PathBuf> = fs::read_dir(dir)
      .ok()?
      .filter_map(|e| e.ok().map(|item| item.path()))
      .filter(|p| p.extension().is_some_and(|ext| ext == "bin"))
      .collect();
    bins.sort();
    // Wait until at least two runs exist so the first run is completely written and closed.
    if bins.len() >= 2 {
      return bins.into_iter().next();
    }
  }
  None
}

pub(super) fn saw_final_merge_spill_write(before: &BTreeSet<PathBuf>, saw_peak: &mut bool) -> bool {
  let Ok(current) = list_pid_spill_dirs() else {
    return false;
  };
  for dir in current.difference(before) {
    let Ok(entries) = fs::read_dir(dir) else {
      continue;
    };
    let bin_cnt = entries
      .filter_map(|e| e.ok().map(|item| item.path()))
      .filter(|p| p.extension().is_some_and(|ext| ext == "bin"))
      .count();
    if bin_cnt >= 16 {
      *saw_peak = true;
    } else if *saw_peak && bin_cnt <= 8 {
      return true;
    }
  }
  false
}

impl SpillHookStore {
  pub(super) fn new(inner: ScopedMemKvStore, before: BTreeSet<PathBuf>) -> Self {
    Self {
      inner,
      state: Rc::new(RefCell::new(HookState {
        before,
        mode: HookMode::None,
        saw_peak: false,
        cancelled: false,
      })),
    }
  }

  pub(super) fn arm_yield_on_run(&self, before: BTreeSet<PathBuf>) {
    let mut st = self.state.borrow_mut();
    st.before = before;
    st.mode = HookMode::YieldOnRun;
    st.saw_peak = false;
    st.cancelled = false;
  }

  pub(super) fn arm_cancel_on_final_merge(
    &self,
    before: BTreeSet<PathBuf>,
    abort_src: Rc<AbortSource>,
  ) {
    let mut st = self.state.borrow_mut();
    st.before = before;
    st.mode = HookMode::CancelOnFinalMerge { abort_src };
    st.saw_peak = false;
    st.cancelled = false;
  }

  pub(super) fn disarm(&self) {
    let mut st = self.state.borrow_mut();
    st.mode = HookMode::None;
  }

  pub(super) fn observe_final_merge(&self) -> bool {
    let mut st = self.state.borrow_mut();
    let before = st.before.clone();
    saw_final_merge_spill_write(&before, &mut st.saw_peak)
  }

  pub(super) fn is_cancelled(&self) -> bool {
    self.state.borrow().cancelled
  }

  pub(super) fn mark_cancelled(&self) {
    self.state.borrow_mut().cancelled = true;
  }
}

impl KvTxn for SpillHookTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let cancel_src = {
      let mut st = self.state.borrow_mut();
      if !st.cancelled
        && let HookMode::CancelOnFinalMerge { abort_src } = st.mode.clone()
      {
        let before = st.before.clone();
        if saw_final_merge_spill_write(&before, &mut st.saw_peak) {
          st.cancelled = true;
          Some(abort_src)
        } else {
          None
        }
      } else {
        None
      }
    };
    if let Some(abort_src) = cancel_src {
      abort_src.abort();
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for SpillHookStore {
  type Txn = SpillHookTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let should_yield = {
      let mut st = self.state.borrow_mut();
      match &st.mode {
        HookMode::None => false,
        HookMode::YieldOnRun => find_finished_spill_run(&st.before).is_some(),
        HookMode::CancelOnFinalMerge { .. } => {
          let before = st.before.clone();
          let prev_peak = st.saw_peak;
          let hit_final = saw_final_merge_spill_write(&before, &mut st.saw_peak);
          (!prev_peak && st.saw_peak) || hit_final
        }
      }
    };
    if should_yield {
      yield_now().await;
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(SpillHookTxn {
      inner,
      state: Rc::clone(&self.state),
    })
  }
}
