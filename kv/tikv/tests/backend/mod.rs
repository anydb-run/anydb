//! Recording backend shared by the transaction cancellation tests.
//!
//! The backend blocks flush generations behind a switchable gate, so a test can
//! cancel a join while a specific generation is still in flight.

use core::future::pending;
use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutationEntry, Route, ScanReq, TiKvTxn, TxnCfg,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};

pub(crate) type RollbackLog = Rc<RefCell<Vec<Vec<Vec<u8>>>>>;
/// Results keyed by flush generation.
pub(crate) type GenFlushResultLi = Rc<RefCell<Vec<(u64, KvResult<()>)>>>;

/// Backend recording commits, rollbacks and the prewritten mutations.
#[derive(Clone)]
pub(crate) struct RecordingBackend {
  pub(crate) keyspace: KeyspaceCodec,
  pub(crate) window: Rc<AdaptiveWindow>,
  pub(crate) stored_value: Option<Vec<u8>>,
  pub(crate) cold: Rc<Cell<bool>>,
  pub(crate) warming: Rc<Cell<bool>>,
  pub(crate) prewrite_entered: Rc<Cell<bool>>,
  pub(crate) prewrite_blocked: Rc<Cell<bool>>,
  pub(crate) one_pc_commit: Rc<Cell<bool>>,
  pub(crate) prewrite_li: Rc<RefCell<Vec<MutationEntry>>>,
  pub(crate) rollback_li: RollbackLog,
  pub(crate) pessimistic_entered: Rc<Cell<bool>>,
  pub(crate) pessimistic_blocked: Rc<Cell<bool>>,
  pub(crate) pessimistic_rollback_li: RollbackLog,
  pub(crate) pessimistic_req_li: Rc<RefCell<Vec<PessimisticReq>>>,
  pub(crate) pessimistic_result_li: Rc<RefCell<VecDeque<KvResult<PessimisticResp>>>>,
  pub(crate) tso_blocked: Rc<Cell<bool>>,
  pub(crate) tso_cnt: Rc<Cell<u32>>,
  pub(crate) status_commit_ts: Rc<Cell<u64>>,
  pub(crate) status_cnt: Rc<Cell<u32>>,
  pub(crate) resolve_cnt: Rc<Cell<u32>>,
  pub(crate) flush_started: Rc<Cell<u32>>,
  pub(crate) flush_done_cnt: Rc<Cell<u32>>,
  pub(crate) flush_cnt: Rc<Cell<u32>>,
  pub(crate) flush_max: Rc<Cell<u32>>,
  pub(crate) flush_gate: Rc<Cell<bool>>,
  /// Lowest generation blocked while `flush_gate` is closed.
  pub(crate) flush_block_from: Rc<Cell<u64>>,
  /// Generation currently waiting on the gate, zero when none waits.
  pub(crate) flush_wait_gen: Rc<Cell<u64>>,
  /// Result applied to one specific flush generation.
  pub(crate) flush_gen_result_li: GenFlushResultLi,
  pub(crate) flush_result_li: Rc<RefCell<VecDeque<KvResult<()>>>>,
}

impl RecordingBackend {
  pub(crate) fn new(stored_value: Option<Vec<u8>>) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "txn_lock_cancel"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      stored_value,
      cold: Rc::default(),
      warming: Rc::default(),
      prewrite_entered: Rc::new(Cell::new(false)),
      prewrite_blocked: Rc::new(Cell::new(false)),
      one_pc_commit: Rc::new(Cell::new(false)),
      prewrite_li: Rc::new(RefCell::new(Vec::new())),
      rollback_li: Rc::new(RefCell::new(Vec::new())),
      pessimistic_entered: Rc::new(Cell::new(false)),
      pessimistic_blocked: Rc::new(Cell::new(false)),
      pessimistic_rollback_li: Rc::new(RefCell::new(Vec::new())),
      pessimistic_req_li: Rc::new(RefCell::new(Vec::new())),
      pessimistic_result_li: Rc::new(RefCell::new(VecDeque::new())),
      tso_blocked: Rc::default(),
      tso_cnt: Rc::new(Cell::new(0)),
      status_commit_ts: Rc::new(Cell::new(0)),
      status_cnt: Rc::new(Cell::new(0)),
      resolve_cnt: Rc::new(Cell::new(0)),
      flush_started: Rc::new(Cell::new(0)),
      flush_done_cnt: Rc::new(Cell::new(0)),
      flush_cnt: Rc::new(Cell::new(0)),
      flush_max: Rc::new(Cell::new(0)),
      flush_gate: Rc::new(Cell::new(true)),
      flush_block_from: Rc::new(Cell::new(0)),
      flush_wait_gen: Rc::new(Cell::new(0)),
      flush_gen_result_li: Rc::new(RefCell::new(Vec::new())),
      flush_result_li: Rc::new(RefCell::new(VecDeque::new())),
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for RecordingBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for RecordingBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self
      .prewrite_li
      .borrow_mut()
      .extend(req.mutation_li.iter().cloned());
    self.prewrite_entered.set(true);
    if self.prewrite_blocked.get() {
      pending::<()>().await;
    }
    Ok(if req.try_one_pc && self.one_pc_commit.get() {
      PrewriteResp {
        one_pc_commit_ts: req.start_ts.saturating_add(1),
        ..PrewriteResp::default()
      }
    } else {
      PrewriteResp::default()
    })
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.rollback_li.borrow_mut().push(req.key_li);
    Ok(())
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.pessimistic_req_li.borrow_mut().push(req.clone());
    self.pessimistic_entered.set(true);
    if self.pessimistic_blocked.get() {
      pending::<()>().await;
    }
    match self.pessimistic_result_li.borrow_mut().pop_front() {
      Some(result) => result,
      None => Ok(PessimisticResp::default()),
    }
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.pessimistic_rollback_li.borrow_mut().push(req.key_li);
    Ok(())
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    unused()
  }

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.status_cnt.set(self.status_cnt.get().saturating_add(1));
    Ok(CheckTxnStatusResp {
      commit_ts: self.status_commit_ts.get(),
      ..CheckTxnStatusResp::default()
    })
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    self
      .resolve_cnt
      .set(self.resolve_cnt.get().saturating_add(1));
    Ok(())
  }

  async fn heartbeat(&self, _req: HeartbeatReq) -> KvResult<u64> {
    unused()
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    let started = self.flush_started.get().saturating_add(1);
    self.flush_started.set(started);
    self.flush_max.set(self.flush_max.get().max(started));
    self.flush_cnt.set(self.flush_cnt.get().saturating_add(1));
    while !self.flush_gate.get() && req.generation >= self.flush_block_from.get() {
      self.flush_wait_gen.set(req.generation);
      hio::yield_now().await;
    }
    self.flush_wait_gen.set(0);
    self
      .flush_started
      .set(self.flush_started.get().saturating_sub(1));
    self
      .flush_done_cnt
      .set(self.flush_done_cnt.get().saturating_add(1));
    let by_gen = self
      .flush_gen_result_li
      .borrow()
      .iter()
      .position(|(generation, _)| *generation == req.generation);
    if let Some(pos) = by_gen {
      let (_, result) = self.flush_gen_result_li.borrow_mut().remove(pos);
      return result;
    }
    match self.flush_result_li.borrow_mut().pop_front() {
      Some(result) => result,
      None => Ok(()),
    }
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for RecordingBackend {
  async fn tso(&self) -> KvResult<u64> {
    self.tso_cnt.set(self.tso_cnt.get().saturating_add(1));
    if self.tso_blocked.get() {
      pending::<()>().await;
    }
    Ok(100)
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    Ok(
      req
        .key_li
        .iter()
        .map(|_| self.stored_value.clone())
        .collect(),
    )
  }

  async fn scan(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unused()
  }

  async fn scan_reverse(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    unused()
  }

  async fn get_store_safe_ts(
    &self,
    _store_id: u64,
    _start: &[u8],
    _end: &[u8],
    _budget: TimeoutBudget,
    _now: Instant,
  ) -> KvResult<u64> {
    unused()
  }

  async fn coprocessor(&self, _req: CoprReq) -> KvResult<CoprBatch> {
    unused()
  }

  async fn destroy_range(&self, _req: DestroyReq) -> KvResult<()> {
    unused()
  }

  fn route(&self, _start: &[u8], _end: &[u8]) -> Vec<Route> {
    Vec::new()
  }

  fn window(&self, _store_id: u64) -> Rc<AdaptiveWindow> {
    Rc::clone(&self.window)
  }

  fn route_prefix(&self, _start: &[u8], _end: &[u8], _max_region: usize) -> Vec<Route> {
    Vec::new()
  }

  fn route_suffix(&self, _lower: &[u8], _upper: &[u8], _max_region: usize) -> Vec<Route> {
    Vec::new()
  }

  async fn warm_prefix(
    &self,
    _start: &[u8],
    _end: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    unused()
  }

  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    unused()
  }

  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    (!self.cold.get()).then_some(1)
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    self.warming.set(true);
    pending().await
  }
}

pub(crate) async fn txn_with(backend: RecordingBackend) -> KvResult<TiKvTxn<RecordingBackend>> {
  TiKvTxn::begin(backend, TxnCfg::optimistic(), TimeoutBudget::empty()).await
}

/// Waits until `flag` is set, yielding to the executor between checks.
pub(crate) async fn wait_flag(flag: Rc<Cell<bool>>) {
  while !flag.get() {
    hio::yield_now().await;
  }
}
