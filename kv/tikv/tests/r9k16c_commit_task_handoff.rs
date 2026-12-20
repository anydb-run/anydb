//! Async-commit phase two must hand its key list to the task without copying.
//!
//! The transaction commits a cross-region async batch and compares the heap
//! bytes allocated while enqueueing against the bytes a full key-list clone
//! would require.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CommitKind, CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity,
  KvResult, Route, ScanReq, TiKvTxn, TxnCfg,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::{MockRuntime, yield_now};

type TestResult = Result<(), Box<dyn error::Error>>;

struct CountingAlloc;

thread_local! {
  static ALLOCATED_BYTE: Cell<usize> = const { Cell::new(0) };
}

fn note_alloc(size: usize) {
  let _ = ALLOCATED_BYTE.try_with(|cell| cell.set(cell.get().saturating_add(size)));
}

// SAFETY: every method forwards the exact layout and pointer to `System`, and
// the counter is thread-local, so no operation can race.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    note_alloc(layout.size());
    // SAFETY: the caller upholds the `GlobalAlloc::alloc` contract and the
    // layout is forwarded unchanged.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the pointer and layout come from a previous allocation.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

fn allocated_byte() -> usize {
  ALLOCATED_BYTE.try_with(Cell::get).unwrap_or(0)
}

const KEY_CNT: usize = 512;
/// A full `Vec<Vec<u8>>` clone of 512 keys allocates well above this bound.
const CLONE_ALLOC_CEILING: usize = 8 * 1024;

#[derive(Clone)]
struct CommitRecord {
  key_cnt: usize,
  allocated_byte: usize,
}

#[derive(Clone)]
struct HandoffBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  prewrite_allocated_byte: Rc<Cell<usize>>,
  commit_record_li: Rc<RefCell<Vec<CommitRecord>>>,
}

impl HandoffBackend {
  fn new() -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r9k16c"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      prewrite_allocated_byte: Rc::new(Cell::new(0)),
      commit_record_li: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for HandoffBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for HandoffBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.prewrite_allocated_byte.set(allocated_byte());
    Ok(PrewriteResp {
      min_commit_ts: if req.use_async_commit {
        req.min_commit_ts
      } else {
        0
      },
      ..PrewriteResp::default()
    })
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.commit_record_li.borrow_mut().push(CommitRecord {
      key_cnt: req.key_li.len(),
      allocated_byte: allocated_byte(),
    });
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    unused()
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    unused()
  }

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    unused()
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    unused()
  }

  async fn heartbeat(&self, _req: HeartbeatReq) -> KvResult<u64> {
    unused()
  }

  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    unused()
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for HandoffBackend {
  async fn tso(&self) -> KvResult<u64> {
    Ok(100)
  }

  async fn get(&self, _req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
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
    Some(2)
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(2)
  }

  fn heartbeat_hub(&self) -> Option<Rc<anydb_kv::TxnHeartbeatHub<Self>>> {
    None
  }
}

#[test]
fn r9k16c_async_commit_enqueue_does_not_copy_key_list() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = HandoffBackend::new();
    // Warm the runtime task slab so its one-time allocation is not charged to
    // the measured enqueue path.
    let mut warmup = TiKvTxn::begin(backend.clone(), TxnCfg::new(), TimeoutBudget::empty()).await?;
    warmup.put(b"w0", b"")?;
    warmup.put(b"w1", b"")?;
    warmup.commit().await?;
    for _ in 0..256 {
      if !backend.commit_record_li.borrow().is_empty() {
        break;
      }
      yield_now().await;
    }
    backend.commit_record_li.borrow_mut().clear();
    let mut txn = TiKvTxn::begin(backend.clone(), TxnCfg::new(), TimeoutBudget::empty()).await?;
    for idx in 0..KEY_CNT {
      let key = format!("k{idx:03}");
      txn.put(key.as_bytes(), b"")?;
    }
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::AsyncCommit);
    for _ in 0..256 {
      if !backend.commit_record_li.borrow().is_empty() {
        break;
      }
      yield_now().await;
    }
    let record_li = backend.commit_record_li.borrow();
    assert_eq!(
      record_li.len(),
      1,
      "async commit must send one phase-two request"
    );
    let record = &record_li[0];
    assert_eq!(record.key_cnt, KEY_CNT);
    let enqueue_byte = record
      .allocated_byte
      .saturating_sub(backend.prewrite_allocated_byte.get());
    assert!(
      enqueue_byte < CLONE_ALLOC_CEILING,
      "enqueue allocated {enqueue_byte} bytes, which indicates a key-list copy"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
