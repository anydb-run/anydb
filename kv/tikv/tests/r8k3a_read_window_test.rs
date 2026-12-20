//! Regression coverage for the key-ordered flushed write set and bounded
//! snapshot merges in `TiKvTxn`.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutOp, Route, ScanReq, TiKvTxn, TxnCfg, bound_scan_byte,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;
type KeyMap = BTreeMap<Vec<u8>, Vec<u8>>;
type FlushMap = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

#[derive(Default)]
struct Stats {
  buffer_get_call: Cell<usize>,
  max_buffer_key: Cell<usize>,
  max_buffer_byte: Cell<usize>,
  scan_call: Cell<usize>,
  scan_reverse_call: Cell<usize>,
  max_scan_limit: Cell<u32>,
}

impl Stats {
  fn reset(&self) {
    self.buffer_get_call.set(0);
    self.max_buffer_key.set(0);
    self.max_buffer_byte.set(0);
    self.scan_call.set(0);
    self.scan_reverse_call.set(0);
    self.max_scan_limit.set(0);
  }
}

#[derive(Clone)]
struct MemKvClient {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  committed: Rc<RefCell<KeyMap>>,
  flushed: Rc<RefCell<FlushMap>>,
  stats: Rc<Stats>,
}

impl MemKvClient {
  fn with_stats(row_li: PairLi, stats: Rc<Stats>) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r8k3"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      committed: Rc::new(RefCell::new(row_li.into_iter().collect())),
      flushed: Rc::new(RefCell::new(BTreeMap::new())),
      stats,
    }
  }

  fn range_pair_li(&self, req: &ScanReq, reverse: bool) -> PairLi {
    let committed = self.committed.borrow();
    let mut out = Vec::new();
    if reverse {
      for (key, value) in committed.iter().rev() {
        if key.as_slice() < req.begin.as_slice() {
          break;
        }
        if !req.end.is_empty() && key.as_slice() >= req.end.as_slice() {
          continue;
        }
        out.push((key.clone(), value.clone()));
        if out.len() >= req.limit as usize {
          break;
        }
      }
    } else {
      for (key, value) in committed.range(req.begin.clone()..) {
        if !req.end.is_empty() && key.as_slice() >= req.end.as_slice() {
          break;
        }
        out.push((key.clone(), value.clone()));
        if out.len() >= req.limit as usize {
          break;
        }
      }
    }
    out
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for MemKvClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for MemKvClient {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    unused()
  }

  async fn commit(&self, _req: CommitReq) -> KvResult<CommitResp> {
    unused()
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }

  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    unused()
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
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

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    let mut flushed = self.flushed.borrow_mut();
    for entry in req.mutation_li.iter() {
      match entry.op {
        MutOp::Put => {
          flushed.insert(entry.key.clone(), Some(entry.value.clone()));
        }
        MutOp::Delete => {
          flushed.insert(entry.key.clone(), None);
        }
        MutOp::Lock | MutOp::SharedLock => {}
      }
    }
    Ok(())
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let flushed = self.flushed.borrow();
    let value_li: Vec<Option<Vec<u8>>> = req
      .key_li
      .iter()
      .map(|key| flushed.get(key).cloned().flatten())
      .collect();
    self
      .stats
      .max_buffer_key
      .set(self.stats.max_buffer_key.get().max(req.key_li.len()));
    let byte = value_li
      .iter()
      .filter_map(|value| value.as_ref().map(Vec::len))
      .sum::<usize>();
    self
      .stats
      .max_buffer_byte
      .set(self.stats.max_buffer_byte.get().max(byte));
    self
      .stats
      .buffer_get_call
      .set(self.stats.buffer_get_call.get().saturating_add(1));
    Ok(value_li)
  }
}

impl KvClient for MemKvClient {
  async fn tso(&self) -> KvResult<u64> {
    Ok(100)
  }

  async fn get(&self, _req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self
      .stats
      .scan_call
      .set(self.stats.scan_call.get().saturating_add(1));
    self
      .stats
      .max_scan_limit
      .set(self.stats.max_scan_limit.get().max(req.limit));
    Ok(self.range_pair_li(&req, false))
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self
      .stats
      .scan_reverse_call
      .set(self.stats.scan_reverse_call.get().saturating_add(1));
    self
      .stats
      .max_scan_limit
      .set(self.stats.max_scan_limit.get().max(req.limit));
    Ok(self.range_pair_li(&req, true))
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<PairLi> {
    self
      .stats
      .scan_call
      .set(self.stats.scan_call.get().saturating_add(1));
    let pair_li = self.range_pair_li(&req, false);
    Ok(bound_scan_byte(pair_li, byte_max))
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
    Ok(())
  }

  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    __budget: TimeoutBudget,
  ) -> KvResult<()> {
    Ok(())
  }

  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    None
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(0)
  }
}

fn key(index: usize) -> Vec<u8> {
  format!("k{index:05}").into_bytes()
}

const WINDOW_BYTE: usize = 1 << 20;

fn mixed_value(index: usize) -> Vec<u8> {
  if (8..712).contains(&index) {
    vec![b'L'; 2_048]
  } else {
    vec![b's'; 8]
  }
}

#[test]
fn r8k3a_mixed_width_local_window_bytes_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_cnt = 720_usize;
    let stats = Rc::new(Stats::default());
    let client = MemKvClient::with_stats(Vec::new(), Rc::clone(&stats));
    let mut txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;
    let value_li: Vec<Vec<u8>> = (0..row_cnt).map(mixed_value).collect();
    for (index, value) in value_li.iter().enumerate() {
      txn.put(&key(index), value)?;
    }
    txn.flush_chunk().await?;

    let begin = key(0);
    let end = key(row_cnt);
    let limit = u32::try_from(row_cnt + 16)?;

    stats.reset();
    let forward = txn.scan(&begin, &end, limit).await?;
    assert_eq!(forward.len(), row_cnt);
    for (index, (row_key, row_value)) in forward.iter().enumerate() {
      assert_eq!(row_key.as_slice(), key(index).as_slice());
      assert_eq!(row_value, &value_li[index]);
    }
    assert!(
      stats.buffer_get_call.get() > 1,
      "mixed flushed scan must batch"
    );
    assert!(
      stats.max_buffer_byte.get() <= WINDOW_BYTE,
      "forward batch exceeded 1 MiB: {}",
      stats.max_buffer_byte.get()
    );

    stats.reset();
    let reverse = txn.scan_reverse(&begin, &end, limit).await?;
    assert_eq!(reverse.len(), row_cnt);
    assert_eq!(reverse[0].0, key(row_cnt - 1));
    assert_eq!(reverse[row_cnt - 1].0, key(0));
    assert!(
      stats.max_buffer_byte.get() <= WINDOW_BYTE,
      "reverse batch exceeded 1 MiB: {}",
      stats.max_buffer_byte.get()
    );

    stats.reset();
    let byte_page = txn.scan_byte(&begin, &end, limit, WINDOW_BYTE).await?;
    assert!(!byte_page.is_empty());
    assert!(
      stats.max_buffer_byte.get() <= WINDOW_BYTE,
      "byte scan batch exceeded 1 MiB: {}",
      stats.max_buffer_byte.get()
    );
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn r8k3a_single_oversized_local_row_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let stats = Rc::new(Stats::default());
    let client = MemKvClient::with_stats(Vec::new(), Rc::clone(&stats));
    let mut txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;
    let oversized = vec![b'X'; WINDOW_BYTE + 1_024];
    let row_cnt = 64_usize;
    txn.put(&key(0), &oversized)?;
    for index in 1..row_cnt {
      txn.put(&key(index), b"small")?;
    }
    txn.flush_chunk().await?;

    let begin = key(0);
    let end = key(row_cnt);
    let limit = u32::try_from(row_cnt + 16)?;

    stats.reset();
    let forward = txn.scan(&begin, &end, limit).await?;
    assert_eq!(forward.len(), row_cnt);
    assert_eq!(forward[0].1, oversized);
    assert_eq!(forward[row_cnt - 1].1, b"small");
    assert!(
      stats.max_buffer_byte.get() <= oversized.len(),
      "oversized row shared a batch with another value: {}",
      stats.max_buffer_byte.get()
    );

    stats.reset();
    let reverse = txn.scan_reverse(&begin, &end, limit).await?;
    assert_eq!(reverse.len(), row_cnt);
    assert_eq!(reverse[row_cnt - 1].1, oversized);
    assert_eq!(reverse[0].1, b"small");
    assert!(
      stats.max_buffer_byte.get() <= oversized.len(),
      "reverse oversized row shared a batch with another value: {}",
      stats.max_buffer_byte.get()
    );
    txn.rollback().await?;
    Ok(())
  })
}
