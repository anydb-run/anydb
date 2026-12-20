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
  fn new(row_li: PairLi) -> Self {
    Self::with_stats(row_li, Rc::new(Stats::default()))
  }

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

fn value(index: usize) -> Vec<u8> {
  if index % 4 == 0 {
    vec![b'L'; 320]
  } else {
    vec![b's'; 9]
  }
}

#[test]
fn r8k3_small_limit_scan_fetches_bounded_flushed_values() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let base: PairLi = (0..512)
      .map(|index| (key(index), b"base".to_vec()))
      .collect();
    let stats = Rc::new(Stats::default());
    let client = MemKvClient::with_stats(base, Rc::clone(&stats));
    let mut txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;
    for index in 0..512 {
      txn.put(&key(index), &[b'f'; 24])?;
    }
    txn.flush_chunk().await?;

    let begin = key(0);
    let end = key(600);

    stats.reset();
    let first = txn.scan(&begin, &end, 1).await?;
    assert_eq!(first, vec![(key(0), vec![b'f'; 24])]);
    assert!(
      stats.max_buffer_key.get() <= 2,
      "small-limit scan read too many flushed values: {}",
      stats.max_buffer_key.get()
    );
    assert!(stats.buffer_get_call.get() <= 2);
    assert!(stats.scan_call.get() <= 2);

    stats.reset();
    let last = txn.scan_reverse(&begin, &end, 1).await?;
    assert_eq!(last, vec![(key(511), vec![b'f'; 24])]);
    assert!(stats.max_buffer_key.get() <= 2);
    assert!(stats.scan_reverse_call.get() <= 2);

    stats.reset();
    let first_byte = txn.scan_byte(&begin, &end, 1, 1 << 20).await?;
    assert_eq!(first_byte, vec![(key(0), vec![b'f'; 24])]);
    assert!(stats.max_buffer_key.get() <= 2);
    assert!(stats.scan_call.get() <= 2);

    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn r8k3_flushed_merge_matches_unflushed_forward_reverse_and_bounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_cnt = 1_200;
    let base: PairLi = (0..row_cnt)
      .map(|index| (key(index), b"base".to_vec()))
      .collect();
    let stats = Rc::new(Stats::default());
    let flushed_client = MemKvClient::with_stats(base.clone(), Rc::clone(&stats));
    let plain_client = MemKvClient::new(base);
    let mut flushed = TiKvTxn::begin(flushed_client, TxnCfg::new(), TimeoutBudget::empty()).await?;
    let mut plain = TiKvTxn::begin(plain_client, TxnCfg::new(), TimeoutBudget::empty()).await?;

    for index in 0..row_cnt {
      match index % 7 {
        0 => {
          flushed.delete(&key(index))?;
          plain.delete(&key(index))?;
        }
        1 => {
          flushed.put(&key(index), b"earlier")?;
          flushed.put(&key(index), &value(index))?;
          plain.put(&key(index), b"earlier")?;
          plain.put(&key(index), &value(index))?;
        }
        _ => {
          flushed.put(&key(index), &value(index))?;
          plain.put(&key(index), &value(index))?;
        }
      }
      if index % 64 == 63 {
        flushed.flush_chunk().await?;
      }
    }
    flushed.put(&key(5), b"late")?;
    flushed.flush_chunk().await?;
    plain.put(&key(5), b"late")?;

    let begin = key(0);
    let end = key(row_cnt);
    let limit = u32::try_from(row_cnt + 16)?;
    let expected = plain.scan(&begin, &end, limit).await?;
    let expected_reverse = plain.scan_reverse(&begin, &end, limit).await?;

    stats.reset();
    let forward = flushed.scan(&begin, &end, limit).await?;
    assert_eq!(forward, expected);
    assert!(stats.buffer_get_call.get() > 1);
    assert!(stats.max_buffer_key.get() <= 1_024);
    assert!(stats.max_buffer_byte.get() <= 1_500_000);
    assert!(stats.scan_call.get() <= 16);

    stats.reset();
    let reverse = flushed.scan_reverse(&begin, &end, limit).await?;
    assert_eq!(reverse, expected_reverse);
    assert!(stats.max_buffer_key.get() <= 1_024);
    assert!(stats.max_buffer_byte.get() <= 1_500_000);
    assert!(stats.scan_reverse_call.get() <= 16);

    let limited = flushed.scan(&begin, &end, 23).await?;
    assert_eq!(
      limited,
      expected.iter().take(23).cloned().collect::<Vec<_>>()
    );
    let limited_reverse = flushed.scan_reverse(&begin, &end, 23).await?;
    assert_eq!(
      limited_reverse,
      expected_reverse
        .iter()
        .take(23)
        .cloned()
        .collect::<Vec<_>>()
    );

    let sub_begin = key(300);
    let sub_end = key(350);
    stats.reset();
    let sub = flushed.scan(&sub_begin, &sub_end, 200).await?;
    assert_eq!(sub, plain.scan(&sub_begin, &sub_end, 200).await?);
    assert!(
      stats.max_buffer_key.get() <= 64,
      "subrange fetched unrelated flushed keys: {}",
      stats.max_buffer_key.get()
    );
    assert!(stats.scan_call.get() <= 4);
    let sub_reverse = flushed.scan_reverse(&sub_begin, &sub_end, 200).await?;
    assert_eq!(
      sub_reverse,
      plain.scan_reverse(&sub_begin, &sub_end, 200).await?
    );

    flushed.rollback().await?;
    plain.rollback().await?;
    Ok(())
  })
}

#[test]
fn r8k3_flushed_sorted_index_tracks_order_across_chunks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let client = MemKvClient::new(Vec::new());
    let mut txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;
    for index in [3_usize, 1, 4, 2] {
      txn.put(&key(index), b"v")?;
    }
    txn.flush_chunk().await?;
    let state = txn.state();
    assert_eq!(state.flushed_sorted_len(), 4);
    let sorted: Vec<Vec<u8>> = (0..state.flushed_sorted_len())
      .filter_map(|pos| state.flushed_sorted_key(pos).map(<[u8]>::to_vec))
      .collect();
    assert_eq!(sorted, vec![key(1), key(2), key(3), key(4)]);
    let (start, stop) = state.flushed_sorted_range(&key(2), &key(4));
    assert_eq!((start, stop), (1, 3));
    txn.put(&key(0), b"v")?;
    txn.put(&key(3), b"v2")?;
    txn.flush_chunk().await?;
    let state = txn.state();
    assert_eq!(state.flushed_key_li().len(), 5);
    let sorted: Vec<Vec<u8>> = (0..state.flushed_sorted_len())
      .filter_map(|pos| state.flushed_sorted_key(pos).map(<[u8]>::to_vec))
      .collect();
    assert_eq!(sorted, vec![key(0), key(1), key(2), key(3), key(4)]);
    txn.rollback().await?;
    Ok(())
  })
}
