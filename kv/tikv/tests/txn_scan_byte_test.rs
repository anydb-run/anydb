//! Regression coverage for `TiKvTxn::scan_byte` overlay bounds and deleted-page looping.

use std::{cell::RefCell, collections::BTreeMap, error, rc::Rc, time::Instant};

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
type CommittedMap = Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>;
type FlushedMap = Rc<RefCell<BTreeMap<Vec<u8>, Option<Vec<u8>>>>>;

#[derive(Clone)]
struct MemKvClient {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  committed: CommittedMap,
  flushed: FlushedMap,
}

impl MemKvClient {
  fn new(row_li: PairLi) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "scan_byte_test"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      committed: Rc::new(RefCell::new(row_li.into_iter().collect())),
      flushed: Rc::new(RefCell::new(BTreeMap::new())),
    }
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
    unused()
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
    Ok(
      req
        .key_li
        .iter()
        .map(|key| flushed.get(key).cloned().flatten())
        .collect(),
    )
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
    let committed = self.committed.borrow();
    let mut out = Vec::new();
    for (key, value) in committed.range(req.begin..) {
      if !req.end.is_empty() && key.as_slice() >= req.end.as_slice() {
        break;
      }
      out.push((key.clone(), value.clone()));
      if out.len() >= req.limit as usize {
        break;
      }
    }
    Ok(out)
  }

  async fn scan_reverse(&self, _req: ScanReq) -> KvResult<PairLi> {
    unused()
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<PairLi> {
    let pair_li = self.scan(req).await?;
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

async fn collect_page_li(
  txn: &TiKvTxn<MemKvClient>,
  begin: &[u8],
  end: &[u8],
  limit: u32,
  byte_max: usize,
) -> KvResult<PairLi> {
  let mut cursor = begin.to_vec();
  let mut all = Vec::new();
  loop {
    let page = txn.scan_byte(&cursor, end, limit, byte_max).await?;
    if page.is_empty() {
      break;
    }
    let Some(last) = page.last().map(|(key, _)| key.clone()) else {
      break;
    };
    all.extend(page);
    cursor = last;
    cursor.push(0);
    if !end.is_empty() && cursor.as_slice() >= end {
      break;
    }
  }
  Ok(all)
}

#[test]
fn cross_page_scan_byte_with_trailing_small_put_skips_zero_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 5 remote rows of 100 bytes total (key 2B + value 98B); byte_max = 250 fits 2 rows per page.
    let remote: PairLi = (1..=5_u8)
      .map(|idx| (vec![b'k', b'0' + idx], vec![b'r'; 98]))
      .collect();
    let client = MemKvClient::new(remote);
    let mut txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;

    // Trailing small puts in both flushed state and local buffer must not leapfrog
    // unscanned remote rows k3..k5 when the first page truncates at k2.
    txn.put(b"k8", b"f")?;
    txn.flush_chunk().await?;
    txn.put(b"k9", b"s")?;

    let all = collect_page_li(&txn, b"k0", b"kz", 100, 250).await?;
    let key_li: Vec<Vec<u8>> = all.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(
      key_li,
      vec![
        b"k1".to_vec(),
        b"k2".to_vec(),
        b"k3".to_vec(),
        b"k4".to_vec(),
        b"k5".to_vec(),
        b"k8".to_vec(),
        b"k9".to_vec(),
      ]
    );
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn full_page_local_delete_loops_forward_without_premature_eof() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let remote: PairLi = (1..=6_u8)
      .map(|idx| (vec![b'k', b'0' + idx], vec![b'r'; 98]))
      .collect();
    let client = MemKvClient::new(remote);
    let mut txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;

    // Delete the entire first page (k1, k2) in local overlay and k3 via flushed delete.
    txn.delete(b"k3")?;
    txn.flush_chunk().await?;
    txn.delete(b"k1")?;
    txn.delete(b"k2")?;

    // A single `scan_byte` call must advance past the emptied page instead of returning empty EOF.
    let first_page = txn.scan_byte(b"k0", b"kz", 100, 250).await?;
    assert!(
      !first_page.is_empty(),
      "emptied page must loop forward instead of returning premature EOF"
    );

    let all = collect_page_li(&txn, b"k0", b"kz", 100, 250).await?;
    let key_li: Vec<Vec<u8>> = all.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(key_li, vec![b"k4".to_vec(), b"k5".to_vec(), b"k6".to_vec()]);

    // When every remote row is deleted and only a trailing Put remains, it is still returned.
    txn.delete(b"k4")?;
    txn.delete(b"k5")?;
    txn.delete(b"k6")?;
    txn.put(b"k9", b"tail")?;
    let tail_only = collect_page_li(&txn, b"k0", b"kz", 100, 250).await?;
    assert_eq!(tail_only, vec![(b"k9".to_vec(), b"tail".to_vec())]);
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn flushed_overwrite_limit_cap_and_exact_end_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let remote: PairLi = (1..=4_u8)
      .map(|idx| (vec![b'k', b'0' + idx], vec![b'r'; 98]))
      .collect();
    let client = MemKvClient::new(remote);
    let mut txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;

    // Flushed overwrite at k2 sits inside the first truncated remote page [k1, k2],
    // while flushed put at k8 stays outside until the remote range is exhausted.
    txn.put(b"k2", b"flushed_v2")?;
    txn.put(b"k8", b"flushed_v8")?;
    txn.flush_chunk().await?;

    let first_page = txn.scan_byte(b"k0", b"kz", 100, 250).await?;
    assert_eq!(
      first_page,
      vec![
        (b"k1".to_vec(), vec![b'r'; 98]),
        (b"k2".to_vec(), b"flushed_v2".to_vec()),
      ]
    );

    // `limit` still caps the page even when `byte_max` allows more rows.
    let limited = txn.scan_byte(b"k0", b"kz", 1, 250).await?;
    assert_eq!(limited, vec![(b"k1".to_vec(), vec![b'r'; 98])]);

    // When `cursor == last_remote_key` and `next == end`, deleting that single
    // row stops cleanly at `end` without overflowing into keys past `end`.
    txn.delete(b"k1")?;
    let deleted_exact = txn.scan_byte(b"k1", b"k1\0", 10, 250).await?;
    assert!(deleted_exact.is_empty());

    // After k1 is deleted, `limit = 1` advances to k2 (the flushed overwrite).
    let limited_after_del = txn.scan_byte(b"k0", b"kz", 1, 250).await?;
    assert_eq!(
      limited_after_del,
      vec![(b"k2".to_vec(), b"flushed_v2".to_vec())]
    );

    // Full pagination still visits k2, k3, k4, k8 in strict order.
    let all = collect_page_li(&txn, b"k0", b"kz", 100, 250).await?;
    let key_li: Vec<Vec<u8>> = all.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(
      key_li,
      vec![
        b"k2".to_vec(),
        b"k3".to_vec(),
        b"k4".to_vec(),
        b"k8".to_vec()
      ]
    );
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}
