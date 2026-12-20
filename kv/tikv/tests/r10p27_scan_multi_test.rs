//! r10p27: multi-range snapshot scans preserve range order and local writes.

use std::{cell::Cell, collections::BTreeMap, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq, TiKvTxn, TxnCfg,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;
type CommittedMap = Rc<BTreeMap<Vec<u8>, Vec<u8>>>;

#[derive(Clone)]
struct CountingClient {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  committed: CommittedMap,
  scan_cnt: Rc<Cell<usize>>,
}

impl CountingClient {
  fn new(row_li: PairLi) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r10p27"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      committed: Rc::new(row_li.into_iter().collect()),
      scan_cnt: Rc::new(Cell::new(0)),
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for CountingClient {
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

  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    unused()
  }

  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    Ok(100)
  }

  async fn get(&self, _req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    let mut out = Vec::new();
    for (key, value) in self.committed.range(req.begin.clone()..) {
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

fn dataset() -> PairLi {
  vec![
    (b"a1".to_vec(), b"va1".to_vec()),
    (b"a2".to_vec(), b"va2".to_vec()),
    (b"b1".to_vec(), b"vb1".to_vec()),
    (b"b2".to_vec(), b"vb2".to_vec()),
  ]
}

#[test]
fn scan_multi_preserves_range_order_and_request_bound() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let client = CountingClient::new(dataset());
    let scan_cnt = Rc::clone(&client.scan_cnt);
    let txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;
    let range_li = vec![
      (b"b1".to_vec(), b"b2".to_vec()),
      (b"a".to_vec(), b"b".to_vec()),
      (b"a2".to_vec(), b"b1".to_vec()),
      (b"z".to_vec(), b"zz".to_vec()),
    ];
    let out_li = txn.scan_multi(&range_li, 10).await?;
    assert_eq!(scan_cnt.get(), range_li.len());
    assert_eq!(
      out_li,
      vec![
        vec![(b"b1".to_vec(), b"vb1".to_vec())],
        vec![
          (b"a1".to_vec(), b"va1".to_vec()),
          (b"a2".to_vec(), b"va2".to_vec())
        ],
        vec![(b"a2".to_vec(), b"va2".to_vec())],
        Vec::new(),
      ]
    );
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn scan_multi_keeps_local_put_visible_in_its_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let client = CountingClient::new(dataset());
    let scan_cnt = Rc::clone(&client.scan_cnt);
    let mut txn = TiKvTxn::begin(client, TxnCfg::new(), TimeoutBudget::empty()).await?;
    txn.put(b"a2", b"local_a2")?;
    let range_li = vec![
      (b"a1".to_vec(), b"a3".to_vec()),
      (b"b1".to_vec(), b"b3".to_vec()),
    ];
    let out_li = txn.scan_multi(&range_li, 10).await?;
    assert_eq!(scan_cnt.get(), range_li.len());
    assert_eq!(
      out_li,
      vec![
        vec![
          (b"a1".to_vec(), b"va1".to_vec()),
          (b"a2".to_vec(), b"local_a2".to_vec()),
        ],
        vec![
          (b"b1".to_vec(), b"vb1".to_vec()),
          (b"b2".to_vec(), b"vb2".to_vec()),
        ],
      ]
    );
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}
