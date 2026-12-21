#![recursion_limit = "256"]
//! r18p2: bounded lock-resolution probes under statement deadlines, active-lock
//! bypass on `PessimisticLock`, and monotonic `for_update_ts` on `Conflict`.

use hio::{
  Either, IoResult, JoinHandle, Runtime, chan::oneshot, select, tcp::listen, try_spawn_local,
};
#[path = "support/batch_h2.rs"]
pub mod batch_h2;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  error::Error,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  AdaptiveWindow, KeyspaceId, TSO_LOGICAL_BIT, TimeoutBudget, TimeoutKind, WindowCfg,
};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  LockResolver, LockedKey, PdClient, RetryCfg, Route, ScanReq, TiKvTransport, TiKvTxn, TxnCfg,
  TxnMode,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};

const EXPECTED_LOCK_RESOLVE_ROUND: u32 = 16;

fn pessimistic_cfg() -> TxnCfg {
  TxnCfg {
    mode: TxnMode::Pessimistic,
    ..TxnCfg::new()
  }
}
use anydb_kv_proto::{
  kvrpcpb::{
    Action, CheckTxnStatusResponse, KeyError, LockInfo, Op, PessimisticLockResponse,
    ResolveLockResponse,
  },
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetRegionRequest, GetRegionResponse,
    GetStoreRequest, GetStoreResponse, PdRegion,
  },
  tikvpb::{BatchResp, batch_req, batch_resp},
};
use batch_h2::{ok_batch_resp, spawn_batch_store};
use prost::Message;
use support::{
  H2Server, bootstrap_channel, decode_query_region, ok_header, query_region_resp, send_query_reply,
  send_unary,
};

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone)]
struct ProbeBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  tso_li: Rc<RefCell<VecDeque<u64>>>,
  status_cnt: Rc<Cell<u32>>,
  pessimistic_result_li: Rc<RefCell<VecDeque<KvResult<PessimisticResp>>>>,
  pessimistic_req_li: Rc<RefCell<Vec<PessimisticReq>>>,
}

impl ProbeBackend {
  fn new() -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(42).expect("valid keyspace id"), "r18p2"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      tso_li: Rc::new(RefCell::new(VecDeque::new())),
      status_cnt: Rc::new(Cell::new(0)),
      pessimistic_result_li: Rc::new(RefCell::new(VecDeque::new())),
      pessimistic_req_li: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for ProbeBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for ProbeBackend {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    unused()
  }

  async fn commit(&self, _req: CommitReq) -> KvResult<CommitResp> {
    unused()
  }

  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    unused()
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.pessimistic_req_li.borrow_mut().push(req);
    if let Some(res) = self.pessimistic_result_li.borrow_mut().pop_front() {
      return res;
    }
    Ok(PessimisticResp::default())
  }

  async fn pessimistic_rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }

  async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    unused()
  }

  async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.status_cnt.set(self.status_cnt.get().saturating_add(1));
    Ok(CheckTxnStatusResp {
      lock_ttl: 60_000,
      commit_ts: 0,
      action: Action::NoAction as i32,
      lock: None,
    })
  }

  async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
    Ok(())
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

impl KvClient for ProbeBackend {
  async fn tso(&self) -> KvResult<u64> {
    Ok(self.tso_li.borrow_mut().pop_front().unwrap_or(100))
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
    _budget: TimeoutBudget,
  ) -> KvResult<()> {
    Ok(())
  }

  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    _budget: TimeoutBudget,
  ) -> KvResult<()> {
    Ok(())
  }

  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    Some(1)
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(1)
  }

  fn window(&self, _store_id: u64) -> Rc<AdaptiveWindow> {
    Rc::clone(&self.window)
  }
}

#[test]
fn resolve_at_bounds_active_lock_probes_even_with_statement_deadline() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let backend = ProbeBackend::new();
    let resolver = LockResolver::new(backend.clone());
    let lock = LockedKey {
      key: b"hot".to_vec(),
      lock_ts: 10 << TSO_LOGICAL_BIT,
      primary: b"hot".to_vec(),
      ttl: 60_000,
      lock_type: Op::PessimisticLock as i32,
      min_commit_ts: 0,
      use_async_commit: false,
      secondary_li: Vec::new(),
      txn_size: 1,
      for_update_ts: 10 << TSO_LOGICAL_BIT,
      shared_lock_li: Vec::new(),
    };
    let budget = TimeoutBudget {
      stmt_deadline: Some(Instant::now() + Duration::from_secs(30)),
      ..TimeoutBudget::empty()
    };
    let started = Instant::now();
    let err = resolver
      .resolve_at(&lock, 20 << TSO_LOGICAL_BIT, budget, started, None)
      .await
      .expect_err("sustained active lock must stop at probe cap");
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Lock)));
    assert_eq!(backend.status_cnt.get(), EXPECTED_LOCK_RESOLVE_ROUND);
    assert!(
      started.elapsed() < Duration::from_secs(5),
      "jittered backoff must finish far before the 30s statement deadline"
    );
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn txn_lock_conflict_keeps_for_update_ts_monotonic() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let backend = ProbeBackend::new();
    backend.tso_li.borrow_mut().push_back(200);
    // Simulate a stale TSO reply returning below the current `for_update_ts`.
    backend.tso_li.borrow_mut().push_back(150);
    backend
      .pessimistic_result_li
      .borrow_mut()
      .push_back(Err(KvError::Conflict));
    let mut txn =
      TiKvTxn::begin(backend.clone(), pessimistic_cfg(), TimeoutBudget::empty()).await?;
    txn.put(b"hot", b"1")?;
    txn.lock(&[b"hot".to_vec()], false).await?;
    assert_eq!(txn.state().for_update_ts(), 200);
    let req_li = backend.pessimistic_req_li.borrow();
    assert_eq!(req_li.len(), 2);
    assert_eq!(req_li[1].for_update_ts, 200);
    Ok::<(), Box<dyn Error>>(())
  })
}

struct RoutePd {
  transport: TiKvTransport,
  stop: Option<oneshot::OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
  boot_stop: oneshot::OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
}

impl RoutePd {
  async fn shutdown(mut self) {
    if let Some(stop) = self.stop.take() {
      let _ = stop.send(());
    }
    let _ = self.task.await;
    let _ = self.boot_stop.send(());
    let _ = self.boot_task.await;
  }
}

fn pd_peer() -> Peer {
  Peer {
    id: 1,
    store_id: 1,
    role: 0,
    is_witness: false,
  }
}

fn pd_region(id: u64) -> PdRegion {
  PdRegion {
    region: Some(Region {
      id,
      start_key: Vec::new(),
      end_key: Vec::new(),
      region_epoch: Some(RegionEpoch {
        conf_ver: 1,
        version: 1,
      }),
      peer_li: vec![pd_peer()],
      ..Region::default()
    }),
    leader: Some(pd_peer()),
    ..PdRegion::default()
  }
}

async fn spawn_route_pd(store_addr: String, region: PdRegion) -> Result<RoutePd, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let sock_addr = listener.local_addr()?;
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    let (stream, _) = match select(listener.accept(), &mut stop_rx).await {
      Either::Left(Ok(pair)) => pair,
      Either::Left(Err(err)) => return Err(err),
      Either::Right(_) => return Ok(()),
    };
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let mut query_head: Option<u32> = None;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      let header = Some(ok_header());

      if let Some(qreq) = decode_query_region(raw.as_slice()) {
        let resp = query_region_resp(&qreq, vec![region.clone()]);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
        continue;
      }
      if BatchScanRegionsRequest::decode(raw.as_slice()).is_ok_and(|scan| !scan.range_li.is_empty())
      {
        let resp = BatchScanRegionsResponse {
          header,
          region_li: vec![region.clone()],
        };
        send_unary(&mut srv, id, &resp).await?;
      } else if GetRegionRequest::decode(raw.as_slice()).is_ok_and(|req| !req.region_key.is_empty())
      {
        let resp = GetRegionResponse {
          header,
          region: region.region.clone(),
          leader: region.leader,
          ..GetRegionResponse::default()
        };
        send_unary(&mut srv, id, &resp).await?;
      } else if let Ok(req) = GetStoreRequest::decode(raw.as_slice()) {
        let resp = GetStoreResponse {
          header,
          store: Some(Store {
            id: req.store_id,
            address: store_addr.clone(),
            state: StoreState::Up as i32,
            ..Store::default()
          }),
        };
        send_unary(&mut srv, id, &resp).await?;
      }
    }
    Ok(())
  })
  .map_err(|_| "spawn route pd failed")?;
  let channel = GrpcChannel::connect("127.0.0.1", sock_addr.port(), H2Cfg::default()).await?;
  let pd = PdClient::with_channel(channel, 9, sock_addr.to_string());
  let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
  let transport = TiKvTransport::from_pd(Rc::new(pd), Rc::new(boot_ch), None);
  Ok(RoutePd {
    transport,
    stop: Some(stop_tx),
    task,
    boot_stop,
    boot_task,
  })
}

#[test]
fn pessimistic_lock_skips_check_txn_status_for_active_lock_and_resolves_expired() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(43).expect("valid keyspace id"), "ks_r18p2");
    let packed_key = codec.pack_key(b"hot");
    let check_status_cnt = Rc::new(Cell::new(0u32));
    let return_ttl = Rc::new(Cell::new(60_000u64));
    let locked_once = Rc::new(Cell::new(false));
    let store = spawn_batch_store(Rc::new({
      let packed_key = packed_key.clone();
      let check_status_cnt = Rc::clone(&check_status_cnt);
      let return_ttl = Rc::clone(&return_ttl);
      let locked_once = Rc::clone(&locked_once);
      move |_, req| {
        let packed_key = packed_key.clone();
        let check_status_cnt = Rc::clone(&check_status_cnt);
        let return_ttl = Rc::clone(&return_ttl);
        let locked_once = Rc::clone(&locked_once);
        Box::pin(async move {
          match req.cmd.as_ref() {
            Some(batch_req::Cmd::PessimisticLock(_)) => {
              let ttl = return_ttl.get();
              let should_lock = ttl > 0 || !locked_once.replace(true);
              if should_lock {
                let lock = LockInfo {
                  primary_lock: packed_key.clone(),
                  lock_version: 100 << TSO_LOGICAL_BIT,
                  key: packed_key,
                  lock_ttl: ttl,
                  lock_type: Op::PessimisticLock as i32,
                  ..LockInfo::default()
                };
                return BatchResp {
                  cmd: Some(batch_resp::Cmd::PessimisticLock(PessimisticLockResponse {
                    error_li: vec![KeyError {
                      locked: Some(Box::new(lock)),
                      ..KeyError::default()
                    }],
                    ..PessimisticLockResponse::default()
                  })),
                };
              }
              BatchResp {
                cmd: Some(batch_resp::Cmd::PessimisticLock(
                  PessimisticLockResponse::default(),
                )),
              }
            }
            Some(batch_req::Cmd::CheckTxnStatus(_)) => {
              check_status_cnt.set(check_status_cnt.get().saturating_add(1));
              BatchResp {
                cmd: Some(batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
                  action: Action::TtlExpirePessimisticRollback as i32,
                  ..CheckTxnStatusResponse::default()
                })),
              }
            }
            Some(batch_req::Cmd::ResolveLock(_)) => BatchResp {
              cmd: Some(batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())),
            },
            _ => ok_batch_resp(&req),
          }
        })
      }
    }))?;
    let pd = spawn_route_pd(store.addr.clone(), pd_region(401)).await?;
    let client = pd.transport.client_for(codec).with_retry_cfg(RetryCfg {
      base_delay: Duration::from_millis(1),
      max_delay: Duration::from_millis(5),
      max_attempt: 3,
      jitter_pct: 0,
    });
    let mut txn = TiKvTxn::begin_at(
      client,
      pessimistic_cfg(),
      TimeoutBudget::empty(),
      110 << TSO_LOGICAL_BIT,
    )
    .await?;
    txn.ensure_primary(b"hot");

    // 1. Active lock with remaining TTL returns `KeyLocked` directly without
    // triggering `CheckTxnStatus`.
    let active_res = txn.lock(&[b"hot".to_vec()], false).await;
    assert!(active_res.is_err());
    assert_eq!(check_status_cnt.get(), 0);

    // 2. Expired lock (`ttl == 0`) still enters lock resolution and succeeds.
    return_ttl.set(0);
    let mut expired_txn = TiKvTxn::begin_at(
      pd.transport.client_for(KeyspaceCodec::new(
        KeyspaceId::new(43).expect("valid keyspace id"),
        "ks_r18p2",
      )),
      pessimistic_cfg(),
      TimeoutBudget::empty(),
      111 << TSO_LOGICAL_BIT,
    )
    .await?;
    expired_txn.ensure_primary(b"hot");
    expired_txn.lock(&[b"hot".to_vec()], false).await?;
    assert!(check_status_cnt.get() >= 1);

    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
