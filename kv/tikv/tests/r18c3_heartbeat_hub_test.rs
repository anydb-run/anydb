#![recursion_limit = "256"]
//! Tests for r18c3: per-transport keyspace-isolated heartbeat hubs, clean
//! abort tokens, synchronous timer heap removal, bounded concurrent fan-out,
//! and starvation-free renewal scheduling.

#[path = "support/batch_h2.rs"]
pub mod batch_h2;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget, WindowCfg};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  PdClient, Route, ScanReq, TiKvTransport, TiKvTxn, TxnCfg, TxnHeartbeatHub,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_proto::{
  kvrpcpb::TxnHeartBeatResponse,
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetRegionRequest, GetRegionResponse,
    GetStoreRequest, GetStoreResponse, PdRegion,
  },
  tikvpb::{BatchResp, batch_req, batch_resp},
};
use batch_h2::spawn_batch_store;
use hio::{
  Either, IoResult, JoinHandle, MockRuntime, Runtime,
  chan::oneshot,
  select,
  sync::{AbortSource, Notify},
  tcp::listen,
  time::sleep,
  try_spawn_local,
};
use prost::Message;
use support::{
  H2Server, bootstrap_channel, decode_query_region, ok_header, query_region_resp, send_query_reply,
  send_unary,
};

type TestResult = Result<(), Box<dyn Error>>;
type SharedHub<B> = Rc<RefCell<Option<Rc<TxnHeartbeatHub<B>>>>>;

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

fn ttl_cfg(lock_ttl_ms: u64) -> TxnCfg {
  TxnCfg {
    lock_ttl_cap_ms: lock_ttl_ms,
    forbid_one_pc: true,
    forbid_async_commit: true,
    ..TxnCfg::new()
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

#[derive(Clone)]
struct HubMock {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  hub: SharedHub<HubMock>,
  slow_key: Vec<u8>,
  slow_entered: Rc<Notify>,
  slow_release: Rc<Notify>,
  slow_once: Rc<Cell<bool>>,
  fast_cnt: Rc<Cell<u64>>,
  long_cnt: Rc<Cell<u64>>,
  long_key: Vec<u8>,
}

impl HubMock {
  fn new(slow_key: &[u8], long_key: &[u8]) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("ks"), "r18c3"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      hub: Rc::new(RefCell::new(None)),
      slow_key: slow_key.to_vec(),
      slow_entered: Rc::new(Notify::new()),
      slow_release: Rc::new(Notify::new()),
      slow_once: Rc::new(Cell::new(false)),
      fast_cnt: Rc::new(Cell::new(0)),
      long_cnt: Rc::new(Cell::new(0)),
      long_key: long_key.to_vec(),
    }
  }
}

impl KvIdentity for HubMock {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }
  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for HubMock {
  async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
    Ok(PrewriteResp::default())
  }
  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }
  async fn rollback(&self, _req: RollbackReq) -> KvResult<()> {
    Ok(())
  }
  async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
    Ok(PessimisticResp::default())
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
  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    if !self.slow_key.is_empty() && req.primary == self.slow_key && !self.slow_once.replace(true) {
      self.slow_entered.notify_one();
      self.slow_release.notified().await;
      return Ok(req.ttl);
    }
    if !self.long_key.is_empty() && req.primary == self.long_key {
      self.long_cnt.set(self.long_cnt.get() + 1);
    } else {
      self.fast_cnt.set(self.fast_cnt.get() + 1);
    }
    Ok(req.ttl)
  }
  async fn flush(&self, _req: FlushReq) -> KvResult<()> {
    Ok(())
  }
  async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    unused()
  }
}

impl KvClient for HubMock {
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
    _budget: TimeoutBudget,
  ) -> KvResult<()> {
    unused()
  }
  async fn warm_suffix(
    &self,
    _lower: &[u8],
    _upper: &[u8],
    _max_region: usize,
    _budget: TimeoutBudget,
  ) -> KvResult<()> {
    unused()
  }
  fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
    Some(1)
  }
  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(1)
  }
  fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
    let existing = self.hub.borrow().as_ref().map(Rc::clone);
    if existing.is_some() {
      return existing;
    }
    let hub = TxnHeartbeatHub::spawn(self.clone());
    *self.hub.borrow_mut() = Some(Rc::clone(&hub));
    Some(hub)
  }
}

#[test]
fn r18c3_transport_keyspace_isolation_and_clean_abort() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let sys_ks = KeyspaceCodec::new(KeyspaceId::new(10).expect("sys"), "_sys");
    let pg_ks = KeyspaceCodec::new(KeyspaceId::new(20).expect("pg"), "_pg");
    let sys_primary_li = Rc::new(RefCell::new(Vec::<Vec<u8>>::new()));
    let pg_primary_li = Rc::new(RefCell::new(Vec::<Vec<u8>>::new()));
    let sys_prefix = sys_ks.prefix().to_vec();
    let pg_prefix = pg_ks.prefix().to_vec();

    let store = spawn_batch_store(Rc::new({
      let sys_primary_li = Rc::clone(&sys_primary_li);
      let pg_primary_li = Rc::clone(&pg_primary_li);
      let sys_prefix = sys_prefix.clone();
      let pg_prefix = pg_prefix.clone();
      move |_, req| {
        let sys_primary_li = Rc::clone(&sys_primary_li);
        let pg_primary_li = Rc::clone(&pg_primary_li);
        let sys_prefix = sys_prefix.clone();
        let pg_prefix = pg_prefix.clone();
        Box::pin(async move {
          if let Some(batch_req::Cmd::TxnHeartBeat(hb)) = req.cmd.as_ref() {
            if hb.primary_lock.starts_with(&sys_prefix) {
              sys_primary_li.borrow_mut().push(hb.primary_lock.clone());
            } else if hb.primary_lock.starts_with(&pg_prefix) {
              pg_primary_li.borrow_mut().push(hb.primary_lock.clone());
            }
            return BatchResp {
              cmd: Some(batch_resp::Cmd::TxnHeartBeat(TxnHeartBeatResponse {
                lock_ttl: hb.advise_lock_ttl,
                ..TxnHeartBeatResponse::default()
              })),
            };
          }
          batch_h2::ok_batch_resp(&req)
        })
      }
    }))?;

    let pd = spawn_route_pd(store.addr.clone(), pd_region(1)).await?;
    let transport = pd.transport.clone();

    // First client on _sys carries a statement AbortToken that cancels immediately.
    let short_sys_abort = AbortSource::new();
    let short_sys_client = transport
      .client_for(sys_ks.clone())
      .with_abort(Some(short_sys_abort.token()));
    let mut short_sys_txn =
      TiKvTxn::begin_at(short_sys_client, ttl_cfg(30), TimeoutBudget::empty(), 101).await?;
    short_sys_txn.ensure_primary(b"sys_short");
    short_sys_abort.abort();
    short_sys_txn.rollback().await?;

    // Long _sys and _pg transactions alternating with cancelled short _pg txns
    // must keep renewing with their exact respective keyspace prefixes.
    let long_sys_client = transport.client_for(sys_ks.clone());
    let mut long_sys_txn =
      TiKvTxn::begin_at(long_sys_client, ttl_cfg(30), TimeoutBudget::empty(), 102).await?;
    long_sys_txn.ensure_primary(b"sys_long");
    long_sys_txn.put(b"sys_long", b"v")?;
    long_sys_txn.flush_chunk().await?;

    let short_pg_abort = AbortSource::new();
    let short_pg_client = transport
      .client_for(pg_ks.clone())
      .with_abort(Some(short_pg_abort.token()));
    let mut short_pg_txn =
      TiKvTxn::begin_at(short_pg_client, ttl_cfg(30), TimeoutBudget::empty(), 201).await?;
    short_pg_txn.ensure_primary(b"pg_short");
    short_pg_abort.abort();
    short_pg_txn.rollback().await?;

    let long_pg_client = transport.client_for(pg_ks.clone());
    let mut long_pg_txn =
      TiKvTxn::begin_at(long_pg_client, ttl_cfg(30), TimeoutBudget::empty(), 202).await?;
    long_pg_txn.ensure_primary(b"pg_long");
    long_pg_txn.put(b"pg_long", b"v")?;
    long_pg_txn.flush_chunk().await?;

    assert_eq!(
      transport.heartbeat_hub_cnt(),
      2,
      "transport must isolate heartbeat hubs by keyspace id"
    );

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
      let sys_seen = sys_primary_li.borrow().len();
      let pg_seen = pg_primary_li.borrow().len();
      if (sys_seen >= 2 && pg_seen >= 2) || Instant::now() >= deadline {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }

    assert!(
      sys_primary_li.borrow().len() >= 2,
      "long _sys txn must keep renewing after short _sys cancel"
    );
    assert!(
      pg_primary_li.borrow().len() >= 2,
      "long _pg txn must keep renewing with _pg prefix after _sys/_pg cancels"
    );
    assert!(
      sys_primary_li
        .borrow()
        .iter()
        .all(|k| k == &sys_ks.pack_key(b"sys_long"))
    );
    assert!(
      pg_primary_li
        .borrow()
        .iter()
        .all(|k| k == &pg_ks.pack_key(b"pg_long"))
    );

    long_sys_txn.rollback().await?;
    long_pg_txn.rollback().await?;
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn r18c3_hundred_thousand_short_txns_heap_zero() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = HubMock::new(b"", b"");
    for start_ts in 1..=100_000_u64 {
      let mut txn = TiKvTxn::begin_at(
        backend.clone(),
        ttl_cfg(30_000),
        TimeoutBudget::empty(),
        start_ts,
      )
      .await?;
      txn.ensure_primary(b"k");
      txn.rollback().await?;
    }
    let hub = backend.heartbeat_hub().expect("hub");
    assert_eq!(hub.len(), 0, "registry must be empty after short txns");
    assert_eq!(
      hub.pending_len(),
      0,
      "timer heap must be zero after 100k short txn register/unregister pairs"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r18c3_concurrent_heartbeat_no_hol_blocking() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = HubMock::new(b"slow", b"");
    let mut slow_txn =
      TiKvTxn::begin_at(backend.clone(), ttl_cfg(30), TimeoutBudget::empty(), 1).await?;
    slow_txn.ensure_primary(b"slow");
    slow_txn.lock(&[b"slow".to_vec()], true).await?;

    // Wait until the slow heartbeat RPC is actively blocked in flight.
    backend.slow_entered.notified().await;

    let mut fast_txn =
      TiKvTxn::begin_at(backend.clone(), ttl_cfg(30), TimeoutBudget::empty(), 2).await?;
    fast_txn.ensure_primary(b"fast");
    fast_txn.lock(&[b"fast".to_vec()], true).await?;

    for _ in 0..8 {
      sleep(Duration::from_millis(12)).await;
      if backend.fast_cnt.get() >= 3 {
        break;
      }
    }
    assert!(
      backend.fast_cnt.get() >= 3,
      "fast txn must renew concurrently while slow region heartbeat is blocked, saw {}",
      backend.fast_cnt.get()
    );

    backend.slow_release.notify_one();
    slow_txn.rollback().await?;
    fast_txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r18c3_notify_churn_does_not_starve_due_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = HubMock::new(b"", b"long");
    let mut long_txn =
      TiKvTxn::begin_at(backend.clone(), ttl_cfg(30), TimeoutBudget::empty(), 1).await?;
    long_txn.ensure_primary(b"long");
    long_txn.lock(&[b"long".to_vec()], true).await?;

    let stop = Rc::new(Cell::new(false));
    let churn_backend = backend.clone();
    let churn_stop = Rc::clone(&stop);
    let churn_task = try_spawn_local(async move {
      let mut ts = 1_000_u64;
      while !churn_stop.get() {
        let short_txn = TiKvTxn::begin_at(
          churn_backend.clone(),
          ttl_cfg(30_000),
          TimeoutBudget::empty(),
          ts,
        )
        .await;
        if let Ok(mut txn) = short_txn {
          txn.ensure_primary(b"short");
          let _ = txn.lock(&[b"short".to_vec()], true).await;
          let _ = txn.rollback().await;
        }
        ts = ts.wrapping_add(1);
        sleep(Duration::from_millis(1)).await;
      }
    })
    .map_err(|_| KvError::RegionError("spawn churn"))?;

    for _ in 0..10 {
      sleep(Duration::from_millis(12)).await;
      if backend.long_cnt.get() >= 3 {
        break;
      }
    }
    stop.set(true);
    let _ = churn_task.await;
    assert!(
      backend.long_cnt.get() >= 3,
      "long lease must not be starved by register/unregister notify churn, saw {}",
      backend.long_cnt.get()
    );
    long_txn.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
