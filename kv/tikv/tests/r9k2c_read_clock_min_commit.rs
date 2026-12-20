//! Read-path lock resolution needs a fresh physical clock and must bypass
//! `MinCommitTsPushed` locks without waiting.
//!
//! A long snapshot read compares lock expiry against the current physical
//! timestamp, not its frozen snapshot timestamp. When TiKV pushes a primary
//! lock's `min_commit_ts` past the reader's snapshot, the lock cannot block the
//! read and must be skipped immediately with a bypass hint.

use hio::{MockRuntime, Runtime};
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TSO_LOGICAL_BIT, TimeoutBudget, WindowCfg};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  LockResolver, LockedKey, PdClient, ReadMode, ResolveOutcome, RetryCfg, Route, ScanReq,
  TiKvClient, TiKvTransport,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_proto::{
  kvrpcpb::{Action, CheckTxnStatusResponse, GetResponse, KeyError, LockInfo, ResolveLockResponse},
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp, batch_req, batch_resp,
  },
};
use hio::{Either, IoResult, JoinHandle, chan::oneshot, select, tcp::listen};
use prost::Message;
use support::{
  H2Server, bootstrap_channel, seed_region_cache, send_unary, store_resp,
  tso::{decode_tso, tso_resp},
};

type TestResult = Result<(), Box<dyn error::Error>>;

const LOCK_TS: u64 = 5_000 << TSO_LOGICAL_BIT;
const READ_TS: u64 = 5_001 << TSO_LOGICAL_BIT;
const PUSHED_TS: u64 = 5_002 << TSO_LOGICAL_BIT;
const FRESH_MS: i64 = 9_000;
const FRESH_TS: u64 = (FRESH_MS as u64) << TSO_LOGICAL_BIT | 1;
const TTL_MS: u64 = 1_000_000;

/// Backend recording primary probes, TSO calls and resolve requests.
#[derive(Clone)]
struct ScriptedBackend {
  keyspace: KeyspaceCodec,
  window: Rc<AdaptiveWindow>,
  tso_cnt: Rc<Cell<usize>>,
  tso_ts: Rc<Cell<u64>>,
  action: Rc<Cell<i32>>,
  reply_min_commit: Rc<Cell<u64>>,
  check_req_li: Rc<RefCell<Vec<CheckTxnStatusReq>>>,
  resolve_req_li: Rc<RefCell<Vec<ResolveLockReq>>>,
}

impl ScriptedBackend {
  fn new(action: Action, reply_min_commit: u64) -> Self {
    Self {
      keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r9k2c"),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      tso_cnt: Rc::new(Cell::new(0)),
      tso_ts: Rc::new(Cell::new(FRESH_TS)),
      action: Rc::new(Cell::new(action as i32)),
      reply_min_commit: Rc::new(Cell::new(reply_min_commit)),
      check_req_li: Rc::new(RefCell::new(Vec::new())),
      resolve_req_li: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

fn unused<T>() -> KvResult<T> {
  Err(KvError::Coprocessor("unused backend entry"))
}

impl KvIdentity for ScriptedBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    1
  }
}

impl KvTxnRpc for ScriptedBackend {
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

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.check_req_li.borrow_mut().push(req);
    let action = self.action.get();
    let lock = match Action::try_from(action) {
      Ok(Action::MinCommitTsPushed) => Some(locked_key(self.reply_min_commit.get(), false)),
      _ => None,
    };
    Ok(CheckTxnStatusResp {
      lock_ttl: TTL_MS,
      commit_ts: 0,
      action,
      lock,
    })
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.resolve_req_li.borrow_mut().push(req);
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

impl KvClient for ScriptedBackend {
  async fn tso(&self) -> KvResult<u64> {
    self.tso_cnt.set(self.tso_cnt.get().saturating_add(1));
    Ok(self.tso_ts.get())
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
    Some(1)
  }

  async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
    Ok(1)
  }
}

fn locked_key(min_commit_ts: u64, use_async_commit: bool) -> LockedKey {
  LockedKey {
    key: b"p".to_vec(),
    lock_ts: LOCK_TS,
    primary: b"p".to_vec(),
    ttl: TTL_MS,
    lock_type: 0,
    min_commit_ts,
    use_async_commit,
    secondary_li: Vec::new(),
    txn_size: 1,
    for_update_ts: 0,
    shared_lock_li: Vec::new(),
  }
}

fn lock_info(key: Vec<u8>, min_commit_ts: u64) -> LockInfo {
  LockInfo {
    primary_lock: key.clone(),
    lock_version: LOCK_TS,
    key,
    lock_ttl: TTL_MS,
    txn_size: 1,
    lock_type: 0,
    lock_for_update_ts: 0,
    use_async_commit: false,
    min_commit_ts,
    secondary_li: Vec::new(),
    duration_to_last_update_ms: 0,
    shared_lock_li: Vec::new(),
    is_txn_file: false,
  }
}

#[test]
fn r9k2c_read_resolver_uses_fresh_tso_for_expired_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ScriptedBackend::new(Action::TtlExpireRollback, 0);
    let resolver = LockResolver::new(backend.clone());
    let outcome = resolver
      .resolve_at(
        &locked_key(0, false),
        READ_TS,
        TimeoutBudget::empty(),
        Instant::now(),
        None,
      )
      .await?;
    assert_eq!(outcome, ResolveOutcome::RolledBack);
    assert_eq!(
      backend.tso_cnt.get(),
      1,
      "read resolution must ask PD for TSO"
    );
    let checks = backend.check_req_li.borrow();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].caller_start_ts, READ_TS);
    assert_eq!(checks[0].current_ts, FRESH_TS);
    assert_ne!(
      checks[0].current_ts, READ_TS,
      "expiry must use a fresh physical clock, not the frozen snapshot timestamp"
    );
    let resolves = backend.resolve_req_li.borrow();
    assert_eq!(resolves.len(), 1);
    assert_eq!(resolves[0].start_ts, LOCK_TS);
    assert_eq!(resolves[0].commit_ts, 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn r9k2c_min_commit_ts_pushed_bypasses_without_waiting() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = ScriptedBackend::new(Action::MinCommitTsPushed, PUSHED_TS);
    let resolver = LockResolver::new(backend.clone());
    let deadline = Instant::now() + Duration::from_secs(5);
    let start = Instant::now();
    let outcome = resolver
      .resolve_at(
        &locked_key(0, false),
        READ_TS,
        TimeoutBudget::new(None, None, Some(deadline)),
        Instant::now(),
        None,
      )
      .await?;
    assert_eq!(outcome, ResolveOutcome::Committed(PUSHED_TS));
    assert!(
      start.elapsed() < Duration::from_millis(200),
      "MinCommitTsPushed must bypass the lock without sleeping"
    );
    assert!(backend.resolve_req_li.borrow().is_empty());
    let checks = backend.check_req_li.borrow();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].caller_start_ts, READ_TS);
    assert_eq!(checks[0].current_ts, FRESH_TS);
    {
      let cache = resolver.cache().borrow();
      assert!(cache.bypass_start_li(READ_TS).contains(&LOCK_TS));
      assert_eq!(cache.get(LOCK_TS), None);
    }
    assert_eq!(resolver.status_cache().borrow().get(LOCK_TS), None);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Scripted PD peer serving `GetStore` and a persistent TSO stream.
struct MockPd {
  pd: Rc<PdClient>,
  tso_cnt: Rc<Cell<usize>>,
  stop_tx: Option<oneshot::OneshotTx<()>>,
  task: Option<JoinHandle<IoResult<()>>>,
}

impl MockPd {
  async fn shutdown(mut self) {
    if let Some(tx) = self.stop_tx.take() {
      let _ = tx.send(());
    }
    if let Some(task) = self.task.take() {
      let _ = task.await;
    }
  }
}

async fn spawn_pd(store_addr: String, phys_ms: i64) -> Result<MockPd, Box<dyn error::Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
  let tso_cnt = Rc::new(Cell::new(0_usize));
  let tso_cnt_srv = Rc::clone(&tso_cnt);
  let task = hio::try_spawn_local(async move {
    let stream = match select(listener.accept(), &mut stop_rx).await {
      Either::Left(Ok((stream, _))) => stream,
      Either::Left(Err(err)) => return Err(err),
      Either::Right(_) => return Ok(()),
    };
    stream.set_nodelay(true)?;
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let mut store_done = false;
    let mut tso_head = false;
    let mut logical = 0_i64;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      if !store_done {
        let resp = store_resp(&store_addr);
        send_unary(&mut srv, id, &resp).await?;
        store_done = true;
      } else {
        let req = decode_tso(&raw)?;
        if !tso_head {
          srv.send_head(id, false).await?;
          tso_head = true;
        }
        logical = logical.saturating_add(i64::from(req.count));
        tso_cnt_srv.set(tso_cnt_srv.get().saturating_add(1));
        srv
          .send_msg(id, &tso_resp(req.count, phys_ms, logical))
          .await?;
      }
    }
    Ok::<(), hio::IoError>(())
  })?;
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
  let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));
  Ok(MockPd {
    pd,
    tso_cnt,
    stop_tx: Some(stop_tx),
    task: Some(task),
  })
}

type BatchHandler = Rc<dyn Fn(BatchReq) -> BatchResp>;

/// Minimal multiplexed store serving sequential `BatchCommands` requests.
struct MockStore {
  addr: String,
  stop_tx: Option<oneshot::OneshotTx<()>>,
  task: Option<JoinHandle<IoResult<()>>>,
}

impl MockStore {
  async fn shutdown(mut self) {
    if let Some(tx) = self.stop_tx.take() {
      let _ = tx.send(());
    }
    if let Some(task) = self.task.take() {
      let _ = task.await;
    }
  }
}

fn spawn_store(handler: BatchHandler) -> Result<MockStore, Box<dyn error::Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?.to_string();
  let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
  let task = hio::try_spawn_local(async move {
    let stream = match select(listener.accept(), &mut stop_rx).await {
      Either::Left(Ok((stream, _))) => stream,
      Either::Left(Err(err)) => return Err(err),
      Either::Right(_) => return Ok(()),
    };
    stream.set_nodelay(true)?;
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let mut head_sent = false;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      let Ok(batch) = BatchCommandsRequest::decode(raw.as_slice()) else {
        continue;
      };
      if !head_sent {
        srv.send_head(id, false).await?;
        head_sent = true;
      }
      let response_li = batch.request_li.into_iter().map(&*handler).collect();
      let resp = BatchCommandsResponse {
        response_li,
        request_id_li: batch.request_id_li,
        ..BatchCommandsResponse::default()
      };
      srv.send_msg(id, &resp).await?;
    }
    Ok::<(), hio::IoError>(())
  })?;
  Ok(MockStore {
    addr,
    stop_tx: Some(stop_tx),
    task: Some(task),
  })
}

struct TestClient {
  client: TiKvClient,
  store: MockStore,
  pd: MockPd,
  boot_stop: oneshot::OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
}

impl TestClient {
  async fn start(handler: BatchHandler, key: &[u8]) -> Result<Self, Box<dyn error::Error>> {
    let store = spawn_store(handler)?;
    let pd = spawn_pd(store.addr.clone(), FRESH_MS).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let codec = KeyspaceCodec::new(KeyspaceId::new(9).expect("keyspace"), "r9k2c");
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(RetryCfg {
        base_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(4),
        max_attempt: 2,
        jitter_pct: 0,
      });
    seed_region_cache(&mut client.cache().borrow_mut(), &codec, &[key.to_vec()], 1);
    Ok(Self {
      client,
      store,
      pd,
      boot_stop,
      boot_task,
    })
  }

  async fn shutdown(self) {
    let _ = self.boot_stop.send(());
    let _ = self.boot_task.await;
    self.pd.shutdown().await;
    self.store.shutdown().await;
  }
}

fn get_req(key: &[u8], budget: TimeoutBudget) -> GetReq {
  GetReq {
    key_li: vec![key.to_vec()],
    ts: READ_TS,
    mode: ReadMode::Leader,
    budget,
    now: Instant::now(),
    request_source: None,
  }
}

#[test]
fn r9k2c_real_read_clears_expired_lock_with_fresh_clock() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key = b"r9k2c-key".to_vec();
    let phys_key = {
      let codec = KeyspaceCodec::new(KeyspaceId::new(9).expect("keyspace"), "r9k2c");
      codec.pack_key(&key)
    };
    let get_cnt = Rc::new(Cell::new(0_usize));
    let check_req_li = Rc::new(RefCell::new(Vec::new()));
    let resolve_req_li = Rc::new(RefCell::new(Vec::new()));
    let handler: BatchHandler = {
      let get_cnt = Rc::clone(&get_cnt);
      let check_req_li = Rc::clone(&check_req_li);
      let resolve_req_li = Rc::clone(&resolve_req_li);
      let phys_key = phys_key.clone();
      Rc::new(move |req| {
        let cmd = match req.cmd {
          Some(batch_req::Cmd::Get(_)) => {
            let round = get_cnt.get();
            get_cnt.set(round.saturating_add(1));
            if round == 0 {
              batch_resp::Cmd::Get(GetResponse {
                error: Some(Box::new(KeyError {
                  locked: Some(Box::new(lock_info(phys_key.clone(), 0))),
                  ..KeyError::default()
                })),
                ..GetResponse::default()
              })
            } else {
              batch_resp::Cmd::Get(GetResponse {
                value: b"value".to_vec(),
                ..GetResponse::default()
              })
            }
          }
          Some(batch_req::Cmd::CheckTxnStatus(call)) => {
            check_req_li
              .borrow_mut()
              .push((call.lock_ts, call.caller_start_ts, call.current_ts));
            batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
              action: Action::TtlExpireRollback as i32,
              ..CheckTxnStatusResponse::default()
            })
          }
          Some(batch_req::Cmd::ResolveLock(call)) => {
            resolve_req_li
              .borrow_mut()
              .push((call.start_version, call.commit_version));
            batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())
          }
          _ => batch_resp::Cmd::Empty(Default::default()),
        };
        BatchResp { cmd: Some(cmd) }
      })
    };
    let test = TestClient::start(handler, &key).await?;
    let value = test
      .client
      .get(get_req(&key, TimeoutBudget::empty()))
      .await?;
    assert_eq!(value, vec![Some(b"value".to_vec())]);
    assert_eq!(get_cnt.get(), 2, "read must retry after resolving the lock");
    assert_eq!(
      test.pd.tso_cnt.get(),
      1,
      "read resolution must fetch a fresh TSO"
    );
    {
      let checks = check_req_li.borrow();
      assert_eq!(checks.len(), 1);
      assert_eq!(checks[0].0, LOCK_TS);
      assert_eq!(
        checks[0].1, READ_TS,
        "the true read timestamp must reach CheckTxnStatus as caller_start_ts"
      );
      assert_eq!(
        checks[0].2, FRESH_TS,
        "CheckTxnStatus current_ts must be a fresh TSO, not the frozen read timestamp"
      );
      let resolves = resolve_req_li.borrow();
      assert_eq!(resolves.len(), 1);
      assert_eq!(resolves[0], (LOCK_TS, 0));
    }
    test.shutdown().await;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k2c_real_read_bypasses_min_commit_ts_pushed_without_waiting() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key = b"r9k2c-key".to_vec();
    let phys_key = {
      let codec = KeyspaceCodec::new(KeyspaceId::new(9).expect("keyspace"), "r9k2c");
      codec.pack_key(&key)
    };
    let get_log = Rc::new(RefCell::new(Vec::new()));
    let check_req_li = Rc::new(RefCell::new(Vec::new()));
    let resolve_cnt = Rc::new(Cell::new(0_usize));
    let handler: BatchHandler = {
      let get_log = Rc::clone(&get_log);
      let check_req_li = Rc::clone(&check_req_li);
      let resolve_cnt = Rc::clone(&resolve_cnt);
      let phys_key = phys_key.clone();
      Rc::new(move |req| {
        let cmd = match req.cmd {
          Some(batch_req::Cmd::Get(call)) => {
            let resolved = call
              .context
              .as_ref()
              .map_or_else(Vec::new, |ctx| ctx.resolved_lock_li.clone());
            get_log.borrow_mut().push((call.version, resolved));
            if get_log.borrow().len() == 1 {
              batch_resp::Cmd::Get(GetResponse {
                error: Some(Box::new(KeyError {
                  locked: Some(Box::new(lock_info(phys_key.clone(), 0))),
                  ..KeyError::default()
                })),
                ..GetResponse::default()
              })
            } else {
              batch_resp::Cmd::Get(GetResponse {
                value: b"value".to_vec(),
                ..GetResponse::default()
              })
            }
          }
          Some(batch_req::Cmd::CheckTxnStatus(call)) => {
            check_req_li
              .borrow_mut()
              .push((call.lock_ts, call.caller_start_ts, call.current_ts));
            batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
              lock_ttl: TTL_MS,
              action: Action::MinCommitTsPushed as i32,
              lock_info: Some(lock_info(phys_key.clone(), PUSHED_TS)),
              ..CheckTxnStatusResponse::default()
            })
          }
          Some(batch_req::Cmd::ResolveLock(_)) => {
            resolve_cnt.set(resolve_cnt.get().saturating_add(1));
            batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())
          }
          _ => batch_resp::Cmd::Empty(Default::default()),
        };
        BatchResp { cmd: Some(cmd) }
      })
    };
    let test = TestClient::start(handler, &key).await?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(2)), None, None);
    let start = Instant::now();
    let value = test.client.get(get_req(&key, budget)).await?;
    assert_eq!(value, vec![Some(b"value".to_vec())]);
    assert!(
      start.elapsed() < Duration::from_millis(200),
      "MinCommitTsPushed must bypass the lock without sleeping or retrying"
    );
    assert_eq!(
      resolve_cnt.get(),
      0,
      "bypassed lock must not issue ResolveLock"
    );
    assert_eq!(test.pd.tso_cnt.get(), 1);
    {
      let checks = check_req_li.borrow();
      assert_eq!(checks.len(), 1);
      assert_eq!(checks[0].0, LOCK_TS);
      assert_eq!(checks[0].1, READ_TS);
      assert_eq!(checks[0].2, FRESH_TS);
      let log = get_log.borrow();
      assert_eq!(log.len(), 2);
      assert_eq!(log[0].0, READ_TS);
      assert!(log[0].1.is_empty());
      assert!(
        log[1].1.contains(&LOCK_TS),
        "the retried read must carry the bypassed lock as a resolved-lock hint"
      );
    }
    test.shutdown().await;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k2c_normal_read_path_has_no_regression() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key = b"r9k2c-key".to_vec();
    let get_log = Rc::new(RefCell::new(Vec::new()));
    let check_cnt = Rc::new(Cell::new(0_usize));
    let handler: BatchHandler = {
      let get_log = Rc::clone(&get_log);
      let check_cnt = Rc::clone(&check_cnt);
      Rc::new(move |req| {
        let cmd = match req.cmd {
          Some(batch_req::Cmd::Get(call)) => {
            get_log.borrow_mut().push(call.version);
            batch_resp::Cmd::Get(GetResponse {
              value: b"value".to_vec(),
              ..GetResponse::default()
            })
          }
          Some(batch_req::Cmd::CheckTxnStatus(_)) => {
            check_cnt.set(check_cnt.get().saturating_add(1));
            batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse::default())
          }
          _ => batch_resp::Cmd::Empty(Default::default()),
        };
        BatchResp { cmd: Some(cmd) }
      })
    };
    let test = TestClient::start(handler, &key).await?;
    let value = test
      .client
      .get(get_req(&key, TimeoutBudget::empty()))
      .await?;
    assert_eq!(value, vec![Some(b"value".to_vec())]);
    assert_eq!(*get_log.borrow(), vec![READ_TS]);
    assert_eq!(test.pd.tso_cnt.get(), 0, "an uncontended read needs no TSO");
    assert_eq!(check_cnt.get(), 0);
    test.shutdown().await;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
