//! H2Server fault-injection tests for `retry_mode` refresh-backoff convergence,
//! cooperative cancellation, budget exhaustion, and `TxnResultUndetermined` safety.

pub mod support;

use core::{future::Future, pin::Pin};
use std::{
  cell::{Cell, RefCell},
  error::Error,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, KeyspaceId, TimeoutBudget, TimeoutKind};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  KeyspaceCodec, KvError, LocalRegionCache, MutationEntry, PdClient, RegionMeta, RetryCfg,
  TiKvClient, TiKvTransport, TxnCfg,
  rpc::{CommitReq, FlushReq, KvTxnRpc, PessimisticReq, PrewriteReq},
};
use anydb_kv_proto::{
  errorpb::{Error as RegionError, NotLeader, RegionNotFound, UndeterminedResult},
  kvrpcpb::{
    CheckTxnStatusResponse, CommitResponse, FlushResponse, GetResponse, PessimisticLockResponse,
    PrewriteResponse,
  },
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetStoreRequest, GetStoreResponse, PdRegion,
    ResponseHeader,
  },
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp, batch_req, batch_resp,
  },
};
use anydb_tuple::encode_memcmp;
use hio::{
  Either, IoError, IoResult, JoinHandle, Runtime,
  chan::oneshot::{self, OneshotTx},
  select,
  sync::AbortSource,
  tcp::listen,
  time::sleep,
  try_spawn_local,
};
use ihash::{HashSet, HashSetExt};
use prost::Message;
use support::{H2Server, bootstrap_channel, send_unary};

type BoxedPdFut = Pin<Box<dyn Future<Output = Vec<PdRegion>>>>;
type PdScanHandler = Rc<dyn Fn(usize, BatchScanRegionsRequest) -> BoxedPdFut>;
type BoxedRespFut = Pin<Box<dyn Future<Output = BatchResp>>>;
type StoreHandler = Rc<dyn Fn(u64, BatchReq) -> BoxedRespFut>;
type TestResult = Result<(), Box<dyn Error>>;

const CLUSTER_ID: u64 = 9;

fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(8).expect("valid keyspace"), "ks_r7k5_u")
}

fn fast_retry_cfg(max_attempt: u32) -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(2),
    max_delay: Duration::from_millis(8),
    max_attempt,
    jitter_pct: 0,
  }
}

fn encode_phys(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  encode_memcmp(raw, &mut out);
  out
}

fn make_pd_region(
  id: u64,
  start_phys: &[u8],
  end_phys: &[u8],
  version: u64,
  has_leader: bool,
) -> PdRegion {
  let start_key = if start_phys.is_empty() {
    Vec::new()
  } else {
    encode_phys(start_phys)
  };
  let end_key = if end_phys.is_empty() {
    Vec::new()
  } else {
    encode_phys(end_phys)
  };
  let voter = Peer {
    id: 1,
    store_id: 1,
    role: 0,
    is_witness: false,
  };
  PdRegion {
    region: Some(Region {
      id,
      start_key,
      end_key,
      region_epoch: Some(RegionEpoch {
        conf_ver: 1,
        version,
      }),
      peer_li: vec![voter],
      ..Default::default()
    }),
    leader: has_leader.then_some(voter),
    ..Default::default()
  }
}

fn ok_batch_resp(req: &BatchReq) -> BatchResp {
  let cmd = match req.cmd.as_ref() {
    Some(batch_req::Cmd::Prewrite(_)) => batch_resp::Cmd::Prewrite(PrewriteResponse::default()),
    Some(batch_req::Cmd::Commit(_)) => batch_resp::Cmd::Commit(CommitResponse::default()),
    _ => batch_resp::Cmd::Empty(Default::default()),
  };
  BatchResp { cmd: Some(cmd) }
}

fn seed_region_cache(
  cache: &mut LocalRegionCache,
  codec: &KeyspaceCodec,
  key_li: &[Vec<u8>],
  store_id: u64,
) {
  for (idx, logical_key) in key_li.iter().enumerate() {
    let region_id = u64::try_from(idx + 1).unwrap_or(1);
    let start_key = if idx == 0 {
      Vec::new()
    } else {
      codec.pack_key(logical_key)
    };
    let end_key = match key_li.get(idx + 1) {
      Some(next) => codec.pack_key(next),
      None => Vec::new(),
    };
    let peer = Peer {
      id: store_id,
      store_id,
      role: 0,
      is_witness: false,
    };
    let region = Region {
      id: region_id,
      start_key,
      end_key,
      region_epoch: Some(RegionEpoch {
        conf_ver: 1,
        version: 1,
      }),
      peer_li: vec![peer],
      ..Default::default()
    };
    cache.insert(RegionMeta::from_pd(&region, Some(&peer)));
  }
}

struct MockStore {
  addr: String,
  stop_tx: Option<OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
}

impl MockStore {
  async fn shutdown(mut self) {
    if let Some(tx) = self.stop_tx.take() {
      let _ = tx.send(());
    }
    let _ = self.task.await;
  }
}

fn spawn_batch_store(handler: StoreHandler) -> Result<MockStore, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?.to_string();
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    loop {
      let stream = match select(listener.accept(), &mut stop_rx).await {
        Either::Left(Ok((stream, _))) => stream,
        Either::Left(Err(err)) => return Err(err),
        Either::Right(_) => return Ok(()),
      };
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut started: HashSet<u32> = HashSet::new();
      loop {
        let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
          Either::Left(Ok(pair)) => pair,
          Either::Left(Err(_)) => break,
          Either::Right(_) => return Ok(()),
        };
        if started.insert(id) {
          srv.send_head(id, false).await?;
        }
        let Ok(batch_req) = BatchCommandsRequest::decode(raw.as_slice()) else {
          continue;
        };
        for (req, req_id) in batch_req
          .request_li
          .into_iter()
          .zip(batch_req.request_id_li)
        {
          let resp = handler(req_id, req).await;
          srv
            .send_msg(
              id,
              &BatchCommandsResponse {
                response_li: vec![resp],
                request_id_li: vec![req_id],
                health_feedback: None,
                ..BatchCommandsResponse::default()
              },
            )
            .await?;
        }
      }
    }
  })?;
  Ok(MockStore {
    addr,
    stop_tx: Some(stop_tx),
    task,
  })
}

struct ScriptedPd {
  pd: Rc<PdClient>,
  scan_cnt: Rc<Cell<usize>>,
  stop_tx: Option<OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
}

impl ScriptedPd {
  async fn shutdown(mut self) {
    if let Some(tx) = self.stop_tx.take() {
      let _ = tx.send(());
    }
    let _ = self.task.await;
  }
}

async fn spawn_scripted_pd(
  store_addr: String,
  handler: PdScanHandler,
) -> Result<ScriptedPd, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let sock_addr = listener.local_addr()?;
  let scan_cnt = Rc::new(Cell::new(0_usize));
  let scan_ref = Rc::clone(&scan_cnt);
  let (stop_tx, stop_rx) = oneshot::channel::<()>();

  let task = try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    let stream = match select(listener.accept(), &mut stop_rx).await {
      Either::Left(Ok((stream, _))) => stream,
      Either::Left(Err(err)) => return Err(err),
      Either::Right(_) => return Ok(()),
    };
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      let header = Some(ResponseHeader {
        cluster_id: CLUSTER_ID,
        error: None,
      });
      if let Ok(scan) = BatchScanRegionsRequest::decode(raw.as_slice())
        && !scan.range_li.is_empty()
      {
        let seq = scan_ref.get().saturating_add(1);
        scan_ref.set(seq);
        let region_li = handler(seq, scan).await;
        let resp = BatchScanRegionsResponse { header, region_li };
        send_unary(&mut srv, id, &resp).await?;
      } else {
        let req = GetStoreRequest::decode(raw.as_slice())
          .map_err(|_| IoError::new(hio_trait::ErrorKind::InvalidData))?;
        let resp = GetStoreResponse {
          header,
          store: Some(Store {
            id: req.store_id,
            address: store_addr.clone(),
            state: StoreState::Up as i32,
            ..Default::default()
          }),
        };
        send_unary(&mut srv, id, &resp).await?;
      }
    }
    Ok(())
  })?;

  let channel = GrpcChannel::connect("127.0.0.1", sock_addr.port(), H2Cfg::default()).await?;
  let pd = Rc::new(PdClient::with_channel(
    channel,
    CLUSTER_ID,
    sock_addr.to_string(),
  ));
  Ok(ScriptedPd {
    pd,
    scan_cnt,
    stop_tx: Some(stop_tx),
    task,
  })
}

fn region_not_found_err(region_id: u64) -> Option<Box<RegionError>> {
  Some(Box::new(RegionError {
    region_not_found: Some(Box::new(RegionNotFound { region_id })),
    ..RegionError::default()
  }))
}

fn undetermined_err() -> Option<Box<RegionError>> {
  Some(Box::new(RegionError {
    undetermined_result: Some(Box::new(UndeterminedResult {
      message: String::from("undetermined"),
    })),
    ..RegionError::default()
  }))
}

#[test]
fn retry_mode_refresh_backoff_converges_and_respects_budget_and_abort() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let get_cnt = Rc::new(Cell::new(0_usize));
    let get_cnt_h = Rc::clone(&get_cnt);
    let store = spawn_batch_store(Rc::new(move |_, req| {
      let get_cnt_h = Rc::clone(&get_cnt_h);
      Box::pin(async move {
        match req.cmd {
          Some(batch_req::Cmd::Get(call)) => {
            get_cnt_h.set(get_cnt_h.get().saturating_add(1));
            let region_id = call.context.map_or(0, |c| c.region_id);
            if region_id == 1 {
              // Stale route without inline recovery forces PD refresh.
              BatchResp {
                cmd: Some(batch_resp::Cmd::Get(GetResponse {
                  region_error: region_not_found_err(1),
                  ..GetResponse::default()
                })),
              }
            } else {
              BatchResp {
                cmd: Some(batch_resp::Cmd::Get(GetResponse {
                  value: b"recovered_ok".to_vec(),
                  ..GetResponse::default()
                })),
              }
            }
          }
          _ => ok_batch_resp(&req),
        }
      })
    }))?;

    let pd = spawn_scripted_pd(
      store.addr.clone(),
      Rc::new(move |seq, _| {
        Box::pin(async move {
          match seq {
            1 | 2 => vec![make_pd_region(2, &[], &[], 2, false)],
            _ => vec![make_pd_region(2, &[], &[], 2, true)],
          }
        })
      }),
    )
    .await?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let diag_li = Rc::new(RefCell::new(Vec::new()));
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(6))
      .with_route_diag(Rc::clone(&diag_li));

    let secret_key = b"retry_mode_secret_key";
    seed_region_cache(
      &mut client.cache().borrow_mut(),
      &codec,
      &[secret_key.to_vec()],
      1,
    );

    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(2)), None, None);
    let txn = client
      .begin_txn_at(TxnCfg::optimistic(), budget, 700)
      .await?;
    let val = txn.get(secret_key).await?;
    assert_eq!(val, Some(b"recovered_ok".to_vec()));
    assert_eq!(pd.scan_cnt.get(), 3);
    // Store only saw 1 stale RPC (region 1) and 1 converged RPC (region 2):
    // `needs_refresh` prevented blind RPCs while PD was leaderless!
    assert_eq!(get_cnt.get(), 2);
    assert!(
      diag_li
        .borrow()
        .iter()
        .any(|line| line.contains("retry_refresh_leaderless"))
    );

    // Part B: AbortSource cancels `retry_mode` during refresh backoff.
    let abort_src = AbortSource::new();
    let abort_client = client.clone().with_abort(Some(abort_src.token()));
    seed_region_cache(
      &mut abort_client.cache().borrow_mut(),
      &codec,
      &[secret_key.to_vec()],
      1,
    );
    let abort_h = Rc::new(abort_src);
    let abort_trigger = Rc::clone(&abort_h);
    let get_fut = try_spawn_local(async move {
      let txn = abort_client
        .begin_txn_at(TxnCfg::optimistic(), TimeoutBudget::empty(), 710)
        .await?;
      txn.get(secret_key).await
    })?;
    sleep(Duration::from_millis(1)).await;
    abort_trigger.abort();
    let cancel_err = get_fut
      .await
      .expect("join")
      .expect_err("abort must stop retry_mode");
    assert!(matches!(cancel_err, KvError::Flow(FlowError::Canceled)));

    // Part C: Tight TimeoutBudget expires during `retry_mode` refresh backoff.
    let expired_client = client.clone().with_retry_cfg(fast_retry_cfg(10));
    seed_region_cache(
      &mut expired_client.cache().borrow_mut(),
      &codec,
      &[secret_key.to_vec()],
      1,
    );
    let tight = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(2)), None, None);
    let txn_tight = expired_client
      .begin_txn_at(TxnCfg::optimistic(), tight, 720)
      .await?;
    sleep(Duration::from_millis(3)).await;
    let timeout_err = txn_tight
      .get(secret_key)
      .await
      .expect_err("expired budget must surface statement timeout");
    assert!(matches!(
      timeout_err,
      KvError::Timeout(TimeoutKind::Statement)
    ));

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn undetermined_prewrite_commit_flush_and_lock_never_regroup_or_replay() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let prewrite_cnt = Rc::new(Cell::new(0_usize));
    let commit_sec_cnt = Rc::new(Cell::new(0_usize));
    let flush_cnt = Rc::new(Cell::new(0_usize));
    let lock_cnt = Rc::new(Cell::new(0_usize));
    let allow_reroute_prewrite = Rc::new(Cell::new(false));

    let pw_h = Rc::clone(&prewrite_cnt);
    let cm_h = Rc::clone(&commit_sec_cnt);
    let fl_h = Rc::clone(&flush_cnt);
    let lk_h = Rc::clone(&lock_cnt);
    let rr_h = Rc::clone(&allow_reroute_prewrite);

    let store = spawn_batch_store(Rc::new(move |_, req| {
      let pw_h = Rc::clone(&pw_h);
      let cm_h = Rc::clone(&cm_h);
      let fl_h = Rc::clone(&fl_h);
      let lk_h = Rc::clone(&lk_h);
      let rr_h = Rc::clone(&rr_h);
      Box::pin(async move {
        match req.cmd {
          Some(batch_req::Cmd::Prewrite(call)) => {
            pw_h.set(pw_h.get().saturating_add(1));
            let region_id = call.context.map_or(0, |c| c.region_id);
            if rr_h.get() {
              if region_id == 1 {
                return BatchResp {
                  cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                    region_error: Some(Box::new(RegionError {
                      not_leader: Some(Box::new(NotLeader::default())),
                      ..RegionError::default()
                    })),
                    ..PrewriteResponse::default()
                  })),
                };
              }
              return BatchResp {
                cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse::default())),
              };
            }
            BatchResp {
              cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                region_error: undetermined_err(),
                ..PrewriteResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::Commit(call)) => {
            let region_id = call.context.map_or(0, |c| c.region_id);
            if region_id == 1 {
              BatchResp {
                cmd: Some(batch_resp::Cmd::Commit(CommitResponse::default())),
              }
            } else {
              cm_h.set(cm_h.get().saturating_add(1));
              BatchResp {
                cmd: Some(batch_resp::Cmd::Commit(CommitResponse {
                  region_error: undetermined_err(),
                  ..CommitResponse::default()
                })),
              }
            }
          }
          Some(batch_req::Cmd::Flush(_)) => {
            fl_h.set(fl_h.get().saturating_add(1));
            BatchResp {
              cmd: Some(batch_resp::Cmd::Flush(FlushResponse {
                region_error: undetermined_err(),
                ..FlushResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::PessimisticLock(_)) => {
            lk_h.set(lk_h.get().saturating_add(1));
            BatchResp {
              cmd: Some(batch_resp::Cmd::PessimisticLock(PessimisticLockResponse {
                region_error: undetermined_err(),
                ..PessimisticLockResponse::default()
              })),
            }
          }
          Some(batch_req::Cmd::CheckTxnStatus(_)) => BatchResp {
            cmd: Some(batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
              region_error: region_not_found_err(1),
              ..CheckTxnStatusResponse::default()
            })),
          },
          _ => ok_batch_resp(&req),
        }
      })
    }))?;

    let k1 = b"u_k1".to_vec();
    let k2 = b"u_k2".to_vec();
    let phys_k1 = codec.pack_key(&k1);
    let phys_k2 = codec.pack_key(&k2);
    let p_k2 = phys_k2.clone();
    let reroute_mode = Rc::new(Cell::new(false));
    let reroute_pd_h = Rc::clone(&reroute_mode);

    let pd = spawn_scripted_pd(
      store.addr.clone(),
      Rc::new(move |seq, _| {
        let mid = p_k2.clone();
        let reroute_pd_h = Rc::clone(&reroute_pd_h);
        Box::pin(async move {
          if reroute_pd_h.get() {
            // Leaderless once, then new region 10 ready.
            if seq == 1 {
              return vec![make_pd_region(10, &[], &[], 3, false)];
            }
            return vec![make_pd_region(10, &[], &[], 3, true)];
          }
          vec![
            make_pd_region(1, &[], &mid, 1, true),
            make_pd_region(2, &mid, &[], 1, true),
          ]
        })
      }),
    )
    .await?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(2));

    let reset_cache = |c: &TiKvClient| {
      let mut cache = c.cache().borrow_mut();
      *cache = LocalRegionCache::new(64);
      seed_region_cache(&mut cache, &codec, &[k1.clone(), k2.clone()], 1);
    };

    // 1. Prewrite undetermined + CheckTxnStatus failing with RegionError:
    //    must NEVER regroup or replay `Prewrite`!
    reset_cache(&client);
    let mut txn = client
      .begin_txn_at(TxnCfg::optimistic(), TimeoutBudget::empty(), 800)
      .await?;
    txn.put(&k1, b"v1")?;
    let pw_err = txn
      .commit_in_place()
      .await
      .expect_err("undetermined 1PC prewrite with failed primary probe must fail");
    assert!(matches!(pw_err, KvError::RegionError(_)));
    assert_eq!(
      prewrite_cnt.get(),
      1,
      "undetermined prewrite must never regroup or replay"
    );
    // Subsequent commit on the same transaction must report undetermined, never replay.
    let again_err = txn
      .commit_in_place()
      .await
      .expect_err("undetermined state must persist");
    assert!(matches!(again_err, KvError::RegionError(_)));
    assert_eq!(prewrite_cnt.get(), 1);

    // 2. Commit secondary undetermined + CheckTxnStatus failing with RegionError:
    //    must NEVER regroup or replay secondary `Commit`!
    reset_cache(&client);
    let cm_err = client
      .commit(CommitReq {
        key_li: vec![k1.clone(), k2.clone()],
        start_ts: 810,
        commit_ts: 811,
        primary: k1.clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("undetermined secondary commit must surface error");
    assert!(matches!(cm_err, KvError::RegionError(_)));
    assert_eq!(
      commit_sec_cnt.get(),
      1,
      "undetermined commit must never regroup or replay"
    );

    // 3. Flush & PessimisticLock undetermined: must NEVER regroup or replay!
    reset_cache(&client);
    let mutation_li = Rc::new(vec![MutationEntry::put(&k1, b"v1")]);
    let fl_err = client
      .flush(FlushReq {
        mutation_li,
        primary: k1.clone(),
        start_ts: 820,
        generation: 1,
        min_commit_ts: 821,
        lock_ttl: 3_000,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("undetermined flush must fail");
    assert!(matches!(fl_err, KvError::RegionError(_)));
    assert_eq!(flush_cnt.get(), 1);

    reset_cache(&client);
    let lk_err = client
      .pessimistic_lock(PessimisticReq {
        key_li: vec![k1.clone()],
        held_key_li: Vec::new(),
        primary: k1.clone(),
        start_ts: 830,
        lock_ttl: 3_000,
        for_update_ts: 830,
        wait_timeout: 1_000,
        force_single: false,
        return_value: false,
        first_lock: true,
        is_shared: false,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .expect_err("undetermined pessimistic lock must fail");
    assert!(matches!(lk_err, KvError::RegionError(_)));
    assert_eq!(lock_cnt.get(), 1);

    // 4. Reroutable `NotLeader` + transient PD `Leaderless` during `Prewrite`:
    //    must recover cleanly and commit!
    allow_reroute_prewrite.set(true);
    reroute_mode.set(true);
    prewrite_cnt.set(0);
    let client_rr = client.with_retry_cfg(fast_retry_cfg(6));
    reset_cache(&client_rr);
    let resp = client_rr
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(vec![MutationEntry::put(&k1, b"v1")]),
        primary: k1.clone(),
        secondary_li: Vec::new(),
        start_ts: 840,
        lock_ttl: 3_000,
        txn_size: 1,
        min_commit_ts: 0,
        try_one_pc: true,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(resp.region_cnt, 1);
    assert_eq!(prewrite_cnt.get(), 2);

    let _ = phys_k1;
    let _ = phys_k2;
    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
