//! r22p5: targeted tests for single-mutation `prewrite()` fast path,
//! `region_cnt()` shortcut for `len <= 1`, and `BatchGet` `u64::MAX` lock guard.

use hio::{
  Either, IoResult, JoinHandle, Runtime, chan::oneshot, select, tcp::listen, try_spawn_local,
};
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

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  GetReq, KeyspaceCodec, KvClient, KvError, LocalRegionCache, MutOp, MutationEntry, PdClient,
  ReadMode, RetryCfg, TiKvTransport,
  rpc::{KvTxnRpc, PrewriteReq},
};
use anydb_kv_proto::{
  kvrpcpb::{
    Action, AlreadyExist, Assertion, AssertionLevel, BatchGetResponse, CheckTxnStatusResponse,
    KeyError, KvPair, LockInfo, PessimisticAction, PrewriteRequest, PrewriteResponse,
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

fn fast_retry_cfg() -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(1),
    max_delay: Duration::from_millis(5),
    max_attempt: 3,
    jitter_pct: 0,
  }
}

#[test]
fn batch_get_with_max_ts_returns_key_locked_without_check_txn_status() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(
      KeyspaceId::new(42).expect("valid keyspace id"),
      "ks_r22p5_bg",
    );
    let packed_k1 = codec.pack_key(b"k1");
    let packed_k2 = codec.pack_key(b"k2");
    let batch_ts_log = Rc::new(RefCell::new(Vec::<u64>::new()));
    let check_status_cnt = Rc::new(Cell::new(0_u32));
    let locked_once_for_real_ts = Rc::new(Cell::new(false));
    let store = spawn_batch_store(Rc::new({
      let packed_k1 = packed_k1.clone();
      let packed_k2 = packed_k2.clone();
      let batch_ts_log = Rc::clone(&batch_ts_log);
      let check_status_cnt = Rc::clone(&check_status_cnt);
      let locked_once_for_real_ts = Rc::clone(&locked_once_for_real_ts);
      move |_, req| {
        let packed_k1 = packed_k1.clone();
        let packed_k2 = packed_k2.clone();
        let batch_ts_log = Rc::clone(&batch_ts_log);
        let check_status_cnt = Rc::clone(&check_status_cnt);
        let locked_once_for_real_ts = Rc::clone(&locked_once_for_real_ts);
        Box::pin(async move {
          match req.cmd.as_ref() {
            Some(batch_req::Cmd::BatchGet(bg)) => {
              batch_ts_log.borrow_mut().push(bg.version);
              let return_lock = bg.version == u64::MAX || !locked_once_for_real_ts.replace(true);
              if return_lock {
                let lock = LockInfo {
                  primary_lock: packed_k1.clone(),
                  lock_version: 10,
                  key: packed_k2,
                  lock_ttl: 1_000,
                  ..LockInfo::default()
                };
                return BatchResp {
                  cmd: Some(batch_resp::Cmd::BatchGet(BatchGetResponse {
                    pair_li: vec![
                      KvPair {
                        key: packed_k1,
                        value: b"v1".to_vec(),
                        error: None,
                      },
                      KvPair {
                        error: Some(Box::new(KeyError {
                          locked: Some(Box::new(lock)),
                          ..KeyError::default()
                        })),
                        ..KvPair::default()
                      },
                    ],
                    ..BatchGetResponse::default()
                  })),
                };
              }
              BatchResp {
                cmd: Some(batch_resp::Cmd::BatchGet(BatchGetResponse {
                  pair_li: vec![
                    KvPair {
                      key: packed_k1,
                      value: b"v1".to_vec(),
                      error: None,
                    },
                    KvPair {
                      key: packed_k2,
                      value: b"v2".to_vec(),
                      error: None,
                    },
                  ],
                  ..BatchGetResponse::default()
                })),
              }
            }
            Some(batch_req::Cmd::CheckTxnStatus(check)) => {
              assert_ne!(
                check.caller_start_ts,
                u64::MAX,
                "CheckTxnStatus must never receive u64::MAX as caller_start_ts"
              );
              check_status_cnt.set(check_status_cnt.get() + 1);
              BatchResp {
                cmd: Some(batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
                  action: Action::NoAction as i32,
                  commit_version: 12,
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
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg());

    // 1. A `u64::MAX` multi-key read encountering a lock returns `KeyLocked`
    // immediately without issuing `CheckTxnStatus` or retrying `BatchGet`.
    let max_res = client
      .get(GetReq {
        key_li: vec![b"k1".to_vec(), b"k2".to_vec()],
        ts: u64::MAX,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await;
    assert!(
      matches!(max_res, Err(KvError::KeyLocked(_))),
      "expected KeyLocked for u64::MAX batch read, got {max_res:?}"
    );
    assert_eq!(check_status_cnt.get(), 0, "CheckTxnStatus must not run");
    assert_eq!(*batch_ts_log.borrow(), vec![u64::MAX]);

    // 2. The same lock on a real timestamp resolves via `CheckTxnStatus` and succeeds.
    let real_res = client
      .get(GetReq {
        key_li: vec![b"k1".to_vec(), b"k2".to_vec()],
        ts: 42,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(real_res, vec![Some(b"v1".to_vec()), Some(b"v2".to_vec())]);
    assert_eq!(check_status_cnt.get(), 1);
    assert_eq!(*batch_ts_log.borrow(), vec![u64::MAX, 42, 42]);

    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn prewrite_one_matches_multikey_one_pc_lock_and_region_cnt() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(
      KeyspaceId::new(43).expect("valid keyspace id"),
      "ks_r22p5_pw",
    );
    let seen_li = Rc::new(RefCell::new(Vec::<PrewriteRequest>::new()));
    let lock_once = Rc::new(Cell::new(false));
    let fail_already_exist = Rc::new(Cell::new(false));
    let packed_k1 = codec.pack_key(b"k1");
    let store = spawn_batch_store(Rc::new({
      let seen_li = Rc::clone(&seen_li);
      let lock_once = Rc::clone(&lock_once);
      let fail_already_exist = Rc::clone(&fail_already_exist);
      let packed_k1 = packed_k1.clone();
      move |_, req| {
        let seen_li = Rc::clone(&seen_li);
        let lock_once = Rc::clone(&lock_once);
        let fail_already_exist = Rc::clone(&fail_already_exist);
        let packed_k1 = packed_k1.clone();
        Box::pin(async move {
          match req.cmd.as_ref() {
            Some(batch_req::Cmd::Prewrite(pw)) => {
              seen_li.borrow_mut().push(pw.clone());
              if fail_already_exist.get() {
                return BatchResp {
                  cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                    error_li: vec![KeyError {
                      already_exist: Some(Box::new(AlreadyExist { key: packed_k1 })),
                      ..KeyError::default()
                    }],
                    ..PrewriteResponse::default()
                  })),
                };
              }
              if lock_once.replace(false) {
                let lock = LockInfo {
                  primary_lock: packed_k1.clone(),
                  lock_version: 5,
                  key: packed_k1,
                  lock_ttl: 1_000,
                  ..LockInfo::default()
                };
                return BatchResp {
                  cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                    error_li: vec![KeyError {
                      locked: Some(Box::new(lock)),
                      ..KeyError::default()
                    }],
                    ..PrewriteResponse::default()
                  })),
                };
              }
              BatchResp {
                cmd: Some(batch_resp::Cmd::Prewrite(PrewriteResponse {
                  one_pc_commit_ts: if pw.try_one_pc { 77 } else { 0 },
                  min_commit_ts: if pw.use_async_commit { 88 } else { 0 },
                  ..PrewriteResponse::default()
                })),
              }
            }
            Some(batch_req::Cmd::CheckTxnStatus(_)) => BatchResp {
              cmd: Some(batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
                action: Action::NoAction as i32,
                commit_version: 6,
                ..CheckTxnStatusResponse::default()
              })),
            },
            Some(batch_req::Cmd::ResolveLock(_)) => BatchResp {
              cmd: Some(batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())),
            },
            _ => ok_batch_resp(&req),
          }
        })
      }
    }))?;
    let pd = spawn_route_pd(store.addr.clone(), pd_region(402)).await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg());

    // `region_cnt()` returns `Some(0)` for empty and validates cache on single key.
    *client.cache().borrow_mut() = LocalRegionCache::new(1);
    assert_eq!(client.region_cnt(&[]), Some(0));
    assert_eq!(client.region_cnt(&[b"k1"]), None);

    // 1. Single-mutation 1PC prewrite with pessimistic action, constraint and assertion.
    let single_req = PrewriteReq {
      mutation_li: Rc::new(vec![MutationEntry {
        op: MutOp::Put,
        key: b"k1".to_vec(),
        value: b"v1".to_vec(),
        assertion: Some(Assertion::NotExist),
        pessimistic_action: Some(PessimisticAction::DoPessimisticCheck),
        for_update_ts_constraint: Some(15),
      }]),
      primary: b"k1".to_vec(),
      secondary_li: vec![b"s1".to_vec()],
      start_ts: 10,
      lock_ttl: 3_000,
      txn_size: 1,
      min_commit_ts: 11,
      try_one_pc: true,
      use_async_commit: false,
      max_commit_ts: 0,
      for_update_ts: 15,
      txn_source: 9,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    };
    let single_resp = KvTxnRpc::prewrite(&client, single_req.clone()).await?;
    assert_eq!(single_resp.one_pc_commit_ts, 77);
    assert_eq!(single_resp.min_commit_ts, 0);
    assert_eq!(single_resp.region_cnt, 1);
    assert_eq!(client.region_cnt(&[b"k1"]), Some(1));

    // Verify wire request matches multi-key path fields.
    let wire_one = seen_li.borrow().last().cloned().expect("prewrite sent");
    assert!(wire_one.try_one_pc);
    assert_eq!(wire_one.mutation_li.len(), 1);
    assert_eq!(wire_one.primary_lock, codec.pack_key(b"k1"));
    assert_eq!(wire_one.secondary_li, vec![codec.pack_key(b"s1")]);
    assert_eq!(
      wire_one.pessimistic_action_li,
      vec![PessimisticAction::DoPessimisticCheck as i32]
    );
    assert_eq!(wire_one.for_update_ts_constraint_li.len(), 1);
    assert_eq!(wire_one.for_update_ts_constraint_li[0].index, 0);
    assert_eq!(
      wire_one.for_update_ts_constraint_li[0].expected_for_update_ts,
      15
    );
    assert_eq!(wire_one.assertion_level, AssertionLevel::Fast as i32);
    assert_eq!(wire_one.context.as_ref().map(|ctx| ctx.txn_source), Some(9));

    // 2. Single-mutation lock conflict resolves and retries cleanly.
    lock_once.set(true);
    let before = seen_li.borrow().len();
    let retry_resp = KvTxnRpc::prewrite(&client, single_req.clone()).await?;
    assert_eq!(retry_resp.one_pc_commit_ts, 77);
    assert_eq!(seen_li.borrow().len() - before, 2);

    // 3. Single-mutation async commit propagates `min_commit_ts`.
    let async_resp = KvTxnRpc::prewrite(
      &client,
      PrewriteReq {
        try_one_pc: false,
        use_async_commit: true,
        ..single_req.clone()
      },
    )
    .await?;
    assert_eq!(async_resp.one_pc_commit_ts, 0);
    assert_eq!(async_resp.min_commit_ts, 88);
    assert_eq!(async_resp.region_cnt, 1);

    // 4. Non-lock key error surfaces identically.
    fail_already_exist.set(true);
    let err = KvTxnRpc::prewrite(&client, single_req).await;
    assert!(matches!(err, Err(KvError::AlreadyExist)));

    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
