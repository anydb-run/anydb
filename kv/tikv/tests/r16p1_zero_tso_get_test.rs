#![recursion_limit = "256"]

//! r16p1: a single-key `Get` with the `u64::MAX` bypass-TSO sentinel must return
//! `KvError::KeyLocked` immediately instead of passing `u64::MAX` into
//! `resolve_locked` / `CheckTxnStatus`.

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
  GetReq, KeyspaceCodec, KvClient, KvError, PdClient, ReadMode, RetryCfg, TiKvTransport,
};
use anydb_kv_proto::{
  kvrpcpb::{Action, CheckTxnStatusResponse, GetResponse, KeyError, LockInfo, ResolveLockResponse},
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
fn get_one_with_max_ts_returns_key_locked_without_check_txn_status() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(41).expect("valid keyspace id"), "ks_r16p1");
    let packed_key = codec.pack_key(b"k1");
    let get_ts_log = Rc::new(RefCell::new(Vec::<u64>::new()));
    let check_status_cnt = Rc::new(Cell::new(0u32));
    let locked_once_for_real_ts = Rc::new(Cell::new(false));
    let store = spawn_batch_store(Rc::new({
      let packed_key = packed_key.clone();
      let get_ts_log = Rc::clone(&get_ts_log);
      let check_status_cnt = Rc::clone(&check_status_cnt);
      let locked_once_for_real_ts = Rc::clone(&locked_once_for_real_ts);
      move |_, req| {
        let packed_key = packed_key.clone();
        let get_ts_log = Rc::clone(&get_ts_log);
        let check_status_cnt = Rc::clone(&check_status_cnt);
        let locked_once_for_real_ts = Rc::clone(&locked_once_for_real_ts);
        Box::pin(async move {
          match req.cmd.as_ref() {
            Some(batch_req::Cmd::Get(get)) => {
              get_ts_log.borrow_mut().push(get.version);
              let return_lock = get.version == u64::MAX || !locked_once_for_real_ts.replace(true);
              if return_lock {
                let lock = LockInfo {
                  primary_lock: packed_key.clone(),
                  lock_version: 10,
                  key: packed_key,
                  lock_ttl: 1_000,
                  ..LockInfo::default()
                };
                return BatchResp {
                  cmd: Some(batch_resp::Cmd::Get(GetResponse {
                    error: Some(Box::new(KeyError {
                      locked: Some(Box::new(lock)),
                      ..KeyError::default()
                    })),
                    ..GetResponse::default()
                  })),
                };
              }
              BatchResp {
                cmd: Some(batch_resp::Cmd::Get(GetResponse {
                  value: b"v1".to_vec(),
                  ..GetResponse::default()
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
    let pd = spawn_route_pd(store.addr.clone(), pd_region(301)).await?;
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg());

    // 1. A `u64::MAX` single-key read encountering a lock must return `KeyLocked`
    // immediately without issuing `CheckTxnStatus` or retrying `Get`.
    let max_res = client
      .get(GetReq {
        key_li: vec![b"k1".to_vec()],
        ts: u64::MAX,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await;
    assert!(
      matches!(max_res, Err(KvError::KeyLocked(_))),
      "expected KeyLocked for u64::MAX read, got {max_res:?}"
    );
    assert_eq!(check_status_cnt.get(), 0, "CheckTxnStatus must not run");
    assert_eq!(*get_ts_log.borrow(), vec![u64::MAX]);

    // 2. The same lock on a real timestamp still resolves via `CheckTxnStatus`
    // and retries `Get` cleanly.
    let real_res = client
      .get(GetReq {
        key_li: vec![b"k1".to_vec()],
        ts: 42,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(real_res, vec![Some(b"v1".to_vec())]);
    assert_eq!(check_status_cnt.get(), 1);
    assert_eq!(*get_ts_log.borrow(), vec![u64::MAX, 42, 42]);

    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
