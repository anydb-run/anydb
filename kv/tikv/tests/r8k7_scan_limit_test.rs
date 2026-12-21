//! r8k7: one region scan request is bounded independently of the logical
//! result size, in empty, short-page, full-page, cross-region and lock-retry
//! scans.

use hio::{Runtime, tcp::listen};
#[path = "support/batch_h2.rs"]
pub mod batch_h2;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  net::Ipv4Addr,
  pin::Pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  KeyspaceCodec, KvClient, PdClient, ReadMode, RetryCfg, ScanReq, TiKvClient, TiKvTransport,
};
use anydb_kv_proto::{
  kvrpcpb::{self, KeyError, LockInfo, ScanResponse},
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetRegionRequest, GetRegionResponse,
    GetStoreRequest, GetStoreResponse, PdRegion,
  },
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use batch_h2::{MockBatchStore, ok_batch_resp, spawn_batch_store};
use hio::{Either, IoResult, JoinHandle, chan::oneshot, select, try_spawn_local};
use hipstr::LocalHipStr;
use prost::Message;
use support::{
  H2Server, bootstrap_channel, decode_query_region, encode, ok_header, query_region_resp,
  send_query_reply, send_unary,
};

type TestResult = Result<(), Box<dyn Error>>;
type RawRow = (Vec<u8>, Vec<u8>);
type Dataset = Vec<RawRow>;

/// Largest row count one region scan request may carry.
const SCAN_REQ_ROW_MAX: u32 = 256;

type PdFuture = Pin<Box<dyn Future<Output = PdReply>>>;
type PdHandler = Rc<dyn Fn(PdRequest) -> PdFuture>;

enum PdRequest {
  Region(GetRegionRequest),
  Scan,
}

enum PdReply {
  Region(Option<Box<PdRegion>>),
  Scan(Vec<PdRegion>),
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

async fn spawn_route_pd(store_addr: String, handler: PdHandler) -> Result<RoutePd, Box<dyn Error>> {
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
        let region_key = qreq
          .key_li
          .first()
          .or_else(|| qreq.prev_key_li.first())
          .cloned()
          .unwrap_or_default();
        let get_req = GetRegionRequest {
          header: None,
          region_key,
          need_bucket: qreq.need_bucket,
        };
        let region_li = match handler(PdRequest::Region(get_req)).await {
          PdReply::Region(region) => region.map(|region| *region).into_iter().collect(),
          PdReply::Scan(region_li) => region_li,
        };
        let resp = query_region_resp(&qreq, region_li);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
        continue;
      }
      if let Ok(scan) = BatchScanRegionsRequest::decode(raw.as_slice())
        && !scan.range_li.is_empty()
      {
        let region_li = match handler(PdRequest::Scan).await {
          PdReply::Scan(region_li) => region_li,
          PdReply::Region(_) => Vec::new(),
        };
        let resp = BatchScanRegionsResponse { header, region_li };
        send_unary(&mut srv, id, &resp).await?;
      } else if let Ok(req) = GetRegionRequest::decode(raw.as_slice()) {
        let pd_region = match handler(PdRequest::Region(req)).await {
          PdReply::Region(region) => region,
          PdReply::Scan(_) => None,
        };
        let (region, leader) = match pd_region {
          Some(region) => (region.region, region.leader),
          None => (None, None),
        };
        let resp = GetRegionResponse {
          header,
          region,
          leader,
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

fn test_codec(id: u32) -> KeyspaceCodec {
  let name = match id {
    31 => "ks_r8k7_31",
    32 => "ks_r8k7_32",
    33 => "ks_r8k7_33",
    34 => "ks_r8k7_34",
    35 => "ks_r8k7_35",
    36 => "ks_r8k7_36",
    _ => "ks_r8k7_37",
  };
  KeyspaceCodec::new(KeyspaceId::new(id).expect("valid keyspace id"), name)
}

fn pd_peer() -> Peer {
  Peer {
    id: 1,
    store_id: 1,
    role: 0,
    is_witness: false,
  }
}

fn pd_region(id: u64, start_phys: &[u8], end_phys: &[u8], version: u64) -> PdRegion {
  let start_key = if start_phys.is_empty() {
    Vec::new()
  } else {
    encode(start_phys)
  };
  let end_key = if end_phys.is_empty() {
    Vec::new()
  } else {
    encode(end_phys)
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
      peer_li: vec![pd_peer()],
      ..Region::default()
    }),
    leader: Some(pd_peer()),
    ..PdRegion::default()
  }
}

fn dataset(codec: &KeyspaceCodec, cnt: usize) -> Dataset {
  (0..cnt)
    .map(|idx| {
      let key = format!("k{idx:06}").into_bytes();
      let value = format!("v{idx}").into_bytes();
      (codec.pack_key(&key), value)
    })
    .collect()
}

fn scan_req(begin: &[u8], end: &[u8], limit: u32) -> ScanReq {
  ScanReq {
    begin: begin.to_vec(),
    end: end.to_vec(),
    limit,
    ts: 10,
    mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r8k7"),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn fast_retry_cfg(max_attempt: u32) -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(1),
    max_delay: Duration::from_millis(5),
    max_attempt,
    jitter_pct: 0,
  }
}

fn scan_batch_resp(req: &BatchReq, pair_li: Vec<kvrpcpb::KvPair>) -> BatchResp {
  match req.cmd.as_ref() {
    Some(batch_req::Cmd::Scan(_)) => BatchResp {
      cmd: Some(batch_resp::Cmd::Scan(ScanResponse {
        pair_li,
        ..ScanResponse::default()
      })),
    },
    _ => ok_batch_resp(req),
  }
}

fn scan_rows(dataset: &[RawRow], scan: &kvrpcpb::ScanRequest) -> Vec<kvrpcpb::KvPair> {
  let mut rows: Vec<_> = dataset
    .iter()
    .filter(|(key, _)| {
      if scan.reverse {
        (scan.end_key.is_empty() || key.as_slice() >= scan.end_key.as_slice())
          && (scan.start_key.is_empty() || key.as_slice() < scan.start_key.as_slice())
      } else {
        key.as_slice() >= scan.start_key.as_slice()
          && (scan.end_key.is_empty() || key.as_slice() < scan.end_key.as_slice())
      }
    })
    .cloned()
    .collect();
  if scan.reverse {
    rows.sort_by(|left, right| right.0.cmp(&left.0));
  } else {
    rows.sort_by(|left, right| left.0.cmp(&right.0));
  }
  rows.truncate(scan.limit as usize);
  rows
    .into_iter()
    .map(|(key, value)| kvrpcpb::KvPair {
      key,
      value,
      ..kvrpcpb::KvPair::default()
    })
    .collect()
}

fn spawn_scan_store(
  dataset: Rc<Dataset>,
  limit_log: Rc<RefCell<Vec<u32>>>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let limit_log = Rc::clone(&limit_log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      limit_log.borrow_mut().push(scan.limit);
      let pair_li = scan_rows(&dataset, scan);
      scan_batch_resp(&req, pair_li)
    })
  }))
}

fn spawn_lock_retry_store(
  dataset: Rc<Dataset>,
  limit_log: Rc<RefCell<Vec<u32>>>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  let locked_once = Rc::new(Cell::new(false));
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let limit_log = Rc::clone(&limit_log);
    let locked_once = Rc::clone(&locked_once);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      limit_log.borrow_mut().push(scan.limit);
      if !locked_once.replace(true) {
        let key = dataset[0].0.clone();
        let lock = kvrpcpb::KvPair {
          key: key.clone(),
          error: Some(Box::new(KeyError {
            locked: Some(Box::new(LockInfo {
              primary_lock: key.clone(),
              lock_version: 5,
              key,
              lock_ttl: 1_000,
              txn_size: 1,
              lock_type: 0,
              lock_for_update_ts: 0,
              use_async_commit: true,
              min_commit_ts: 100,
              secondary_li: Vec::new(),
              duration_to_last_update_ms: 0,
              shared_lock_li: Vec::new(),
              is_txn_file: false,
            })),
            ..KeyError::default()
          })),
          ..kvrpcpb::KvPair::default()
        };
        return scan_batch_resp(&req, vec![lock]);
      }
      let pair_li = scan_rows(&dataset, scan);
      scan_batch_resp(&req, pair_li)
    })
  }))
}

async fn single_region_client(
  codec: KeyspaceCodec,
  store: MockBatchStore,
  region_id: u64,
) -> Result<(TiKvClient, RoutePd, MockBatchStore), Box<dyn Error>> {
  let region = pd_region(region_id, &[], &[], 1);
  let pd = spawn_route_pd(
    store.addr.clone(),
    Rc::new(move |req| {
      let region = region.clone();
      match req {
        PdRequest::Region(_) => Box::pin(async move { PdReply::Region(Some(Box::new(region))) }),
        PdRequest::Scan => Box::pin(async move { PdReply::Scan(vec![region]) }),
      }
    }),
  )
  .await?;
  let client = pd
    .transport
    .client_for(codec)
    .with_retry_cfg(fast_retry_cfg(3));
  Ok((client, pd, store))
}

fn assert_bounded(limit_li: &[u32]) {
  assert!(
    !limit_li.is_empty(),
    "at least one scan request must be recorded"
  );
  assert!(
    limit_li
      .iter()
      .all(|limit| *limit > 0 && *limit <= SCAN_REQ_ROW_MAX),
    "every region scan request must respect the per-request cap: {limit_li:?}"
  );
}

#[test]
fn r8k7_scan_requests_stay_bounded_for_empty_short_and_full_pages() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    for (idx, (rows, want_log_cnt)) in [(0_usize, 1_usize), (5, 1), (300, 2), (256, 2)]
      .into_iter()
      .enumerate()
    {
      let codec = test_codec(31 + idx as u32);
      let data = Rc::new(dataset(&codec, rows));
      let limit_log = Rc::new(RefCell::new(Vec::new()));
      let store = spawn_scan_store(Rc::clone(&data), Rc::clone(&limit_log))?;
      let (client, pd, store) = single_region_client(codec, store, 100 + idx as u64).await?;
      let out = client.scan(scan_req(&[], &[], u32::MAX)).await?;
      assert_eq!(out.len(), rows);
      let limit_li = limit_log.borrow().clone();
      assert_eq!(limit_li.len(), want_log_cnt, "rows={rows}: {limit_li:?}");
      assert_bounded(&limit_li);
      pd.shutdown().await;
      store.shutdown().await;
    }
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k7_cross_region_scan_and_reverse_scan_stay_bounded() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(35);
    let data = Rc::new(dataset(&codec, 600));
    let limit_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&data), Rc::clone(&limit_log))?;
    let mid = codec.pack_key(b"k000300");
    let mid_key = encode(&mid);
    let r1 = pd_region(201, &[], &mid, 1);
    let r2 = pd_region(202, &mid, &[], 1);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r1 = r1.clone();
        let r2 = r2.clone();
        let mid_key = mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            let reply = if req.region_key.as_slice() < mid_key.as_slice() {
              r1
            } else {
              r2
            };
            Box::pin(async move { PdReply::Region(Some(Box::new(reply))) })
          }
          PdRequest::Scan => {
            let region_li = vec![r1, r2];
            Box::pin(async move { PdReply::Scan(region_li) })
          }
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));
    let forward = client.scan(scan_req(&[], &[], u32::MAX)).await?;
    assert_eq!(forward.len(), 600);
    assert_bounded(&limit_log.borrow());
    pd.shutdown().await;

    let data = Rc::new(dataset(&codec, 600));
    let limit_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&data), Rc::clone(&limit_log))?;
    let (client, pd, store) = single_region_client(codec, store, 303).await?;
    let reverse = client.scan_reverse(scan_req(&[], &[], u32::MAX)).await?;
    assert_eq!(reverse.len(), 600);
    assert_eq!(reverse, forward.into_iter().rev().collect::<Vec<_>>());
    assert_bounded(&limit_log.borrow());
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k7_lock_retry_scan_stays_bounded_and_keeps_result() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(36);
    let data = Rc::new(dataset(&codec, 5));
    let limit_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_lock_retry_store(Rc::clone(&data), Rc::clone(&limit_log))?;
    let (client, pd, store) = single_region_client(codec, store, 301).await?;
    let out = client.scan(scan_req(&[], &[], u32::MAX)).await?;
    assert_eq!(out.len(), 5);
    let limit_li = limit_log.borrow().clone();
    assert_eq!(
      limit_li.len(),
      2,
      "lock retry must reissue the bounded batch and finish in one more request"
    );
    assert_bounded(&limit_li);
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
