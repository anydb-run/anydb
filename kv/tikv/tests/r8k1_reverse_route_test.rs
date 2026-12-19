//! Reverse route resolution regressions (r8k1).
//!
//! A descending scan must prove `region.start < upper <= region.end` at every
//! non-empty remaining step, including when a region crosses the keyspace end
//! or when `upper` lands exactly on a region boundary. Missing routes, gaps and
//! second-page timeouts must fail explicitly instead of returning partial rows
//! as a complete result.

use anydb_kv::PdClient;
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

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutKind};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprReq, CoprTask, KeyspaceCodec, KvClient, KvError, LocalRegionCache, REQ_TYPE_ANALYZE,
  ReadMode, RegionMeta, RetryCfg, ScanReq, TiKvTransport,
};
use anydb_kv_proto::{
  coprocessor, errorpb,
  kvrpcpb::{self, ScanResponse},
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetRegionRequest, GetRegionResponse,
    GetStoreRequest, GetStoreResponse, PdRegion,
  },
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use batch_h2::{MockBatchStore, ok_batch_resp, spawn_batch_store};
use hio::{Either, IoResult, JoinHandle, chan::oneshot, select, time::sleep, try_spawn_local};
use hipstr::LocalHipStr;
use prost::Message;
use support::{H2Server, bootstrap_channel, encode, ok_header, send_unary};

type TestResult = Result<(), Box<dyn Error>>;

type PdFuture = Pin<Box<dyn Future<Output = PdReply>>>;
type PdHandler = Rc<dyn Fn(PdRequest) -> PdFuture>;

enum PdRequest {
  Region(GetRegionRequest),
  Scan(BatchScanRegionsRequest),
}

enum PdReply {
  Region(Option<PdRegion>),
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
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      let header = Some(ok_header());
      if let Ok(scan) = BatchScanRegionsRequest::decode(raw.as_slice())
        && !scan.range_li.is_empty()
      {
        let request = PdRequest::Scan(scan);
        let _ = match &request {
          PdRequest::Scan(scan) => scan.range_li.len(),
          PdRequest::Region(req) => req.region_key.len(),
        };
        let region_li = match handler(request).await {
          PdReply::Scan(region_li) => region_li,
          PdReply::Region(_) => Vec::new(),
        };
        let resp = BatchScanRegionsResponse { header, region_li };
        send_unary(&mut srv, id, &resp).await?;
      } else if let Ok(req) = GetRegionRequest::decode(raw.as_slice()) {
        let request = PdRequest::Region(req);
        let _ = match &request {
          PdRequest::Region(req) => req.region_key.len(),
          PdRequest::Scan(scan) => scan.range_li.len(),
        };
        let pd_region = match handler(request).await {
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

struct CoprStore {
  addr: String,
  range_li: Rc<RefCell<Vec<(Vec<u8>, Vec<u8>)>>>,
  stop: Option<oneshot::OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
}

impl CoprStore {
  async fn shutdown(mut self) {
    if let Some(stop) = self.stop.take() {
      let _ = stop.send(());
    }
    let _ = self.task.await;
  }
}

async fn spawn_copr_store() -> Result<CoprStore, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?.to_string();
  let range_li: Rc<RefCell<Vec<(Vec<u8>, Vec<u8>)>>> = Rc::new(RefCell::new(Vec::new()));
  let srv_range = Rc::clone(&range_li);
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
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
        continue;
      };
      for range in &req.range_li {
        srv_range
          .borrow_mut()
          .push((range.start.clone(), range.end.clone()));
      }
      let resp = coprocessor::Response::default();
      send_unary(&mut srv, id, &resp).await?;
    }
    Ok(())
  })
  .map_err(|_| "spawn copr store failed")?;
  Ok(CoprStore {
    addr,
    range_li,
    stop: Some(stop_tx),
    task,
  })
}

fn test_codec(id: u32) -> KeyspaceCodec {
  let name = match id {
    21 => "ks_r8k1_21",
    22 => "ks_r8k1_22",
    23 => "ks_r8k1_23",
    24 => "ks_r8k1_24",
    25 => "ks_r8k1_25",
    26 => "ks_r8k1_26",
    _ => "ks_r8k1_27",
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

fn pd_region(
  id: u64,
  start_phys: &[u8],
  end_phys: &[u8],
  version: u64,
  has_leader: bool,
) -> PdRegion {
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
    leader: has_leader.then(pd_peer),
    ..PdRegion::default()
  }
}

fn pb_region(id: u64, start_phys: &[u8], end_phys: &[u8], version: u64) -> Region {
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
  Region {
    id,
    start_key,
    end_key,
    region_epoch: Some(RegionEpoch {
      conf_ver: 1,
      version,
    }),
    peer_li: vec![pd_peer()],
    ..Region::default()
  }
}

fn dataset(codec: &KeyspaceCodec, key_li: &[&[u8]]) -> Vec<(Vec<u8>, Vec<u8>)> {
  key_li
    .iter()
    .enumerate()
    .map(|(idx, key)| {
      let physical = codec.pack_key(key);
      let value = format!("v{idx}").into_bytes();
      (physical, value)
    })
    .collect()
}

fn scan_req(begin: &[u8], end: &[u8], limit: u32, budget: TimeoutBudget) -> ScanReq {
  ScanReq {
    begin: begin.to_vec(),
    end: end.to_vec(),
    limit,
    ts: 10,
    mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r8k1"),
    budget,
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

fn scan_rows(dataset: &[(Vec<u8>, Vec<u8>)], scan: &kvrpcpb::ScanRequest) -> Vec<kvrpcpb::KvPair> {
  let mut rows: Vec<(Vec<u8>, Vec<u8>)> = dataset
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
  dataset: Rc<Vec<(Vec<u8>, Vec<u8>)>>,
  log: Rc<RefCell<Vec<(Vec<u8>, Vec<u8>)>>>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      log
        .borrow_mut()
        .push((scan.start_key.clone(), scan.end_key.clone()));
      let pair_li = scan_rows(&dataset, scan);
      scan_batch_resp(&req, pair_li)
    })
  }))
}

fn logical_rows(pair_li: &[(Vec<u8>, Vec<u8>)]) -> Vec<(Vec<u8>, Vec<u8>)> {
  pair_li.to_vec()
}

fn expected_logical(key_li: &[&[u8]]) -> Vec<(Vec<u8>, Vec<u8>)> {
  key_li
    .iter()
    .enumerate()
    .map(|(idx, key)| (key.to_vec(), format!("v{idx}").into_bytes()))
    .collect()
}

fn copr_req(
  codec: &KeyspaceCodec,
  begin: &[u8],
  end: &[u8],
  single_page: bool,
  budget: TimeoutBudget,
) -> CoprReq {
  let start = codec.pack_key(begin);
  let end = if end.is_empty() {
    codec.end_key().to_vec()
  } else {
    codec.pack_key(end)
  };
  CoprReq {
    dag_data: Rc::from(Vec::new()),
    out_field_li: Vec::new(),
    task_li: vec![CoprTask {
      region_id: 0,
      store_id: 1,
      range: coprocessor::KeyRange { start, end },
    }],
    desc: true,
    start_ts: 10,
    paging_size: 0,
    is_cache_enabled: false,
    cache_if_match_version: 0,
    req_type: REQ_TYPE_ANALYZE,
    single_region: true,
    single_page,
    read_mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r8k1"),
    budget,
    now: Instant::now(),
  }
}

#[test]
fn r8k1_reverse_single_region_crossing_keyspace_matches_forward_and_warms() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(21);
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let scan_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&scan_log))?;
    let region = pd_region(101, &[], &[], 1, true);
    let region_calls = Rc::new(Cell::new(0_usize));
    let pd_calls = Rc::clone(&region_calls);
    let pd_region = region.clone();
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let pd_region = pd_region.clone();
        match req {
          PdRequest::Region(_) => {
            pd_calls.set(pd_calls.get() + 1);
            Box::pin(async move { PdReply::Region(Some(pd_region)) })
          }
          PdRequest::Scan(_) => Box::pin(async move { PdReply::Scan(vec![pd_region]) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));

    let cold = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(
      logical_rows(&cold),
      expected_logical(&keys)
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
    );
    assert_eq!(
      region_calls.get(),
      1,
      "one GetRegion resolves the crossing region"
    );
    {
      let log = scan_log.borrow();
      assert_eq!(log.len(), keys.len() + 1);
      assert_eq!(log[0].0, codec.end_key().to_vec());
      assert!(log.iter().all(|(_, end)| end == codec.prefix()));
      assert!(
        log.windows(2).all(|pair| pair[1].0 < pair[0].0),
        "each single-row reverse request must lower its exclusive upper"
      );
    }

    let warm = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(warm, cold);
    assert_eq!(region_calls.get(), 1, "warm cache must not query PD again");

    // Clear only the cache to exercise the forward scan's BatchScanRegions route
    // on the same scripted PD, then compare key-for-key with reverse.
    *client.cache().borrow_mut() = LocalRegionCache::new(64);
    let forward = client
      .scan(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(logical_rows(&forward), expected_logical(&keys));
    assert_eq!(
      logical_rows(&cold),
      logical_rows(&forward).into_iter().rev().collect::<Vec<_>>()
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_reverse_boundary_aligned_keyspace_end_and_upper_strictly_decreases() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(22);
    let keys: Vec<&[u8]> = vec![b"m", b"n", b"o", b"p", b"q"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let scan_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&scan_log))?;
    let mid = codec.pack_key(b"m");
    let end = codec.end_key().to_vec();
    let r1 = pd_region(201, &[], &mid, 1, true);
    let r2 = pd_region(202, &mid, &end, 1, true);
    let r3 = pd_region(203, &end, &[], 1, true);
    let region_calls = Rc::new(Cell::new(0_usize));
    let end_calls = Rc::new(Cell::new(0_usize));
    let mid_calls = Rc::new(Cell::new(0_usize));
    let pd_end_key = encode(&end);
    let pd_mid_key = encode(&mid);
    let pd_calls = Rc::clone(&region_calls);
    let pd_end_calls = Rc::clone(&end_calls);
    let pd_mid_calls = Rc::clone(&mid_calls);
    let scan_regions = vec![r1.clone(), r2.clone(), r3.clone()];
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r1 = r1.clone();
        let r2 = r2.clone();
        let r3 = r3.clone();
        let end_key = pd_end_key.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            pd_calls.set(pd_calls.get() + 1);
            let reply = if req.region_key == end_key {
              let seq = pd_end_calls.get() + 1;
              pd_end_calls.set(seq);
              if seq == 1 {
                Some(r3.clone())
              } else {
                Some(r2.clone())
              }
            } else if req.region_key == mid_key {
              let seq = pd_mid_calls.get() + 1;
              pd_mid_calls.set(seq);
              if seq == 1 {
                Some(r2.clone())
              } else {
                Some(r1.clone())
              }
            } else {
              None
            };
            Box::pin(async move { PdReply::Region(reply) })
          }
          PdRequest::Scan(_) => {
            let region_li = scan_regions.clone();
            Box::pin(async move { PdReply::Scan(region_li) })
          }
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(4));

    let reverse = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    let reverse_rows = logical_rows(&reverse);
    assert_eq!(
      reverse_rows,
      expected_logical(&keys)
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
    );
    assert_eq!(
      region_calls.get(),
      4,
      "two boundaries each need GetRegion + GetPrevRegion"
    );
    {
      let log = scan_log.borrow();
      assert_eq!(
        log.len(),
        keys.len() + 1,
        "single-row value scans cover every row across both regions"
      );
      assert_eq!(log[0].0, end);
      assert_eq!(*log.last().map(|entry| &entry.0).expect("log nonempty"), mid);
      assert!(
        log.windows(2).all(|pair| pair[1].0 < pair[0].0),
        "each region step must strictly lower upper"
      );
    }

    let log_before = scan_log.borrow().len();
    let warm = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(warm, reverse);
    assert_eq!(region_calls.get(), 4, "warm reverse scan must not query PD");
    {
      let log = scan_log.borrow();
      let warm_log = &log[log_before..];
      assert_eq!(warm_log.len(), 6);
      assert!(warm_log.windows(2).all(|pair| pair[1].0 < pair[0].0));
    }

    *client.cache().borrow_mut() = LocalRegionCache::new(64);
    let forward = client
      .scan(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(logical_rows(&forward), expected_logical(&keys));
    assert_eq!(
      reverse_rows,
      logical_rows(&forward).into_iter().rev().collect::<Vec<_>>()
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_reverse_gap_fails_instead_of_returning_partial_tail() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(23);
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c", b"d", b"e", b"m", b"n", b"o", b"p", b"q"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let scan_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&scan_log))?;
    let mid = codec.pack_key(b"m");
    let r1 = pd_region(301, &[], &mid, 1, true);
    let r2 = pd_region(302, &mid, &[], 1, true);
    let region_calls = Rc::new(Cell::new(0_usize));
    let mid_calls = Rc::new(Cell::new(0_usize));
    let pd_mid_key = encode(&mid);
    let pd_calls = Rc::clone(&region_calls);
    let pd_mid_calls = Rc::clone(&mid_calls);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r1 = r1.clone();
        let r2 = r2.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            pd_calls.set(pd_calls.get() + 1);
            if req.region_key == mid_key {
              let seq = pd_mid_calls.get() + 1;
              pd_mid_calls.set(seq);
              // GetRegion at the boundary starts at m; the predecessor lookup
              // gets a successful empty response, which is a gap here.
              let reply = if seq % 2 == 1 { Some(r2.clone()) } else { None };
              Box::pin(async move { PdReply::Region(reply) })
            } else {
              Box::pin(async move { PdReply::Region(Some(r2.clone())) })
            }
          }
          PdRequest::Scan(_) => {
            let region_li = vec![r1.clone(), r2.clone()];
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
    let err = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await
      .expect_err("gap must not complete a partial reverse scan");
    assert!(
      matches!(err, KvError::RegionError(_)),
      "unexpected gap error: {err:?}"
    );
    assert_eq!(
      region_calls.get(),
      7,
      "1 covering lookup + 3 retries of 2 boundary calls"
    );
    assert_eq!(
      scan_log.borrow().len(),
      5,
      "tail region rows were read before the gap"
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_reverse_second_region_timeout_fails_not_partial() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(24);
    let keys: Vec<&[u8]> = vec![b"a", b"m", b"n"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let scan_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&scan_log))?;
    let mid = codec.pack_key(b"m");
    let r2 = pd_region(402, &mid, &[], 1, true);
    let pd_mid_key = encode(&mid);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r2 = r2.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            if req.region_key == mid_key {
              Box::pin(async move {
                sleep(Duration::from_secs(1)).await;
                PdReply::Region(Some(r2))
              })
            } else {
              let reply = Some(r2);
              Box::pin(async move { PdReply::Region(reply) })
            }
          }
          PdRequest::Scan(_) => {
            let region_li = vec![r2];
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
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(150)),
      None,
      None,
    );
    let err = client
      .scan_reverse(scan_req(&[], &[], 100, budget))
      .await
      .expect_err("second region timeout must not return the first region only");
    assert!(
      matches!(err, KvError::Timeout(TimeoutKind::Statement)),
      "unexpected timeout error: {err:?}"
    );
    assert_eq!(
      scan_log.borrow().len(),
      2,
      "tail region rows read before timeout"
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_reverse_split_recovery_replays_unread_segment() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(25);
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c", b"d", b"m", b"n", b"o", b"p"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let mid = codec.pack_key(b"m");
    let r21 = pb_region(501, &[], &mid, 2);
    let r22 = pb_region(502, &mid, &[], 2);
    let dataset_store = Rc::clone(&dataset);
    let first = Rc::new(Cell::new(true));
    let store = spawn_batch_store(Rc::new(move |_, req| {
      let dataset = Rc::clone(&dataset_store);
      let first = Rc::clone(&first);
      let r21 = r21.clone();
      let r22 = r22.clone();
      Box::pin(async move {
        let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
          return ok_batch_resp(&req);
        };
        if first.replace(false) {
          return BatchResp {
            cmd: Some(batch_resp::Cmd::Scan(ScanResponse {
              region_error: Some(Box::new(errorpb::Error {
                epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
                  current_region_li: vec![r21, r22],
                })),
                ..errorpb::Error::default()
              })),
              ..ScanResponse::default()
            })),
          };
        }
        let pair_li = scan_rows(&dataset, scan);
        scan_batch_resp(&req, pair_li)
      })
    }))?;
    let region_calls = Rc::new(Cell::new(0_usize));
    let pd_calls = Rc::clone(&region_calls);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        pd_calls.set(pd_calls.get() + 1);
        match req {
          PdRequest::Region(_) => Box::pin(async move { PdReply::Region(None) }),
          PdRequest::Scan(_) => Box::pin(async move { PdReply::Scan(Vec::new()) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));
    let old = RegionMeta {
      id: 500,
      start_key: Vec::new(),
      end_key: Vec::new(),
      epoch: RegionEpoch {
        conf_ver: 1,
        version: 1,
      },
      leader: Some(pd_peer()),
      peer_li: vec![pd_peer()],
      term: 1,
      store_id: 1,
      bucket: None,
    };
    client.cache().borrow_mut().insert(old);

    let reverse = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(
      logical_rows(&reverse),
      expected_logical(&keys)
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
    );
    assert_eq!(
      region_calls.get(),
      0,
      "EpochNotMatch recovery is inline and reuses the budget"
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_desc_copr_task_gap_fails_not_partial() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(26);
    let mid = codec.pack_key(b"m");
    let end = codec.end_key().to_vec();
    let store = spawn_copr_store().await?;
    let r2 = pd_region(602, &mid, &[], 1, true);
    let mid_calls = Rc::new(Cell::new(0_usize));
    let pd_mid_key = encode(&mid);
    let pd_mid_calls = Rc::clone(&mid_calls);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r2 = r2.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            if req.region_key == mid_key {
              let seq = pd_mid_calls.get() + 1;
              pd_mid_calls.set(seq);
              let reply = if seq % 2 == 1 { Some(r2.clone()) } else { None };
              Box::pin(async move { PdReply::Region(reply) })
            } else {
              Box::pin(async move { PdReply::Region(Some(r2.clone())) })
            }
          }
          PdRequest::Scan(_) => Box::pin(async move { PdReply::Scan(Vec::new()) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));
    let err = client
      .coprocessor(copr_req(&codec, &[], &[], false, TimeoutBudget::empty()))
      .await
      .expect_err("descending copr task must fail when the next region is missing");
    assert!(
      matches!(err, KvError::RegionError(_)),
      "unexpected copr gap error: {err:?}"
    );
    assert_eq!(
      store.range_li.borrow().len(),
      1,
      "only the tail region was dispatched"
    );
    let range = store.range_li.borrow()[0].clone();
    assert_eq!(range.0, mid);
    assert_eq!(range.1, end);

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_desc_copr_single_page_second_page_timeout_fails() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(27);
    let mid = codec.pack_key(b"m");
    let end = codec.end_key().to_vec();
    let store = spawn_copr_store().await?;
    let r2 = pd_region(702, &mid, &[], 1, true);
    let mid_calls = Rc::new(Cell::new(0_usize));
    let pd_mid_key = encode(&mid);
    let pd_mid_calls = Rc::clone(&mid_calls);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r2 = r2.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            if req.region_key == mid_key {
              pd_mid_calls.set(pd_mid_calls.get() + 1);
              Box::pin(async move {
                sleep(Duration::from_secs(1)).await;
                PdReply::Region(Some(r2))
              })
            } else {
              Box::pin(async move { PdReply::Region(Some(r2)) })
            }
          }
          PdRequest::Scan(_) => Box::pin(async move { PdReply::Scan(Vec::new()) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));

    let first = client
      .coprocessor(copr_req(&codec, &[], &[], true, TimeoutBudget::empty()))
      .await?;
    let next = first
      .next_range
      .expect("first page must report the unread remainder");
    assert_eq!(next.start, mid);
    assert_eq!(next.end, end);

    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(150)),
      None,
      None,
    );
    let err = client
      .coprocessor(copr_req(&codec, &[], b"m", true, budget))
      .await
      .expect_err("second page timeout must not complete the stream");
    assert!(
      matches!(err, KvError::Timeout(TimeoutKind::Statement)),
      "unexpected second-page error: {err:?}"
    );
    assert_eq!(mid_calls.get(), 1);

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
