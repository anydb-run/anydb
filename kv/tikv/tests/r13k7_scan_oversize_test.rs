//! r13k7: region scans share one oversized-response state transition.
//!
//! Ascending and descending region scans both halve the request row limit
//! after an oversized response, keep the same failed cursor, return one
//! explicit error when a single row still does not fit, and leave the cap
//! unchanged for other failures. Byte-bounded scans route through the same
//! region request layer.

use hio::{Runtime, tcp::listen};
#[path = "support/batch_h2.rs"]
pub mod batch_h2;
pub mod support;

use std::{
  cell::RefCell,
  error::Error,
  future::Future,
  net::Ipv4Addr,
  pin::Pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, GrpcCompressionCfg, GrpcError, H2Cfg};
use anydb_kv::{
  KeyspaceCodec, KvClient, KvError, PdClient, ReadMode, RetryCfg, ScanReq, TiKvClient,
  TiKvTransport,
};
use anydb_kv_proto::{
  kvrpcpb::{self, KeyError, ScanResponse},
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetRegionRequest, GetRegionResponse,
    GetStoreRequest, GetStoreResponse, PdRegion,
  },
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use batch_h2::{MockBatchStore, ok_batch_resp, spawn_batch_store};
use hio::{Either, IoError, IoResult, JoinHandle, chan::oneshot, select, try_spawn_local};
use hipstr::LocalHipStr;
use prost::Message;
use support::{
  H2Server, decode_query_region, encode, ok_header, query_region_resp, send_query_reply, send_unary,
};

type TestResult = Result<(), Box<dyn Error>>;
type RawRow = (Vec<u8>, Vec<u8>);
type Dataset = Vec<RawRow>;
type LimitLog = RefCell<Vec<ScanLogEntry>>;

const SCAN_REQ_BYTE_MAX: usize = 1 << 20;
const SCAN_KEY_BYTE_MAX: usize = 8 * 1024;
const SCAN_RESPONSE_TOO_LARGE: &str =
  "scan response exceeds the gRPC message size limit at one row";

#[derive(Clone, Debug)]
struct ScanLogEntry {
  limit: u32,
  start_key: Vec<u8>,
  end_key: Vec<u8>,
}

type PdFuture = Pin<Box<dyn Future<Output = PdReply>>>;
type PdHandler = Rc<dyn Fn(PdRequest) -> PdFuture>;

enum PdRequest {
  Region,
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

async fn bootstrap_channel_with_cfg(
  cfg: H2Cfg,
) -> Result<
  (
    GrpcChannel,
    oneshot::OneshotTx<()>,
    JoinHandle<IoResult<()>>,
  ),
  Box<dyn Error>,
> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let sock_addr = listener.local_addr()?;
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let (stream, _peer) = listener.accept().await?;
    let (rx, tx) = stream.into_split();
    H2Server::new(rx, tx).handshake().await?;
    let _ = stop_rx.await;
    Ok::<(), IoError>(())
  })?;
  let channel = GrpcChannel::connect("127.0.0.1", sock_addr.port(), cfg).await?;
  Ok((channel, stop_tx, task))
}

async fn spawn_route_pd(
  store_addr: String,
  handler: PdHandler,
  store_cfg: H2Cfg,
) -> Result<RoutePd, Box<dyn Error>> {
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
        let region_li = match handler(PdRequest::Region).await {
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
      } else if GetRegionRequest::decode(raw.as_slice()).is_ok() {
        let pd_region = match handler(PdRequest::Region).await {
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
  let (boot_ch, boot_stop, boot_task) = bootstrap_channel_with_cfg(store_cfg).await?;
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
  KeyspaceCodec::new(
    KeyspaceId::new(id).expect("valid keyspace id"),
    &format!("ks_r13k7_{id}"),
  )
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

fn scan_req(begin: &[u8], end: &[u8], limit: u32) -> ScanReq {
  ScanReq {
    begin: begin.to_vec(),
    end: end.to_vec(),
    limit,
    ts: 10,
    mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r13k7"),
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

fn small_decode_cfg(max_decode_byte_cnt: usize) -> H2Cfg {
  H2Cfg {
    compression: GrpcCompressionCfg {
      max_decode_byte_cnt,
      ..GrpcCompressionCfg::default()
    },
    ..H2Cfg::default()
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
      value: if scan.key_only { Vec::new() } else { value },
      ..kvrpcpb::KvPair::default()
    })
    .collect()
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

fn spawn_scan_store(
  dataset: Rc<Dataset>,
  log: Rc<LimitLog>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      log.borrow_mut().push(ScanLogEntry {
        limit: scan.limit,
        start_key: scan.start_key.clone(),
        end_key: scan.end_key.clone(),
      });
      let pair_li = scan_rows(&dataset, scan);
      scan_batch_resp(&req, pair_li)
    })
  }))
}

fn spawn_pair_error_store(log: Rc<LimitLog>) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let log = Rc::clone(&log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      log.borrow_mut().push(ScanLogEntry {
        limit: scan.limit,
        start_key: scan.start_key.clone(),
        end_key: scan.end_key.clone(),
      });
      let row = kvrpcpb::KvPair {
        error: Some(Box::new(KeyError {
          retryable: "conflict".into(),
          ..KeyError::default()
        })),
        ..kvrpcpb::KvPair::default()
      };
      scan_batch_resp(&req, vec![row])
    })
  }))
}

async fn single_region_client(
  codec: KeyspaceCodec,
  store: MockBatchStore,
  region_id: u64,
  store_cfg: H2Cfg,
) -> Result<(TiKvClient, RoutePd, MockBatchStore), Box<dyn Error>> {
  let region = pd_region(region_id, &[], &[], 1);
  let pd = spawn_route_pd(
    store.addr.clone(),
    Rc::new(move |req| {
      let region = region.clone();
      match req {
        PdRequest::Region => Box::pin(async move { PdReply::Region(Some(Box::new(region))) }),
        PdRequest::Scan => Box::pin(async move { PdReply::Scan(vec![region]) }),
      }
    }),
    store_cfg,
  )
  .await?;
  let client = pd
    .transport
    .client_for(codec)
    .with_retry_cfg(fast_retry_cfg(3));
  Ok((client, pd, store))
}

fn row(idx: usize, byte_len: usize) -> (Vec<u8>, Vec<u8>) {
  let key = format!("{idx:08}").into_bytes();
  (key, vec![b'v'; byte_len])
}

fn physical(codec: &KeyspaceCodec, rows: &[RawRow]) -> Rc<Dataset> {
  Rc::new(
    rows
      .iter()
      .map(|(key, value)| (codec.pack_key(key), value.clone()))
      .collect(),
  )
}

fn limits(log: &LimitLog) -> Vec<u32> {
  log.borrow().iter().map(|entry| entry.limit).collect()
}

fn assert_limited_after_halving(log: &LimitLog) {
  let limit_li = limits(log);
  assert_eq!(&limit_li[..4], &[40, 20, 10, 5], "limits: {limit_li:?}");
  assert!(
    limit_li[3..].iter().all(|limit| *limit == 5),
    "limits after halving: {limit_li:?}"
  );
}

#[test]
fn r13k7_region_scan_oversize_halves_and_keeps_cursor_both_directions() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    for (idx, reverse) in [false, true].into_iter().enumerate() {
      let codec = test_codec(90 + idx as u32);
      let rows: Vec<_> = (0..40).map(|row_idx| row(row_idx, 1_024)).collect();
      let dataset = physical(&codec, &rows);
      let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
      let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&log))?;
      let (client, pd, store) =
        single_region_client(codec, store, 900 + idx as u64, small_decode_cfg(8 * 1024)).await?;
      let out = if reverse {
        client.scan_reverse(scan_req(&[], &[], 40)).await?
      } else {
        client.scan(scan_req(&[], &[], 40)).await?
      };
      let expected = if reverse {
        rows.iter().cloned().rev().collect::<Vec<_>>()
      } else {
        rows.clone()
      };
      assert_eq!(out, expected);
      assert_limited_after_halving(&log);
      let entry_li = log.borrow().clone();
      assert_eq!(entry_li.len(), 11, "requests: {entry_li:?}");
      for entry in &entry_li[..4] {
        assert_eq!(entry.start_key, entry_li[0].start_key);
        assert_eq!(entry.end_key, entry_li[0].end_key);
      }
      if reverse {
        assert!(entry_li[4].start_key < entry_li[0].start_key);
      } else {
        assert!(entry_li[4].start_key > entry_li[0].start_key);
      }
      pd.shutdown().await;
      store.shutdown().await;
    }
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k7_one_row_oversize_returns_single_explicit_error_both_directions() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    for (idx, reverse) in [false, true].into_iter().enumerate() {
      let codec = test_codec(92 + idx as u32);
      let rows = vec![row(0, 16 * 1024)];
      let dataset = physical(&codec, &rows);
      let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
      let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&log))?;
      let (client, pd, store) =
        single_region_client(codec, store, 910 + idx as u64, small_decode_cfg(4 * 1024)).await?;
      let result = if reverse {
        client.scan_reverse(scan_req(&[], &[], 40)).await
      } else {
        client.scan(scan_req(&[], &[], 40)).await
      };
      let error = result.expect_err("one-row response above the limit must fail");
      assert!(
        matches!(
          error,
          KvError::Grpc(GrpcError::Protocol(msg)) if msg == SCAN_RESPONSE_TOO_LARGE
        ),
        "unexpected error: {error:?}"
      );
      assert_eq!(limits(&log), vec![40, 20, 10, 5, 2, 1]);
      pd.shutdown().await;
      store.shutdown().await;
    }
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k7_non_oversize_error_does_not_halve_both_directions() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    for (idx, reverse) in [false, true].into_iter().enumerate() {
      let codec = test_codec(94 + idx as u32);
      let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
      let store = spawn_pair_error_store(Rc::clone(&log))?;
      let (client, pd, store) =
        single_region_client(codec, store, 920 + idx as u64, small_decode_cfg(8 * 1024)).await?;
      let result = if reverse {
        client.scan_reverse(scan_req(&[], &[], 40)).await
      } else {
        client.scan(scan_req(&[], &[], 40)).await
      };
      let error = result.expect_err("key conflict must fail the scan");
      assert!(
        matches!(error, KvError::Conflict),
        "unexpected error: {error:?}"
      );
      assert_eq!(limits(&log), vec![40]);
      pd.shutdown().await;
      store.shutdown().await;
    }
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k7_byte_scan_pages_preserve_legacy_budget_contract() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(96);
    let rows: Vec<_> = (0..100).map(|idx| row(idx, 100)).collect();
    let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(physical(&codec, &rows), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 930, H2Cfg::default()).await?;
    let out = client.scan_byte(scan_req(&[], &[], 100), 108 * 10).await?;
    assert_eq!(out.len(), 10);
    assert!(
      out
        .iter()
        .all(|(key, value)| key.len() + value.len() == 108)
    );
    assert_eq!(limits(&log), vec![100]);
    pd.shutdown().await;
    store.shutdown().await;

    let codec = test_codec(97);
    let mut rows = vec![row(0, 2)];
    rows.extend((1..20).map(|idx| row(idx, 1_000)));
    let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(physical(&codec, &rows), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 931, H2Cfg::default()).await?;
    let out = client.scan_byte(scan_req(&[], &[], 100), 2_500).await?;
    assert_eq!(out.len(), 3);
    assert_eq!(out[0].1.len(), 2);
    assert_eq!(out[1].1.len(), 1_000);
    assert_eq!(out[2].1.len(), 1_000);
    assert_eq!(limits(&log), vec![100]);
    pd.shutdown().await;
    store.shutdown().await;

    let codec = test_codec(98);
    let rows = vec![row(0, 4_000), row(1, 10)];
    let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(physical(&codec, &rows), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 932, H2Cfg::default()).await?;
    let out = client.scan_byte(scan_req(&[], &[], 100), 1_000).await?;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].1.len(), 4_000);
    assert_eq!(limits(&log), vec![100]);
    pd.shutdown().await;
    store.shutdown().await;

    let codec = test_codec(99);
    let rows = vec![row(0, 100), row(1, 100_000), row(2, 10)];
    let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(physical(&codec, &rows), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 933, H2Cfg::default()).await?;
    let page1 = client.scan_byte(scan_req(&[], &[], 100), 1_000).await?;
    assert_eq!(page1.len(), 1);
    assert_eq!(page1[0].0, row(0, 0).0);
    let mut req2 = scan_req(&[], &[], 100);
    req2.begin = page1[0].0.clone();
    req2.begin.push(0);
    let page2 = client.scan_byte(req2, 1_000).await?;
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].0, row(1, 0).0);
    assert_eq!(page2[0].1.len(), 100_000);
    let mut req3 = scan_req(&[], &[], 100);
    req3.begin = page2[0].0.clone();
    req3.begin.push(0);
    let page3 = client.scan_byte(req3, 1_000).await?;
    assert_eq!(page3, vec![row(2, 10)]);
    assert_eq!(limits(&log), vec![100, 100, 100]);
    pd.shutdown().await;
    store.shutdown().await;

    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k7_key_scan_uses_proven_key_width_bound() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let expected_limit = u32::try_from((SCAN_REQ_BYTE_MAX - 4 * 1024) / (SCAN_KEY_BYTE_MAX + 64))
      .expect("limit fits u32");
    let codec = test_codec(100);
    let mut key_li: Vec<Vec<u8>> = (0..200)
      .map(|idx| format!("{idx:08}").into_bytes())
      .collect();
    key_li.extend((200..300).map(|idx| {
      let mut key = format!("{idx:08}").into_bytes();
      key.resize(SCAN_KEY_BYTE_MAX, b'k');
      key
    }));
    let dataset = Rc::new(
      key_li
        .iter()
        .map(|key| (codec.pack_key(key), Vec::new()))
        .collect::<Dataset>(),
    );
    let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 940, H2Cfg::default()).await?;
    let page = client
      .scan_key_byte(scan_req(&[], &[], 300), SCAN_REQ_BYTE_MAX)
      .await?;
    let limit_li = limits(&log);
    assert_eq!(limit_li[0], expected_limit);
    assert!(limit_li.iter().all(|limit| *limit <= expected_limit));
    assert_eq!(page.key_li.len(), key_li.len());
    let byte_cnt: usize = page.key_li.iter().map(Vec::len).sum();
    assert!(byte_cnt <= SCAN_REQ_BYTE_MAX);
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r13k7_byte_scan_oversize_halves_through_region_routing() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(101);
    let rows: Vec<_> = (0..40).map(|idx| row(idx, 1_024)).collect();
    let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(physical(&codec, &rows), Rc::clone(&log))?;
    let (client, pd, store) =
      single_region_client(codec, store, 950, small_decode_cfg(8 * 1024)).await?;
    let out = client.scan_byte(scan_req(&[], &[], 40), usize::MAX).await?;
    assert_eq!(out, rows);
    assert_limited_after_halving(&log);
    pd.shutdown().await;
    store.shutdown().await;

    let codec = test_codec(102);
    let rows = vec![row(0, 16 * 1024)];
    let log: Rc<LimitLog> = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(physical(&codec, &rows), Rc::clone(&log))?;
    let (client, pd, store) =
      single_region_client(codec, store, 951, small_decode_cfg(4 * 1024)).await?;
    let error = client
      .scan_byte(scan_req(&[], &[], 40), usize::MAX)
      .await
      .expect_err("one-row response above the limit must fail");
    assert!(
      matches!(
        error,
        KvError::Grpc(GrpcError::Protocol(msg)) if msg == SCAN_RESPONSE_TOO_LARGE
      ),
      "unexpected error: {error:?}"
    );
    assert_eq!(limits(&log), vec![40, 20, 10, 5, 2, 1]);
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
