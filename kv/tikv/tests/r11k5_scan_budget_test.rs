//! r11k5: region scan packets stay within the byte budget, compute request
//! rows from proven key width, and expose a single-row oversized contract.

use hio::{Runtime, tcp::listen};
#[path = "support/batch_h2.rs"]
pub mod batch_h2;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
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
  errorpb,
  kvrpcpb::{self, KeyError, LockInfo, ScanResponse},
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetRegionRequest, GetRegionResponse,
    GetStoreRequest, GetStoreResponse, PdRegion,
  },
  tikvpb::{BatchResp, batch_req, batch_resp},
};
use batch_h2::{MockBatchStore, ok_batch_resp, spawn_batch_store};
use hio::{Either, IoResult, JoinHandle, chan::oneshot, select, try_spawn_local};
use hipstr::LocalHipStr;
use prost::Message;
use support::{H2Server, bootstrap_channel, encode, ok_header, send_unary};

type TestResult = Result<(), Box<dyn Error>>;
type PairLi = Vec<(Vec<u8>, Vec<u8>)>;
type WidthRowLi = Vec<(Vec<u8>, usize)>;

/// Key and value byte budget of one region scan request.
const SCAN_REQ_BYTE_MAX: usize = 1 << 20;
/// Fixed row batch of a value scan request.
const SCAN_REQ_ROW_MAX: u32 = 256;
/// Proven physical key width ceiling enforced by TiKV.
const SCAN_KEY_BYTE_MAX: usize = 8 * 1024;
/// Conservative per-request row count for a key-only scan.
const KEY_REQ_ROW_MAX: u32 = (SCAN_REQ_BYTE_MAX as u32 - 4 * 1024) / (SCAN_KEY_BYTE_MAX as u32 + 64);

#[derive(Clone, Debug)]
struct ScanPacket {
  region_id: u64,
  limit: u32,
  key_only: bool,
  reverse: bool,
  row_cnt: usize,
  row_byte: usize,
  resp_byte: usize,
}

#[derive(Default)]
struct ScanLog {
  packet_li: RefCell<Vec<ScanPacket>>,
  peak_packet_byte: Cell<usize>,
  peak_page_byte: Cell<usize>,
}

impl ScanLog {
  fn push(&self, packet: ScanPacket) {
    if packet.resp_byte > self.peak_packet_byte.get() {
      self.peak_packet_byte.set(packet.resp_byte);
    }
    self.packet_li.borrow_mut().push(packet);
  }

  fn records(&self) -> Vec<ScanPacket> {
    self.packet_li.borrow().clone()
  }
}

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
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      let header = Some(ok_header());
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
          PdReply::Region(region) => region.map(|region| *region),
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
  KeyspaceCodec::new(
    KeyspaceId::new(id).expect("valid keyspace id"),
    &format!("ks_r11k5_{id}"),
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

fn scan_req(begin: &[u8], end: &[u8], limit: u32) -> ScanReq {
  ScanReq {
    begin: begin.to_vec(),
    end: end.to_vec(),
    limit,
    ts: 10,
    mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r11k5"),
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

fn scan_rows(dataset: &PairLi, scan: &kvrpcpb::ScanRequest) -> Vec<kvrpcpb::KvPair> {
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

fn record_scan_resp(
  log: &Rc<ScanLog>,
  scan: &kvrpcpb::ScanRequest,
  resp: ScanResponse,
) -> BatchResp {
  let row_byte = resp
    .pair_li
    .iter()
    .map(|pair| pair.key.len().saturating_add(pair.value.len()))
    .sum();
  let resp_byte = resp.encoded_len();
  log.push(ScanPacket {
    region_id: scan.context.as_ref().map_or(0, |ctx| ctx.region_id),
    limit: scan.limit,
    key_only: scan.key_only,
    reverse: scan.reverse,
    row_cnt: resp.pair_li.len(),
    row_byte,
    resp_byte,
  });
  BatchResp {
    cmd: Some(batch_resp::Cmd::Scan(resp)),
  }
}

fn spawn_scan_store(
  dataset: Rc<PairLi>,
  log: Rc<ScanLog>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      let pair_li = scan_rows(&dataset, scan);
      let resp = ScanResponse {
        pair_li,
        ..ScanResponse::default()
      };
      record_scan_resp(&log, scan, resp)
    })
  }))
}

fn spawn_row_capped_scan_store(
  dataset: Rc<PairLi>,
  log: Rc<ScanLog>,
  row_max: usize,
) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      let mut pair_li = scan_rows(&dataset, scan);
      pair_li.truncate(row_max);
      let resp = ScanResponse {
        pair_li,
        ..ScanResponse::default()
      };
      record_scan_resp(&log, scan, resp)
    })
  }))
}

fn spawn_split_retry_store(
  dataset: Rc<PairLi>,
  log: Rc<ScanLog>,
  current_region_li: Vec<Region>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  let first = Rc::new(Cell::new(true));
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    let first = Rc::clone(&first);
    let current_region_li = current_region_li.clone();
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      if first.replace(false) {
        let resp = ScanResponse {
          region_error: Some(Box::new(errorpb::Error {
            epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
              current_region_li,
            })),
            ..errorpb::Error::default()
          })),
          ..ScanResponse::default()
        };
        return record_scan_resp(&log, scan, resp);
      }
      let pair_li = scan_rows(&dataset, scan);
      let resp = ScanResponse {
        pair_li,
        ..ScanResponse::default()
      };
      record_scan_resp(&log, scan, resp)
    })
  }))
}

fn spawn_lock_retry_store(
  dataset: Rc<PairLi>,
  log: Rc<ScanLog>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  let first = Rc::new(Cell::new(true));
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    let first = Rc::clone(&first);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      if first.replace(false) {
        let mut rows = scan_rows(&dataset, scan);
        let key = rows.first().map_or_else(Vec::new, |row| row.key.clone());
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
        rows.clear();
        return record_scan_resp(
          &log,
          scan,
          ScanResponse {
            pair_li: vec![lock],
            ..ScanResponse::default()
          },
        );
      }
      let pair_li = scan_rows(&dataset, scan);
      record_scan_resp(
        &log,
        scan,
        ScanResponse {
          pair_li,
          ..ScanResponse::default()
        },
      )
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

fn pair_byte(pair_li: &PairLi) -> usize {
  pair_li
    .iter()
    .map(|(key, value)| key.len().saturating_add(value.len()))
    .sum()
}

fn logical_keys(pair_li: &PairLi) -> Vec<Vec<u8>> {
  pair_li.iter().map(|(key, _)| key.clone()).collect()
}

fn assert_bounded_packets(packet_li: &[ScanPacket]) {
  assert!(!packet_li.is_empty(), "at least one scan packet is expected");
  for packet in packet_li {
    assert!(
      packet.limit >= 1 && packet.limit <= SCAN_REQ_ROW_MAX,
      "every value scan packet must respect the fixed row batch: {packet:?}"
    );
    assert!(
      packet.row_cnt <= packet.limit as usize,
      "a packet cannot carry more rows than requested: {packet:?}"
    );
  }
}

async fn collect_scan_byte(
  client: &TiKvClient,
  begin: &[u8],
  end: &[u8],
  limit: u32,
  byte_max: usize,
  log: &ScanLog,
) -> Result<PairLi, Box<dyn Error>> {
  let mut cursor = begin.to_vec();
  let mut all = Vec::new();
  loop {
    let page = client
      .scan_byte(scan_req(&cursor, end, limit), byte_max)
      .await?;
    if page.is_empty() {
      break;
    }
    let page_byte = pair_byte(&page);
    if page_byte > log.peak_page_byte.get() {
      log.peak_page_byte.set(page_byte);
    }
    assert!(
      page.len() <= 1 || page_byte <= byte_max,
      "ordinary byte page carried {page_byte} bytes over {byte_max}: {page:?}"
    );
    let last = page.last().expect("page nonempty").0.clone();
    all.extend(page);
    cursor = last;
    cursor.push(0);
  }
  Ok(all)
}

async fn collect_key_byte(
  client: &TiKvClient,
  begin: &[u8],
  end: &[u8],
  limit: u32,
  byte_max: usize,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let mut cursor = begin.to_vec();
  let mut all = Vec::new();
  loop {
    let page = client
      .scan_key_byte(scan_req(&cursor, end, limit), byte_max)
      .await?;
    if page.key_li.is_empty() {
      break;
    }
    let page_byte: usize = page.key_li.iter().map(Vec::len).sum();
    assert!(
      page_byte <= byte_max,
      "key-only page carried {page_byte} bytes over {byte_max}"
    );
    let last = page.key_li.last().expect("page nonempty").clone();
    all.extend(page.key_li);
    cursor = last;
    cursor.push(0);
    if !page.has_more {
      break;
    }
  }
  Ok(all)
}

#[test]
fn r11k5_value_scans_bound_each_packet_without_history() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cases: [(&str, WidthRowLi); 2] = [
      (
        "wide_first",
        (0..30).map(|idx| (format!("w{idx:03}").into_bytes(), 64 * 1024)).collect(),
      ),
      (
        "narrow_to_wide",
        (0..30)
          .map(|idx| {
            let value_byte = if idx < 15 { 32 } else { 64 * 1024 };
            (format!("n{idx:03}").into_bytes(), value_byte)
          })
          .collect(),
      ),
    ];
    for (idx, (name, rows)) in cases.into_iter().enumerate() {
      let codec = test_codec(70 + idx as u32);
      let logical: Rc<PairLi> = Rc::new(
        rows
          .iter()
          .map(|(key, value_byte)| (key.clone(), vec![b'v'; *value_byte]))
          .collect(),
      );
      let dataset = Rc::new(
        logical
          .iter()
          .map(|(key, value)| (codec.pack_key(key), value.clone()))
          .collect::<PairLi>(),
      );
      let log = Rc::new(ScanLog::default());
      let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&log))?;
      let (client, pd, store) = single_region_client(codec, store, 700 + idx as u64).await?;
      let out = client.scan(scan_req(&[], &[], u32::MAX)).await?;
      assert_eq!(
        logical_keys(&out),
        logical.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
        "{name}: every row must be returned exactly once"
      );
      let packet_li = log.records();
      assert!(
        packet_li
          .iter()
          .all(|packet| packet.limit == SCAN_REQ_ROW_MAX),
        "{name}: unbounded value scans must request the fixed batch: {packet_li:?}"
      );
      assert_eq!(packet_li.len(), 1, "{name}: one batch covers the range");
      assert_bounded_packets(&packet_li);
      pd.shutdown().await;
      store.shutdown().await;
    }
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r11k5_byte_scan_single_oversized_row_contract_preserves_order() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(72);
    let oversized_byte = 1_536 * 1024;
    let mut rows: PairLi = (0..10)
      .map(|idx| (format!("k{idx:03}").into_bytes(), vec![b's'; 128]))
      .collect();
    rows.push((b"k010".to_vec(), vec![b'X'; oversized_byte]));
    rows.extend(
      (11..21).map(|idx| (format!("k{idx:03}").into_bytes(), vec![b's'; 128])),
    );
    let logical = Rc::new(rows);
    let dataset = Rc::new(
      logical
        .iter()
        .map(|(key, value)| (codec.pack_key(key), value.clone()))
        .collect::<PairLi>(),
    );
    let log = Rc::new(ScanLog::default());
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 720).await?;
    let page_max = 64 * 1024;
    let out = collect_scan_byte(&client, &[], &[], u32::MAX, page_max, &log).await?;
    assert_eq!(
      logical_keys(&out),
      logical.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>()
    );
    let oversized_page = out
      .iter()
      .filter(|(_, value)| value.len() > page_max)
      .count();
    assert_eq!(oversized_page, 1, "the oversized row must be returned once");
    assert!(
      log.peak_page_byte.get() >= oversized_byte,
      "peak page bytes must include the oversized row"
    );
    let packet_li = log.records();
    assert_bounded_packets(&packet_li);
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r11k5_cross_region_retry_and_reverse_preserve_every_key_once() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(73);
    let rows: PairLi = (0..30)
      .map(|idx| (format!("m{idx:03}").into_bytes(), vec![b'r'; 256]))
      .collect();
    let logical = Rc::new(rows);
    let dataset = Rc::new(
      logical
        .iter()
        .map(|(key, value)| (codec.pack_key(key), value.clone()))
        .collect::<PairLi>(),
    );
    let mid = codec.pack_key(b"m015");
    let r1 = pd_region(731, &[], &mid, 1);
    let r2 = pd_region(732, &mid, &[], 1);
    let current_region_li = vec![
      pb_region(731, &[], &mid, 1),
      pb_region(732, &mid, &[], 1),
    ];
    let log = Rc::new(ScanLog::default());
    let store = spawn_split_retry_store(
      Rc::clone(&dataset),
      Rc::clone(&log),
      current_region_li,
    )?;
    let mid_key = encode(&mid);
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
          PdRequest::Scan => Box::pin(async move { PdReply::Scan(vec![r1, r2]) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg(3));
    let forward = client.scan(scan_req(&[], &[], u32::MAX)).await?;
    assert_eq!(
      logical_keys(&forward),
      logical.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
      "cross-region retry must not drop or duplicate any key"
    );
    let forward_packets = log.records();
    assert!(
      forward_packets
        .iter()
        .all(|packet| packet.limit == SCAN_REQ_ROW_MAX),
      "forward value scan must request the fixed batch: {forward_packets:?}"
    );
    let seen_cnt: usize = forward_packets.iter().map(|packet| packet.row_cnt).sum();
    assert_eq!(seen_cnt, logical.len(), "retry must not fetch rows twice");
    let region_set: BTreeSet<u64> = forward_packets
      .iter()
      .map(|packet| packet.region_id)
      .collect();
    assert!(
      region_set.contains(&731) && region_set.contains(&732),
      "scan must cross both regions: {region_set:?}"
    );

    log.packet_li.borrow_mut().clear();
    let reverse = client
      .scan_reverse(scan_req(&[], &[], u32::MAX))
      .await?;
    let mut want_reverse = logical
      .iter()
      .map(|(key, _)| key.clone())
      .collect::<Vec<_>>();
    want_reverse.reverse();
    assert_eq!(logical_keys(&reverse), want_reverse);
    let reverse_packets = log.records();
    assert!(
      reverse_packets
        .iter()
        .all(|packet| packet.limit == SCAN_REQ_ROW_MAX && packet.reverse),
      "reverse value scan must request the fixed batch: {reverse_packets:?}"
    );
    let reverse_seen: usize = reverse_packets.iter().map(|packet| packet.row_cnt).sum();
    assert_eq!(reverse_seen, logical.len());
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r11k5_key_only_scan_uses_proven_key_bound_and_reverse_matches() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(74);
    let mut logical: PairLi = (0..200)
      .map(|idx| (format!("{idx:06}").into_bytes(), vec![b'v'; 32]))
      .collect();
    logical.extend((200..300).map(|idx| {
      let mut key = format!("{idx:06}").into_bytes();
      key.resize(SCAN_KEY_BYTE_MAX - codec.prefix().len(), b'k');
      (key, vec![b'v'; 32])
    }));
    let dataset = Rc::new(
      logical
        .iter()
        .map(|(key, value)| (codec.pack_key(key), value.clone()))
        .collect::<PairLi>(),
    );
    let log = Rc::new(ScanLog::default());
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 740).await?;

    let key_li = client.scan_key(scan_req(&[], &[], 300)).await?;
    assert_eq!(
      key_li,
      logical.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>()
    );
    let key_packets = log.records();
    assert!(
      key_packets
        .iter()
        .all(|packet| packet.key_only && !packet.reverse && packet.limit <= KEY_REQ_ROW_MAX),
      "key-only scans must use the proven key bound: {key_packets:?}"
    );
    assert_eq!(
      key_packets[0].limit, KEY_REQ_ROW_MAX,
      "first request must be computed from the proven bound, not observed rows"
    );
    assert!(
      key_packets
        .iter()
        .all(|packet| packet.row_byte <= SCAN_REQ_BYTE_MAX),
      "key-only packets must stay inside the byte budget: {key_packets:?}"
    );

    log.packet_li.borrow_mut().clear();
    let reverse_key_li = client
      .scan_key_reverse(scan_req(&[], &[], 300))
      .await?;
    let mut want_reverse = key_li.clone();
    want_reverse.reverse();
    assert_eq!(reverse_key_li, want_reverse);
    let reverse_packets = log.records();
    assert!(
      reverse_packets
        .iter()
        .all(|packet| packet.key_only && packet.reverse && packet.limit <= KEY_REQ_ROW_MAX),
      "reverse key-only scans must share the proven bound: {reverse_packets:?}"
    );

    log.packet_li.borrow_mut().clear();
    let byte_max = 100 * 1024;
    let byte_key_li = collect_key_byte(&client, &[], &[], u32::MAX, byte_max).await?;
    assert_eq!(byte_key_li, key_li);
    let byte_packets = log.records();
    assert!(
      byte_packets
        .iter()
        .all(|packet| packet.key_only && packet.row_byte <= byte_max),
      "key-only byte packets must stay inside the page budget: {byte_packets:?}"
    );
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r11k5_lock_retry_resumes_without_losing_or_duplicating_rows() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(75);
    let logical: PairLi = (0..5)
      .map(|idx| (format!("l{idx:03}").into_bytes(), vec![b'v'; 64]))
      .collect();
    let dataset = Rc::new(
      logical
        .iter()
        .map(|(key, value)| (codec.pack_key(key), value.clone()))
        .collect::<PairLi>(),
    );
    let log = Rc::new(ScanLog::default());
    let store = spawn_lock_retry_store(Rc::clone(&dataset), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 750).await?;
    let out = client.scan(scan_req(&[], &[], u32::MAX)).await?;
    assert_eq!(
      logical_keys(&out),
      logical.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(),
      "lock retry must preserve every key exactly once"
    );
    let packet_li = log.records();
    assert!(
      packet_li
        .iter()
        .all(|packet| packet.limit == SCAN_REQ_ROW_MAX),
      "value scan after lock retry must still request the fixed batch: {packet_li:?}"
    );
    let fetched_rows: usize = packet_li.iter().map(|packet| packet.row_cnt).sum();
    assert_eq!(
      fetched_rows,
      logical.len() + 1,
      "only the locked probe row may be fetched twice"
    );
    assert_eq!(
      packet_li.iter().map(|packet| packet.row_cnt).max(),
      Some(logical.len()),
      "the retried packet returns the remaining rows: {packet_li:?}"
    );
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r12k3_small_value_scan_batches_requests() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(76);
    let logical = Rc::new(
      (0..1024)
        .map(|idx| (format!("s{idx:06}").into_bytes(), vec![b'v'; 16]))
        .collect::<PairLi>(),
    );
    let dataset = Rc::new(
      logical
        .iter()
        .map(|(key, value)| (codec.pack_key(key), value.clone()))
        .collect::<PairLi>(),
    );
    let log = Rc::new(ScanLog::default());
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 760).await?;
    let out = client.scan(scan_req(&[], &[], 1024)).await?;
    assert_eq!(logical_keys(&out), logical.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>());
    let packet_li = log.records();
    let request_max = 1024_usize.div_ceil(SCAN_REQ_ROW_MAX as usize);
    assert!(
      packet_li.len() <= request_max,
      "1024 rows must take at most {request_max} requests: {packet_li:?}"
    );
    assert_bounded_packets(&packet_li);
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r12k3_large_value_scan_pages_single_rows_within_request_bound() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(77);
    let row_byte = 2 * 1024 * 1024;
    let logical = Rc::new(
      (0..8)
        .map(|idx| (format!("b{idx:03}").into_bytes(), vec![b'v'; row_byte]))
        .collect::<PairLi>(),
    );
    let dataset = Rc::new(
      logical
        .iter()
        .map(|(key, value)| (codec.pack_key(key), value.clone()))
        .collect::<PairLi>(),
    );
    let log = Rc::new(ScanLog::default());
    let store = spawn_row_capped_scan_store(Rc::clone(&dataset), Rc::clone(&log), 1)?;
    let (client, pd, store) = single_region_client(codec, store, 770).await?;
    let mut cursor = Vec::new();
    let mut out = Vec::new();
    while out.len() < logical.len() {
      let page = client
        .scan_byte(scan_req(&cursor, &[], u32::MAX), SCAN_REQ_BYTE_MAX)
        .await?;
      assert!(!page.is_empty(), "page must make progress");
      let page_byte = pair_byte(&page);
      assert!(
        page.len() <= 1 || page_byte <= SCAN_REQ_BYTE_MAX,
        "ordinary byte page carried {page_byte} bytes over {SCAN_REQ_BYTE_MAX}: {page:?}"
      );
      let last = page.last().expect("page nonempty").0.clone();
      out.extend(page);
      cursor = last;
      cursor.push(0);
    }
    assert_eq!(
      logical_keys(&out),
      logical.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>()
    );
    assert!(out.iter().all(|(_, value)| value.len() == row_byte));
    let packet_li = log.records();
    assert!(
      packet_li.len() <= logical.len(),
      "each oversized row must cost at most one request: {packet_li:?}"
    );
    assert_bounded_packets(&packet_li);
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
