//! Reverse route resolution regressions (r8k1).
//!
//! A descending scan must prove `region.start < upper <= region.end` at every
//! non-empty remaining step, including when a region crosses the keyspace end
//! or when `upper` lands exactly on a region boundary. Missing routes, gaps and
//! second-page timeouts must fail explicitly instead of returning partial rows
//! as a complete result.

#[path = "r8k1_reverse_route_test/route_case.rs"]
mod route_case;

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
use support::{
  H2Server, bootstrap_channel, decode_query_region, encode, ok_header, query_region_resp,
  send_query_reply, send_unary,
};

type TestResult = Result<(), Box<dyn Error>>;
type RawRow = (Vec<u8>, Vec<u8>);
type Dataset = Vec<RawRow>;
type SharedRowLog = Rc<RefCell<Vec<RawRow>>>;

type PdFuture = Pin<Box<dyn Future<Output = PdReply>>>;
type PdHandler = Rc<dyn Fn(PdRequest) -> PdFuture>;

enum PdRequest {
  Region(GetRegionRequest),
  Scan(BatchScanRegionsRequest),
}

enum PdReply {
  Region(Option<Box<PdRegion>>),
  Scan(Vec<PdRegion>),
}

fn region_reply(region: Option<PdRegion>) -> PdReply {
  PdReply::Region(region.map(Box::new))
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
        let key = qreq
          .key_li
          .first()
          .or_else(|| qreq.prev_key_li.first())
          .cloned()
          .unwrap_or_default();
        let first_req = PdRequest::Region(GetRegionRequest {
          header: None,
          region_key: key.clone(),
          need_bucket: qreq.need_bucket,
        });
        let mut region_li = Vec::new();
        let scan_req = BatchScanRegionsRequest {
          header: None,
          need_bucket: qreq.need_bucket,
          range_li: Vec::new(),
          limit: 64,
          contain_all_key_range: false,
        };
        match handler(first_req).await {
          PdReply::Region(Some(region)) => {
            let exact = region
              .region
              .as_ref()
              .is_some_and(|meta| meta.start_key == key);
            let covers = region.region.as_ref().is_some_and(|meta| {
              key.as_slice() >= meta.start_key.as_slice()
                && (meta.end_key.is_empty() || key.as_slice() < meta.end_key.as_slice())
            });
            if covers || exact {
              region_li.push(*region);
              if exact && qreq.prev_key_li.first() == Some(&key) {
                let second = PdRequest::Region(GetRegionRequest {
                  header: None,
                  region_key: key,
                  need_bucket: qreq.need_bucket,
                });
                if let PdReply::Region(Some(prev)) = handler(second).await {
                  region_li.push(*prev);
                }
              }
            } else if let PdReply::Scan(scan_li) = handler(PdRequest::Scan(scan_req)).await {
              region_li = scan_li;
            }
          }
          PdReply::Region(None) => {
            if let PdReply::Scan(scan_li) = handler(PdRequest::Scan(scan_req)).await {
              region_li = scan_li;
            }
          }
          PdReply::Scan(scan_li) => region_li = scan_li,
        }
        let resp = query_region_resp(&qreq, region_li);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
        continue;
      }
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

struct CoprStore {
  addr: String,
  range_li: SharedRowLog,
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
  let range_li: SharedRowLog = Rc::new(RefCell::new(Vec::new()));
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

fn dataset(codec: &KeyspaceCodec, key_li: &[&[u8]]) -> Dataset {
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

fn scan_rows(dataset: &[RawRow], scan: &kvrpcpb::ScanRequest) -> Vec<kvrpcpb::KvPair> {
  let mut rows: Vec<RawRow> = dataset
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
  log: SharedRowLog,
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

fn logical_rows(pair_li: &[RawRow]) -> Vec<RawRow> {
  pair_li.to_vec()
}

fn expected_logical(key_li: &[&[u8]]) -> Vec<RawRow> {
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
