//! r8k8: key-only scans carry the wire `key_only` flag, return no value bytes,
//! and keep routing, lock retry and byte/count bounds across values and splits.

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
  KeyspaceCodec, KvClient, PdClient, ReadMode, RegionMeta, RetryCfg, ScanReq, TiKvClient,
  TiKvTransport,
};
use anydb_kv_proto::{
  errorpb,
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

/// One scan request observed on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScanCall {
  key_only: bool,
  response_value_byte: usize,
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
  let name = format!("ks_r8k8_{id}");
  KeyspaceCodec::new(KeyspaceId::new(id).expect("valid keyspace id"), &name)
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

fn dataset(codec: &KeyspaceCodec, cnt: usize, value: &[u8]) -> Dataset {
  (0..cnt)
    .map(|idx| {
      let key = format!("k{idx:06}").into_bytes();
      (codec.pack_key(&key), value.to_vec())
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
    request_source: LocalHipStr::from("r8k8"),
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
      value: if scan.key_only { Vec::new() } else { value },
      ..kvrpcpb::KvPair::default()
    })
    .collect()
}

fn record_call(
  log: &Rc<RefCell<Vec<ScanCall>>>,
  scan: &kvrpcpb::ScanRequest,
  pair_li: &[kvrpcpb::KvPair],
) {
  let response_value_byte = pair_li.iter().map(|pair| pair.value.len()).sum();
  log.borrow_mut().push(ScanCall {
    key_only: scan.key_only,
    response_value_byte,
  });
}

fn spawn_scan_store(
  dataset: Rc<Dataset>,
  log: Rc<RefCell<Vec<ScanCall>>>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      let pair_li = scan_rows(&dataset, scan);
      record_call(&log, scan, &pair_li);
      scan_batch_resp(&req, pair_li)
    })
  }))
}

fn spawn_lock_retry_store(
  dataset: Rc<Dataset>,
  log: Rc<RefCell<Vec<ScanCall>>>,
) -> Result<MockBatchStore, Box<dyn Error>> {
  let locked_once = Rc::new(Cell::new(false));
  spawn_batch_store(Rc::new(move |_, req| {
    let dataset = Rc::clone(&dataset);
    let log = Rc::clone(&log);
    let locked_once = Rc::clone(&locked_once);
    Box::pin(async move {
      let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
        return ok_batch_resp(&req);
      };
      if !locked_once.replace(true) {
        let key = dataset[0].0.clone();
        let pair_li = vec![kvrpcpb::KvPair {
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
        }];
        record_call(&log, scan, &pair_li);
        return scan_batch_resp(&req, pair_li);
      }
      let pair_li = scan_rows(&dataset, scan);
      record_call(&log, scan, &pair_li);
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
        PdRequest::Region => Box::pin(async move { PdReply::Region(Some(Box::new(region))) }),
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

fn assert_key_only_zero_value(call_li: &[ScanCall]) {
  assert!(
    !call_li.is_empty(),
    "at least one scan request must be recorded"
  );
  assert!(
    call_li.iter().all(|call| call.key_only),
    "every key-only scan request must set key_only: {call_li:?}"
  );
  assert!(
    call_li.iter().all(|call| call.response_value_byte == 0),
    "key-only responses must carry zero value bytes: {call_li:?}"
  );
}

#[test]
fn r8k8_key_only_projects_empty_small_and_large_values() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let values = [Vec::new(), b"sm".to_vec(), vec![b'L'; 65_536]];
    for (idx, value) in values.into_iter().enumerate() {
      let codec = test_codec(51 + idx as u32);
      let data = Rc::new(dataset(&codec, 3, &value));
      let log = Rc::new(RefCell::new(Vec::new()));
      let store = spawn_scan_store(Rc::clone(&data), Rc::clone(&log))?;
      let (client, pd, store) = single_region_client(codec, store, 410 + idx as u64).await?;

      let full = client.scan(scan_req(&[], &[], 10)).await?;
      assert_eq!(full.len(), 3);
      assert!(full.iter().all(|(_, raw)| raw == &value));
      log.borrow_mut().clear();

      let key_li = client.scan_key(scan_req(&[], &[], 10)).await?;
      assert_eq!(key_li.len(), 3);
      assert_eq!(
        key_li,
        full.into_iter().map(|(key, _)| key).collect::<Vec<_>>()
      );
      assert_key_only_zero_value(&log.borrow());

      pd.shutdown().await;
      store.shutdown().await;
    }
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k8_key_only_reverse_scan_sets_flag_and_order() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(55);
    let data = Rc::new(dataset(&codec, 7, b"payload"));
    let log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&data), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 420).await?;
    let key_li = client.scan_key_reverse(scan_req(&[], &[], 100)).await?;
    assert_eq!(key_li.len(), 7);
    let mut sorted = key_li.clone();
    sorted.sort();
    sorted.reverse();
    assert_eq!(key_li, sorted, "reverse key-only scan must descend");
    assert_key_only_zero_value(&log.borrow());
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k8_key_only_bound_stops_at_count_and_key_byte_thresholds() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    for (idx, cnt, want_len, want_more) in [
      (0_usize, 1_024_usize, 1_024_usize, false),
      (1, 1_025, 1_025, true),
    ] {
      let codec = test_codec(56 + idx as u32);
      let data = Rc::new(dataset(&codec, cnt, b"value"));
      let log = Rc::new(RefCell::new(Vec::new()));
      let store = spawn_scan_store(Rc::clone(&data), Rc::clone(&log))?;
      let (client, pd, store) = single_region_client(codec, store, 430 + idx as u64).await?;
      let page = client
        .scan_key_byte(scan_req(&[], &[], 1_025), 1 << 20)
        .await?;
      assert_eq!(page.key_li.len(), want_len);
      assert_eq!(page.has_more, want_more);
      assert_key_only_zero_value(&log.borrow());
      pd.shutdown().await;
      store.shutdown().await;
    }

    let codec = test_codec(58);
    let mut data = Vec::new();
    for idx in 0..40_u32 {
      let mut key = format!("k{idx:03}").into_bytes();
      key.resize(4_096, b'x');
      data.push((codec.pack_key(&key), Vec::new()));
    }
    let row_byte = data[0].0.len();
    let byte_max = row_byte * 10 / 2;
    let log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::new(data), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 440).await?;
    let page = client
      .scan_key_byte(scan_req(&[], &[], 1_025), byte_max)
      .await?;
    assert!(page.has_more, "long keys must trip the key byte bound");
    assert!(page.key_li.len() < 40);
    let total: usize = page.key_li.iter().map(Vec::len).sum();
    assert!(
      total <= byte_max,
      "returned key bytes {total} exceed {byte_max}"
    );
    assert_key_only_zero_value(&log.borrow());
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k8_key_only_handles_region_split_and_lock_conflict() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(60);
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c", b"d", b"m", b"n", b"o", b"p"];
    let data: Vec<_> = keys
      .iter()
      .enumerate()
      .map(|(idx, key)| (codec.pack_key(key), format!("value{idx}").into_bytes()))
      .collect();
    let mid = codec.pack_key(b"m");
    let r21 = pb_region(501, &[], &mid, 2);
    let r22 = pb_region(502, &mid, &[], 2);
    let dataset_store = Rc::new(data.clone());
    let log = Rc::new(RefCell::new(Vec::new()));
    let log_store = Rc::clone(&log);
    let first = Rc::new(Cell::new(true));
    let store = spawn_batch_store(Rc::new(move |_, req| {
      let dataset = Rc::clone(&dataset_store);
      let log = Rc::clone(&log_store);
      let first = Rc::clone(&first);
      let r21 = r21.clone();
      let r22 = r22.clone();
      Box::pin(async move {
        let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
          return ok_batch_resp(&req);
        };
        if first.replace(false) {
          record_call(&log, scan, &[]);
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
        record_call(&log, scan, &pair_li);
        scan_batch_resp(&req, pair_li)
      })
    }))?;
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(|req| match req {
        PdRequest::Region => Box::pin(async move { PdReply::Region(None) }),
        PdRequest::Scan => Box::pin(async move { PdReply::Scan(Vec::new()) }),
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
      context_cache: Default::default(),
    };
    client.cache().borrow_mut().insert(old);
    let key_li = client.scan_key(scan_req(&[], &[], 100)).await?;
    assert_eq!(key_li.len(), keys.len());
    assert_key_only_zero_value(&log.borrow());
    pd.shutdown().await;
    store.shutdown().await;

    let codec = test_codec(61);
    let data = Rc::new(dataset(&codec, 5, b"locked"));
    let log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_lock_retry_store(Rc::clone(&data), Rc::clone(&log))?;
    let (client, pd, store) = single_region_client(codec, store, 450).await?;
    let key_li = client.scan_key(scan_req(&[], &[], 100)).await?;
    assert_eq!(key_li.len(), 5);
    {
      let call_li = log.borrow();
      assert_eq!(
        call_li.len(),
        2,
        "lock retry must reissue the key-only scan"
      );
      assert_key_only_zero_value(&call_li);
    }
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
