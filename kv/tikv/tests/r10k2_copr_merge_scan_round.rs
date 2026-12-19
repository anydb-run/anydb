//! Region-merge coprocessor progression and per-region retry round resets.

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

use anydb_base::{KeyspaceId, SqlType, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprBatch, CoprReq, CoprTask, CoprValue, DagPlan, KeyspaceCodec, KvClient, KvError, PdClient,
  REQ_TYPE_DAG, ReadMode, RegionMeta, RetryCfg, ScanReq, TiKvClient, TiKvTransport, field_type,
};
use anydb_kv_proto::{
  coprocessor, errorpb,
  kvrpcpb::{
    self, Action, CheckTxnStatusResponse, KeyError, LockInfo, ResolveLockResponse, ScanResponse,
  },
  metapb::{Peer, Region, RegionEpoch},
  tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp, batch_req, batch_resp},
  tipb,
};
use anydb_tuple::{KeyDatum, encode_value};
use hio::{
  Either, IoResult, JoinHandle, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent},
  chan::oneshot,
  select,
  tcp::listen,
  try_spawn_local,
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use prost::Message;
use support::{
  FLAG_ACK, FLAG_END_HEADERS, FLAG_END_STREAM, FRAME_DATA, FRAME_HEADERS, FRAME_PING, MAX_DATA,
  H2Server, bootstrap_channel, encode, encode_hpack_literal, grpc_payload, h2_frame,
  handshake_with_settings, read_frame, store_resp, write_raw,
  tso::{decode_tso, tso_resp},
};

type TestResult = Result<(), Box<dyn Error>>;
type BoxedReplyFut = Pin<Box<dyn Future<Output = Vec<u8>>>>;
type UnaryHandler = Rc<dyn Fn(u32, Vec<u8>) -> BoxedReplyFut>;
type BatchHandler = Rc<dyn Fn(u32, u64, BatchReq) -> BoxedReplyFut>;
type RawRow = (Vec<u8>, Vec<u8>);

const FRAME_WINDOW_UPDATE: u8 = 0x8;
const LOCK_TS: u64 = 5_000 << anydb_base::TSO_LOGICAL_BIT;
const LOCK_TTL_MS: u64 = 1_000;

fn fast_retry_cfg() -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(1),
    max_delay: Duration::from_millis(5),
    max_attempt: 6,
    jitter_pct: 0,
  }
}

fn peer(store_id: u64) -> Peer {
  Peer {
    id: store_id,
    store_id,
    role: 0,
    is_witness: false,
  }
}

fn region_meta(id: u64, start_key: Vec<u8>, end_key: Vec<u8>) -> RegionMeta {
  let leader = peer(1);
  RegionMeta {
    id,
    start_key,
    end_key,
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(leader),
    peer_li: vec![leader],
    term: 1,
    store_id: 1,
    bucket: None,
  }
}

fn pb_region(id: u64, start: &[u8], end: &[u8], version: u64) -> Region {
  Region {
    id,
    start_key: if start.is_empty() {
      Vec::new()
    } else {
      encode(start)
    },
    end_key: if end.is_empty() {
      Vec::new()
    } else {
      encode(end)
    },
    region_epoch: Some(RegionEpoch {
      conf_ver: 1,
      version,
    }),
    peer_li: vec![peer(1)],
    ..Region::default()
  }
}

fn lock_info(key: Vec<u8>) -> LockInfo {
  LockInfo {
    primary_lock: key.clone(),
    lock_version: LOCK_TS,
    key,
    lock_ttl: LOCK_TTL_MS,
    txn_size: 1,
    lock_type: kvrpcpb::Op::Put as i32,
    ..LockInfo::default()
  }
}

fn encode_int_rows(val_li: &[i64]) -> Vec<u8> {
  let mut row_data = Vec::new();
  let mut row_meta_li = Vec::with_capacity(val_li.len());
  for &val in val_li {
    encode_value(&KeyDatum::Int(val), &mut row_data).expect("encode int");
    row_meta_li.push(tipb::RowMeta {
      handle: val,
      length: 0,
    });
  }
  tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li,
    }],
    ..tipb::SelectResponse::default()
  }
  .encode_to_vec()
}

fn unary_frame_bytes<M: Message>(stream_id: u32, msg: &M) -> Vec<u8> {
  let mut head = vec![0x88];
  encode_hpack_literal(&mut head, b"content-type", b"application/grpc");
  let mut trailer = Vec::new();
  encode_hpack_literal(&mut trailer, b"grpc-status", b"0");
  let payload = grpc_payload(msg);
  let mut out = h2_frame(FRAME_HEADERS, FLAG_END_HEADERS, stream_id, &head);
  for chunk in payload.chunks(MAX_DATA) {
    out.extend_from_slice(&h2_frame(FRAME_DATA, 0, stream_id, chunk));
  }
  out.extend_from_slice(&h2_frame(
    FRAME_HEADERS,
    FLAG_END_HEADERS | FLAG_END_STREAM,
    stream_id,
    &trailer,
  ));
  out
}

fn stream_msg_bytes<M: Message>(stream_id: u32, msg: &M) -> Vec<u8> {
  let payload = grpc_payload(msg);
  let mut out = Vec::new();
  for chunk in payload.chunks(MAX_DATA) {
    out.extend_from_slice(&h2_frame(FRAME_DATA, 0, stream_id, chunk));
  }
  out
}

fn batch_reply_bytes(stream_id: u32, req_id: u64, resp: BatchResp) -> Vec<u8> {
  let msg = BatchCommandsResponse {
    response_li: vec![resp],
    request_id_li: vec![req_id],
    ..BatchCommandsResponse::default()
  };
  stream_msg_bytes(stream_id, &msg)
}

async fn run_h2_conn<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  mut rx: Rx,
  mut tx: Tx,
  on_unary: UnaryHandler,
  on_batch: BatchHandler,
) {
  if handshake_with_settings(&mut rx, &mut tx, &[])
    .await
    .is_err()
  {
    return;
  }
  let mut data_map: HashMap<u32, Vec<u8>> = HashMap::new();
  let mut end_stream_map: HashMap<u32, bool> = HashMap::new();
  let mut opened_stream_set: HashSet<u32> = HashSet::new();
  loop {
    let Ok((kind, flag, id, payload)) = read_frame(&mut rx).await else {
      break;
    };
    match kind {
      FRAME_HEADERS if id != 0 => {
        if flag & FLAG_END_STREAM != 0 {
          end_stream_map.insert(id, true);
        } else {
          end_stream_map.entry(id).or_insert(false);
        }
      }
      FRAME_DATA if id != 0 => {
        if !payload.is_empty() {
          let win = u32::try_from(payload.len())
            .unwrap_or(u32::MAX)
            .to_be_bytes();
          let wu0 = h2_frame(FRAME_WINDOW_UPDATE, 0, 0, &win);
          if write_raw(&mut tx, &wu0).await.is_err() {
            break;
          }
          let wu1 = h2_frame(FRAME_WINDOW_UPDATE, 0, id, &win);
          if write_raw(&mut tx, &wu1).await.is_err() {
            break;
          }
        }
        if flag & FLAG_END_STREAM != 0 {
          end_stream_map.insert(id, true);
        }
        let buf = data_map.entry(id).or_default();
        buf.extend_from_slice(&payload);
        while buf.len() >= 5 {
          let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
          if buf.len() < 5 + msg_len {
            break;
          }
          let msg_raw = buf[5..5 + msg_len].to_vec();
          buf.drain(..5 + msg_len);
          let is_unary = *end_stream_map.get(&id).unwrap_or(&false);
          if is_unary {
            let frame = on_unary(id, msg_raw).await;
            if write_raw(&mut tx, &frame).await.is_err() {
              return;
            }
            continue;
          }
          if opened_stream_set.insert(id) {
            let mut head = vec![0x88];
            encode_hpack_literal(&mut head, b"content-type", b"application/grpc");
            let frame = h2_frame(FRAME_HEADERS, FLAG_END_HEADERS, id, &head);
            if write_raw(&mut tx, &frame).await.is_err() {
              return;
            }
          }
          let Ok(batch_req) = BatchCommandsRequest::decode(msg_raw.as_slice()) else {
            continue;
          };
          for (req, req_id) in batch_req
            .request_li
            .into_iter()
            .zip(batch_req.request_id_li)
          {
            let frame = on_batch(id, req_id, req).await;
            if write_raw(&mut tx, &frame).await.is_err() {
              return;
            }
          }
        }
      }
      FRAME_PING if flag & FLAG_ACK == 0 => {
        let frame = h2_frame(FRAME_PING, FLAG_ACK, 0, &payload);
        if write_raw(&mut tx, &frame).await.is_err() {
          break;
        }
      }
      _ => {}
    }
  }
}

struct MockStore {
  addr: String,
  stop_tx: Option<oneshot::OneshotTx<()>>,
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

fn spawn_store(on_unary: UnaryHandler, on_batch: BatchHandler) -> Result<MockStore, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?.to_string();
  let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let mut conn_li: Vec<JoinHandle<()>> = Vec::new();
    loop {
      match select(listener.accept(), &mut stop_rx).await {
        Either::Left(Ok((stream, _))) => {
          stream.set_nodelay(true)?;
          let (rx, tx) = stream.into_split();
          let on_unary = Rc::clone(&on_unary);
          let on_batch = Rc::clone(&on_batch);
          if let Ok(handle) =
            try_spawn_local(async move { run_h2_conn(rx, tx, on_unary, on_batch).await })
          {
            conn_li.push(handle);
          }
        }
        Either::Left(Err(err)) => return Err(err),
        Either::Right(_) => {
          for handle in conn_li {
            handle.abort();
          }
          return Ok(());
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

struct MockPd {
  pd: Rc<PdClient>,
  stop_tx: Option<oneshot::OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
}

impl MockPd {
  async fn shutdown(mut self) {
    if let Some(tx) = self.stop_tx.take() {
      let _ = tx.send(());
    }
    let _ = self.task.await;
  }
}

async fn spawn_pd(store_addr: String) -> Result<MockPd, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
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
    let mut head_set: HashSet<u32> = HashSet::new();
    let mut logical = 0_i64;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      if !store_done {
        srv.send_response_close(id, &store_resp(&store_addr)).await?;
        store_done = true;
        continue;
      }
      let req = decode_tso(&raw)?;
      if head_set.insert(id) {
        srv.send_head(id, false).await?;
      }
      logical = logical.saturating_add(i64::from(req.count));
      srv
        .send_msg(id, &tso_resp(req.count, 100, logical))
        .await?;
    }
    Ok::<(), hio::IoError>(())
  })?;
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
  let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));
  Ok(MockPd {
    pd,
    stop_tx: Some(stop_tx),
    task,
  })
}

struct Harness {
  client: TiKvClient,
  store: MockStore,
  pd: MockPd,
  boot_stop: oneshot::OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
}

impl Harness {
  async fn new(
    codec: KeyspaceCodec,
    on_unary: UnaryHandler,
    on_batch: BatchHandler,
  ) -> Result<Self, Box<dyn Error>> {
    let store = spawn_store(on_unary, on_batch)?;
    let pd = spawn_pd(store.addr.clone()).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg());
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

fn extract_i64_li(batch: &CoprBatch) -> Vec<i64> {
  batch
    .row_li_iter()
    .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64))
    .collect()
}

fn copr_req(
  range: coprocessor::KeyRange,
  desc: bool,
  single_page: bool,
  budget: TimeoutBudget,
) -> CoprReq {
  let plan = if desc {
    DagPlan::table_scan(1024, Vec::new()).with_desc()
  } else {
    DagPlan::table_scan(1024, Vec::new())
  };
  CoprReq {
    dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
    out_field_li: vec![field_type(SqlType::Int8)],
    task_li: vec![CoprTask {
      region_id: 1,
      store_id: 1,
      range,
    }],
    desc,
    start_ts: 10,
    paging_size: 0,
    is_cache_enabled: false,
    cache_if_match_version: 0,
    req_type: REQ_TYPE_DAG,
    single_region: true,
    single_page,
    read_mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r10k2"),
    budget,
    now: Instant::now(),
  }
}

fn select_rows(
  dataset: &[(Vec<u8>, i64)],
  start: &[u8],
  end: &[u8],
  desc: bool,
) -> Vec<i64> {
  let mut val_li: Vec<i64> = dataset
    .iter()
    .filter(|(key, _)| {
      let after_start = start.is_empty() || key.as_slice() >= start;
      let before_end = end.is_empty() || key.as_slice() < end;
      after_start && before_end
    })
    .map(|(_, val)| *val)
    .collect();
  if desc {
    val_li.reverse();
  } else {
    val_li.sort_unstable();
  }
  val_li
}

fn merge_dataset(codec: &KeyspaceCodec) -> Vec<(Vec<u8>, i64)> {
  [
    (b"a".as_slice(), 1_i64),
    (b"m".as_slice(), 2),
    (b"t".as_slice(), 3),
  ]
  .into_iter()
  .map(|(key, val)| (codec.pack_key(key), val))
  .collect()
}

fn spawn_merge_handlers(
  desc: bool,
  current_li: Vec<Region>,
  dataset: Vec<(Vec<u8>, i64)>,
) -> (UnaryHandler, BatchHandler) {
  let first = Rc::new(Cell::new(true));
  let srv_first = Rc::clone(&first);
  let srv_dataset = dataset.clone();
  let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
    let srv_first = Rc::clone(&srv_first);
    let srv_dataset = srv_dataset.clone();
    let current_li = current_li.clone();
    Box::pin(async move {
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
        return Vec::new();
      };
      let resp = if srv_first.replace(false) {
        coprocessor::Response {
          region_error: Some(Box::new(errorpb::Error {
            epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
              current_region_li: current_li,
            })),
            ..errorpb::Error::default()
          })),
          ..coprocessor::Response::default()
        }
      } else {
        let range = &req.range_li[0];
        let val_li = select_rows(&srv_dataset, &range.start, &range.end, desc);
        coprocessor::Response {
          data: encode_int_rows(&val_li),
          ..coprocessor::Response::default()
        }
      };
      unary_frame_bytes(stream_id, &resp)
    })
  });
  let on_batch: BatchHandler = Rc::new(|stream_id, req_id, _req| {
    let resp = BatchResp {
      cmd: Some(batch_resp::Cmd::Empty(Default::default())),
    };
    Box::pin(async move { batch_reply_bytes(stream_id, req_id, resp) })
  });
  (on_unary, on_batch)
}

async fn run_merge_task_case(desc: bool, merged_end: Option<&[u8]>) -> TestResult {
  let codec = KeyspaceCodec::new(KeyspaceId::new(31)?, "r10k2");
  let dataset = merge_dataset(&codec);
  let p_start = codec.prefix().to_vec();
  let p_a = codec.pack_key(b"a");
  let p_m = codec.pack_key(b"m");
  let p_end = codec.end_key().to_vec();
  let stale = if desc {
    region_meta(1, p_m.clone(), p_end.clone())
  } else {
    region_meta(1, p_start.clone(), p_m.clone())
  };
  let merged_end_key = match (desc, merged_end) {
    (_, None) => Vec::new(),
    (true, Some(_)) => p_end.clone(),
    (false, Some(_)) => codec.pack_key(b"s"),
  };
  let merged = (p_start.clone(), merged_end_key);
  let mut current_li = vec![pb_region(2, &merged.0, &merged.1, 2)];
  if !merged.1.is_empty() && merged.1.as_slice() < p_end.as_slice() {
    current_li.push(pb_region(3, &merged.1, &p_end, 2));
  }
  let (on_unary, on_batch) = spawn_merge_handlers(desc, current_li, dataset);
  let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
  harness.client.cache().borrow_mut().insert(stale);
  let range = coprocessor::KeyRange {
    start: if desc { p_a } else { p_start },
    end: p_end,
  };
  let budget = TimeoutBudget::empty();
  let batch = harness
    .client
    .coprocessor(copr_req(range, desc, false, budget))
    .await?;
  let got = extract_i64_li(&batch);
  let expected = if desc { vec![3, 2, 1] } else { vec![1, 2, 3] };
  assert_eq!(
    got, expected,
    "task progress desc={desc} merged_end={merged_end:?} lost rows"
  );
  harness.shutdown().await;
  Ok(())
}

#[test]
fn copr_merge_expansion_keeps_rows_in_task_and_single_page() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    for desc in [false, true] {
      for merged_end in [Some(b"s".as_slice()), None] {
        run_merge_task_case(desc, merged_end).await?;
      }
    }

    for desc in [false, true] {
      for merged_end in [Some(b"s".as_slice()), None] {
        let codec = KeyspaceCodec::new(KeyspaceId::new(31)?, "r10k2");
        let dataset = merge_dataset(&codec);
        let p_start = codec.prefix().to_vec();
        let p_a = codec.pack_key(b"a");
        let p_m = codec.pack_key(b"m");
        let p_end = codec.end_key().to_vec();
        let stale = if desc {
          region_meta(1, p_m.clone(), p_end.clone())
        } else {
          region_meta(1, p_start.clone(), p_m.clone())
        };
        let merged_end_key = match (desc, merged_end) {
          (_, None) => Vec::new(),
          (true, Some(_)) => p_end.clone(),
          (false, Some(_)) => codec.pack_key(b"s"),
        };
        let merged = (p_start.clone(), merged_end_key);
        let mut current_li = vec![pb_region(2, &merged.0, &merged.1, 2)];
        if !merged.1.is_empty() && merged.1.as_slice() < p_end.as_slice() {
          current_li.push(pb_region(3, &merged.1, &p_end, 2));
        }
        let (on_unary, on_batch) = spawn_merge_handlers(desc, current_li, dataset);
        let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
        harness.client.cache().borrow_mut().insert(stale);
        let task_start = if desc { p_a } else { p_start };
        let task_end = p_end;
        let mut range = coprocessor::KeyRange {
          start: task_start.clone(),
          end: task_end.clone(),
        };
        let mut got = Vec::new();
        let budget = TimeoutBudget::empty();
        for _ in 0..8 {
          let batch = harness
            .client
            .coprocessor(copr_req(range.clone(), desc, true, budget))
            .await?;
          got.extend(extract_i64_li(&batch));
          let Some(next) = batch.next_range else {
            break;
          };
          if desc {
            if next.start.as_slice() <= task_start.as_slice() {
              break;
            }
            range.end = next.start;
          } else {
            if !task_end.is_empty() && next.end.as_slice() >= task_end.as_slice() {
              break;
            }
            range.start = next.end;
          }
        }
        let expected = if desc { vec![3, 2, 1] } else { vec![1, 2, 3] };
        assert_eq!(
          got, expected,
          "single-page progress desc={desc} merged_end={merged_end:?} lost rows"
        );
        harness.shutdown().await;
      }
    }
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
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
    request_source: LocalHipStr::from("r10k2"),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn scan_rows(
  dataset: &[(Vec<u8>, i64)],
  scan: &kvrpcpb::ScanRequest,
  limit: u32,
) -> Vec<kvrpcpb::KvPair> {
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
    .map(|(key, val)| (key.clone(), val.to_be_bytes().to_vec()))
    .collect();
  rows.sort_by(|left, right| left.0.cmp(&right.0));
  let take = usize::try_from(limit).unwrap_or(usize::MAX).min(rows.len());
  rows.truncate(take);
  if scan.reverse {
    rows.reverse();
  }
  rows
    .into_iter()
    .map(|(key, value)| kvrpcpb::KvPair {
      key,
      value,
      ..kvrpcpb::KvPair::default()
    })
    .collect()
}

fn spawn_scan_lock_handlers(
  dataset: Vec<(Vec<u8>, u64)>,
  locked: Rc<RefCell<HashSet<u64>>>,
  scan_cnt: Option<Rc<Cell<u32>>>,
) -> (UnaryHandler, BatchHandler) {
  let batch_dataset: Vec<(Vec<u8>, i64)> = dataset
    .iter()
    .map(|(key, val)| (key.clone(), i64::try_from(*val).unwrap_or(0)))
    .collect();
  let lock_key_map: HashMap<u64, Vec<u8>> = dataset
    .iter()
    .enumerate()
    .map(|(idx, (key, _))| (u64::try_from(idx + 1).unwrap_or(1), key.clone()))
    .collect();
  let srv_locked = Rc::clone(&locked);
  let srv_dataset = batch_dataset;
  let srv_lock_key = lock_key_map;
  let srv_scan_cnt = scan_cnt.clone();
  let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, req| {
    let srv_locked = Rc::clone(&srv_locked);
    let srv_dataset = srv_dataset.clone();
    let srv_lock_key = srv_lock_key.clone();
    let srv_scan_cnt = srv_scan_cnt.clone();
    Box::pin(async move {
      let cmd = match req.cmd.as_ref() {
        Some(batch_req::Cmd::Scan(call)) => {
          if let Some(cnt) = &srv_scan_cnt {
            cnt.set(cnt.get().saturating_add(1));
          }
          let region_id = call.context.as_ref().map_or(0, |ctx| ctx.region_id);
          if srv_locked.borrow_mut().insert(region_id) {
            let key = srv_lock_key.get(&region_id).cloned().unwrap_or_default();
            batch_resp::Cmd::Scan(ScanResponse {
              error: Some(Box::new(KeyError {
                locked: Some(Box::new(lock_info(key))),
                ..KeyError::default()
              })),
              ..ScanResponse::default()
            })
          } else {
            let pair_li = scan_rows(&srv_dataset, call, call.limit);
            batch_resp::Cmd::Scan(ScanResponse {
              pair_li,
              ..ScanResponse::default()
            })
          }
        }
        Some(batch_req::Cmd::CheckTxnStatus(_)) => {
          batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
            action: Action::TtlExpireRollback as i32,
            ..CheckTxnStatusResponse::default()
          })
        }
        Some(batch_req::Cmd::ResolveLock(_)) => {
          batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())
        }
        _ => batch_resp::Cmd::Empty(Default::default()),
      };
      batch_reply_bytes(stream_id, req_id, BatchResp { cmd: Some(cmd) })
    })
  });
  let on_unary: UnaryHandler = Rc::new(|stream_id, _raw| {
    let resp = coprocessor::Response::default();
    Box::pin(async move { unary_frame_bytes(stream_id, &resp) })
  });
  (on_unary, on_batch)
}

fn seed_lock_regions(client: &TiKvClient, codec: &KeyspaceCodec, keys: &[Vec<u8>]) {
  let mut cache = client.cache().borrow_mut();
  for (idx, key) in keys.iter().enumerate() {
    let id = u64::try_from(idx + 1).unwrap_or(1);
    let start = if idx == 0 {
      Vec::new()
    } else {
      codec.pack_key(key)
    };
    let end = match keys.get(idx + 1) {
      Some(next) => codec.pack_key(next),
      None => Vec::new(),
    };
    cache.insert(region_meta(id, start, end));
  }
}

#[test]
fn scan_and_copr_reset_round_across_twenty_regions() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li: Vec<Vec<u8>> = (0..20)
      .map(|idx| format!("k{idx:02}").into_bytes())
      .collect();
    let codec = KeyspaceCodec::new(KeyspaceId::new(32)?, "r10k2");
    let dataset: Vec<(Vec<u8>, u64)> = key_li
      .iter()
      .enumerate()
      .map(|(idx, key)| (codec.pack_key(key), idx as u64))
      .collect();

    for reverse in [false, true] {
      let locked = Rc::new(RefCell::new(HashSet::new()));
      let (on_unary, on_batch) = spawn_scan_lock_handlers(dataset.clone(), locked, None);
      let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
      seed_lock_regions(&harness.client, &codec, &key_li);
      let pair_li = if reverse {
        harness
          .client
          .scan_reverse(scan_req(&[], &[], 100))
          .await?
      } else {
        harness.client.scan(scan_req(&[], &[], 100)).await?
      };
      let logical = pair_li
        .into_iter()
        .map(|(_, value)| {
          i64::from_be_bytes(
            value
              .as_slice()
              .try_into()
              .expect("value bytes"),
          )
        })
        .collect::<Vec<_>>();
      let expected = if reverse {
        (0..20).rev().collect::<Vec<i64>>()
      } else {
        (0..20).collect::<Vec<i64>>()
      };
      assert_eq!(logical, expected, "reverse={reverse} lost or duplicated rows");
      harness.shutdown().await;
    }

    for desc in [false, true] {
      let locked = Rc::new(RefCell::new(HashSet::new()));
      let srv_locked = Rc::clone(&locked);
      let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, req| {
        let srv_locked = Rc::clone(&srv_locked);
        Box::pin(async move {
          let cmd = match req.cmd.as_ref() {
            Some(batch_req::Cmd::CheckTxnStatus(_)) => {
              batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
                action: Action::TtlExpireRollback as i32,
                ..CheckTxnStatusResponse::default()
              })
            }
            Some(batch_req::Cmd::ResolveLock(_)) => {
              batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())
            }
            _ => batch_resp::Cmd::Empty(Default::default()),
          };
          let _ = srv_locked.borrow();
          batch_reply_bytes(stream_id, req_id, BatchResp { cmd: Some(cmd) })
        })
      });
      let srv_locked = Rc::clone(&locked);
      let srv_lock_key: HashMap<u64, Vec<u8>> = dataset
        .iter()
        .enumerate()
        .map(|(idx, (key, _))| (u64::try_from(idx + 1).unwrap_or(1), key.clone()))
        .collect();
      let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
        let srv_locked = Rc::clone(&srv_locked);
        let srv_lock_key = srv_lock_key.clone();
        Box::pin(async move {
          let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
            return Vec::new();
          };
          let region_id = req
            .context
            .as_ref()
            .map_or(0, |ctx| ctx.region_id);
          let resp = if srv_locked.borrow_mut().insert(region_id) {
            let key = srv_lock_key.get(&region_id).cloned().unwrap_or_default();
            coprocessor::Response {
              locked: Some(Box::new(lock_info(key))),
              ..coprocessor::Response::default()
            }
          } else {
            coprocessor::Response {
              data: encode_int_rows(&[i64::try_from(region_id).unwrap_or(0)]),
              ..coprocessor::Response::default()
            }
          };
          unary_frame_bytes(stream_id, &resp)
        })
      });
      let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
      seed_lock_regions(&harness.client, &codec, &key_li);
      let range = coprocessor::KeyRange {
        start: codec.prefix().to_vec(),
        end: codec.end_key().to_vec(),
      };
      let batch = harness
        .client
        .coprocessor(copr_req(range, desc, false, TimeoutBudget::empty()))
        .await?;
      let got = extract_i64_li(&batch);
      let expected = if desc {
        (1..=20_i64).rev().collect::<Vec<_>>()
      } else {
        (1..=20_i64).collect::<Vec<_>>()
      };
      assert_eq!(got, expected, "copr desc={desc} lost or duplicated rows");
      harness.shutdown().await;
    }
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn persistent_lock_at_one_position_still_aborts_at_round_limit() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(34)?, "r10k2");
    let key = codec.pack_key(b"hot");
    let cnt = Rc::new(Cell::new(0_u32));
    let srv_cnt = Rc::clone(&cnt);
    let srv_key = key.clone();
    let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, req| {
      let srv_cnt = Rc::clone(&srv_cnt);
      let srv_key = srv_key.clone();
      Box::pin(async move {
        let cmd = match req.cmd.as_ref() {
          Some(batch_req::Cmd::Scan(_)) => {
            srv_cnt.set(srv_cnt.get().saturating_add(1));
            batch_resp::Cmd::Scan(ScanResponse {
              error: Some(Box::new(KeyError {
                locked: Some(Box::new(lock_info(srv_key.clone()))),
                ..KeyError::default()
              })),
              ..ScanResponse::default()
            })
          }
          Some(batch_req::Cmd::CheckTxnStatus(_)) => {
            batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
              action: Action::TtlExpireRollback as i32,
              ..CheckTxnStatusResponse::default()
            })
          }
          Some(batch_req::Cmd::ResolveLock(_)) => {
            batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())
          }
          _ => batch_resp::Cmd::Empty(Default::default()),
        };
        batch_reply_bytes(stream_id, req_id, BatchResp { cmd: Some(cmd) })
      })
    });
    let on_unary: UnaryHandler = Rc::new(|stream_id, _raw| {
      let resp = coprocessor::Response::default();
      Box::pin(async move { unary_frame_bytes(stream_id, &resp) })
    });
    let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
    harness
      .client
      .cache()
      .borrow_mut()
      .insert(region_meta(1, Vec::new(), Vec::new()));
    let err = harness
      .client
      .scan(scan_req(&[], &[], 10))
      .await
      .expect_err("persistent lock must abort");
    assert!(
      matches!(err, KvError::KeyLocked(_)),
      "unexpected persistent lock error: {err:?}"
    );
    assert_eq!(
      cnt.get(),
      17,
      "same-position lock must hit MAX_REQUEST_ROUND=16 retry bound"
    );
    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}
