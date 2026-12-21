//! Region-merge coprocessor progression and per-region retry round resets.

#[path = "r10k2_copr_merge_scan_round/round_case.rs"]
mod round_case;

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
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp, batch_req, batch_resp,
  },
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
  FLAG_ACK, FLAG_END_HEADERS, FLAG_END_STREAM, FRAME_DATA, FRAME_HEADERS, FRAME_PING, H2Server,
  MAX_DATA, bootstrap_channel, encode, encode_hpack_literal, grpc_payload, h2_frame,
  handshake_with_settings, read_frame, store_resp,
  tso::{decode_tso, tso_resp},
  write_raw,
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
    context_cache: Default::default(),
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

fn spawn_store(
  on_unary: UnaryHandler,
  on_batch: BatchHandler,
) -> Result<MockStore, Box<dyn Error>> {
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
        srv
          .send_response_close(id, &store_resp(&store_addr))
          .await?;
        store_done = true;
        continue;
      }
      let req = decode_tso(&raw)?;
      if head_set.insert(id) {
        srv.send_head(id, false).await?;
      }
      logical = logical.saturating_add(i64::from(req.count));
      srv.send_msg(id, &tso_resp(req.count, 100, logical)).await?;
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
