//! In-process HTTP/2 TiKV `BatchCommands` and PD mock peers for write fan-out tests.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  cell::{Cell, RefCell},
  error::Error,
  net::Ipv4Addr,
  rc::Rc,
};

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KeyspaceCodec, LocalRegionCache, PdClient, RegionMeta};
use anydb_kv_proto::{
  kvrpcpb::{
    BatchRollbackResponse, CheckSecondaryLocksResponse, CommitResponse, FlushResponse,
    PessimisticLockResponse, PessimisticRollbackResponse, PrewriteResponse,
  },
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetStoreRequest, GetStoreResponse, PdRegion,
    ResponseHeader,
  },
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp, batch_req, batch_resp,
  },
};
use hio::{
  Either, IoError, IoResult, JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  chan::oneshot,
  select,
  sync::mpsc,
  tcp::listen,
};
use hio_trait::ErrorKind;
use ihash::{HashMap, HashMapExt};
use prost::Message;

pub type TestResult = Result<(), Box<dyn Error>>;
pub type BoxedRespFut = Pin<Box<dyn Future<Output = BatchResp>>>;
pub type StoreHandler = Rc<dyn Fn(u64, BatchReq) -> BoxedRespFut>;

const CLUSTER_ID: u64 = 9;
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FRAME_WINDOW_UPDATE: u8 = 0x8;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;
const INITIAL_WINDOW_VAL: u32 = 16 * 1024 * 1024;
const SETTING_INITIAL_WINDOW: u16 = 4;

/// Future wrapper counting outer `poll` invocations.
pub struct PollCountFut<F> {
  inner: F,
  poll_cnt: Rc<Cell<usize>>,
}

impl<F> PollCountFut<F> {
  pub fn new(inner: F, poll_cnt: Rc<Cell<usize>>) -> Self {
    Self { inner, poll_cnt }
  }
}

impl<F: Future + Unpin> Future for PollCountFut<F> {
  type Output = F::Output;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.poll_cnt.set(self.poll_cnt.get().saturating_add(1));
    Pin::new(&mut self.inner).poll(cx)
  }
}

/// Runtime metrics recorded by [`MockBatchStore`].
#[derive(Default)]
pub struct BatchStoreStat {
  pub active_cnt: Cell<usize>,
  pub peak_active_cnt: Cell<usize>,
  pub active_byte: Cell<usize>,
  pub peak_active_byte: Cell<usize>,
  pub peak_multi_byte: Cell<usize>,
  pub req_cnt: Cell<usize>,
  pub region_li: RefCell<Vec<u64>>,
  pub key_li: RefCell<Vec<Vec<u8>>>,
  pub cmd_li: RefCell<Vec<&'static str>>,
  pub disk_full_opt_li: RefCell<Vec<i32>>,
}

impl BatchStoreStat {
  /// Resets counters between test rounds on the same mock store.
  pub fn reset(&self) {
    self.active_cnt.set(0);
    self.peak_active_cnt.set(0);
    self.active_byte.set(0);
    self.peak_active_byte.set(0);
    self.peak_multi_byte.set(0);
    self.req_cnt.set(0);
    self.region_li.borrow_mut().clear();
    self.key_li.borrow_mut().clear();
    self.cmd_li.borrow_mut().clear();
    self.disk_full_opt_li.borrow_mut().clear();
  }

  fn enter(&self, byte_cnt: usize) {
    let active = self.active_cnt.get().saturating_add(1);
    self.active_cnt.set(active);
    if active > self.peak_active_cnt.get() {
      self.peak_active_cnt.set(active);
    }
    let byte = self.active_byte.get().saturating_add(byte_cnt);
    self.active_byte.set(byte);
    if byte > self.peak_active_byte.get() {
      self.peak_active_byte.set(byte);
    }
    if active > 1 && byte > self.peak_multi_byte.get() {
      self.peak_multi_byte.set(byte);
    }
  }

  fn leave(&self, byte_cnt: usize) {
    self.active_cnt.set(self.active_cnt.get().saturating_sub(1));
    self
      .active_byte
      .set(self.active_byte.get().saturating_sub(byte_cnt));
  }
}

/// Metadata extracted from one inbound [`BatchReq`].
pub struct BatchReqInfo {
  pub region_id: u64,
  pub cmd_name: &'static str,
  pub disk_full_opt: i32,
  pub byte_cnt: usize,
  pub key_li: Vec<Vec<u8>>,
}

/// Computes the wire key/value payload bytes and metadata of one [`BatchReq`].
pub fn inspect_batch_req(req: &BatchReq) -> BatchReqInfo {
  let Some(cmd) = req.cmd.as_ref() else {
    return BatchReqInfo {
      region_id: 0,
      cmd_name: "empty",
      disk_full_opt: 0,
      byte_cnt: 0,
      key_li: Vec::new(),
    };
  };
  match cmd {
    batch_req::Cmd::Prewrite(call) => {
      let ctx = call.context.as_ref();
      let byte_cnt = call.mutation_li.iter().fold(0_usize, |acc, m| {
        acc
          .saturating_add(m.key.len())
          .saturating_add(m.value.len())
      });
      let key_li = call.mutation_li.iter().map(|m| m.key.clone()).collect();
      BatchReqInfo {
        region_id: ctx.map_or(0, |c| c.region_id),
        cmd_name: "prewrite",
        disk_full_opt: ctx.map_or(0, |c| c.disk_full_opt),
        byte_cnt,
        key_li,
      }
    }
    batch_req::Cmd::Flush(call) => {
      let ctx = call.context.as_ref();
      let byte_cnt = call.mutation_li.iter().fold(0_usize, |acc, m| {
        acc
          .saturating_add(m.key.len())
          .saturating_add(m.value.len())
      });
      let key_li = call.mutation_li.iter().map(|m| m.key.clone()).collect();
      BatchReqInfo {
        region_id: ctx.map_or(0, |c| c.region_id),
        cmd_name: "flush",
        disk_full_opt: ctx.map_or(0, |c| c.disk_full_opt),
        byte_cnt,
        key_li,
      }
    }
    batch_req::Cmd::Commit(call) => {
      let ctx = call.context.as_ref();
      let byte_cnt = call
        .key_li
        .iter()
        .fold(0_usize, |acc, k| acc.saturating_add(k.len()));
      BatchReqInfo {
        region_id: ctx.map_or(0, |c| c.region_id),
        cmd_name: "commit",
        disk_full_opt: ctx.map_or(0, |c| c.disk_full_opt),
        byte_cnt,
        key_li: call.key_li.clone(),
      }
    }
    batch_req::Cmd::BatchRollback(call) => {
      let ctx = call.context.as_ref();
      let byte_cnt = call
        .key_li
        .iter()
        .fold(0_usize, |acc, k| acc.saturating_add(k.len()));
      BatchReqInfo {
        region_id: ctx.map_or(0, |c| c.region_id),
        cmd_name: "rollback",
        disk_full_opt: ctx.map_or(0, |c| c.disk_full_opt),
        byte_cnt,
        key_li: call.key_li.clone(),
      }
    }
    batch_req::Cmd::PessimisticRollback(call) => {
      let ctx = call.context.as_ref();
      let byte_cnt = call
        .key_li
        .iter()
        .fold(0_usize, |acc, k| acc.saturating_add(k.len()));
      BatchReqInfo {
        region_id: ctx.map_or(0, |c| c.region_id),
        cmd_name: "pessimistic_rollback",
        disk_full_opt: ctx.map_or(0, |c| c.disk_full_opt),
        byte_cnt,
        key_li: call.key_li.clone(),
      }
    }
    batch_req::Cmd::PessimisticLock(call) => {
      let ctx = call.context.as_ref();
      let byte_cnt = call
        .mutation_li
        .iter()
        .fold(0_usize, |acc, m| acc.saturating_add(m.key.len()));
      let key_li = call.mutation_li.iter().map(|m| m.key.clone()).collect();
      BatchReqInfo {
        region_id: ctx.map_or(0, |c| c.region_id),
        cmd_name: "pessimistic_lock",
        disk_full_opt: ctx.map_or(0, |c| c.disk_full_opt),
        byte_cnt,
        key_li,
      }
    }
    batch_req::Cmd::CheckSecondaryLocks(call) => {
      let ctx = call.context.as_ref();
      let byte_cnt = call
        .key_li
        .iter()
        .fold(0_usize, |acc, k| acc.saturating_add(k.len()));
      BatchReqInfo {
        region_id: ctx.map_or(0, |c| c.region_id),
        cmd_name: "check_secondary_lock",
        disk_full_opt: ctx.map_or(0, |c| c.disk_full_opt),
        byte_cnt,
        key_li: call.key_li.clone(),
      }
    }
    _ => BatchReqInfo {
      region_id: 0,
      cmd_name: "other",
      disk_full_opt: 0,
      byte_cnt: 0,
      key_li: Vec::new(),
    },
  }
}

/// Builds a normal success [`BatchResp`] matching `req`'s command kind.
pub fn ok_batch_resp(req: &BatchReq) -> BatchResp {
  let cmd = match req.cmd.as_ref() {
    Some(batch_req::Cmd::Prewrite(_)) => batch_resp::Cmd::Prewrite(PrewriteResponse::default()),
    Some(batch_req::Cmd::Flush(_)) => batch_resp::Cmd::Flush(FlushResponse::default()),
    Some(batch_req::Cmd::Commit(_)) => batch_resp::Cmd::Commit(CommitResponse::default()),
    Some(batch_req::Cmd::BatchRollback(_)) => {
      batch_resp::Cmd::BatchRollback(BatchRollbackResponse::default())
    }
    Some(batch_req::Cmd::PessimisticRollback(_)) => {
      batch_resp::Cmd::PessimisticRollback(PessimisticRollbackResponse::default())
    }
    Some(batch_req::Cmd::PessimisticLock(call)) => {
      let not_found_li = vec![true; call.mutation_li.len()];
      batch_resp::Cmd::PessimisticLock(PessimisticLockResponse {
        not_found_li,
        ..PessimisticLockResponse::default()
      })
    }
    Some(batch_req::Cmd::CheckSecondaryLocks(_)) => {
      batch_resp::Cmd::CheckSecondaryLocks(CheckSecondaryLocksResponse::default())
    }
    _ => batch_resp::Cmd::Empty(Default::default()),
  };
  BatchResp { cmd: Some(cmd) }
}

fn h2_frame(kind: u8, flag: u8, id: u32, payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(HEAD_LEN + payload.len());
  let len = payload.len();
  out.push((len >> 16) as u8);
  out.push((len >> 8) as u8);
  out.push(len as u8);
  out.push(kind);
  out.push(flag);
  out.extend_from_slice(&(id & 0x7fff_ffff).to_be_bytes());
  out.extend_from_slice(payload);
  out
}

fn encode_hpack_literal(out: &mut Vec<u8>, name: &[u8], val: &[u8]) {
  out.push(0x00);
  out.push(name.len() as u8);
  out.extend_from_slice(name);
  out.push(val.len() as u8);
  out.extend_from_slice(val);
}

fn grpc_frame_msg<M: Message>(stream_id: u32, msg: &M, end_stream: bool) -> Vec<u8> {
  let body = msg.encode_to_vec();
  let mut payload = Vec::with_capacity(5 + body.len());
  payload.push(0);
  payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
  payload.extend_from_slice(&body);
  let mut out = Vec::new();
  for chunk in payload.chunks(16_384) {
    out.extend_from_slice(&h2_frame(FRAME_DATA, 0, stream_id, chunk));
  }
  if end_stream {
    let mut trailer = Vec::new();
    encode_hpack_literal(&mut trailer, b"grpc-status", b"0");
    out.extend_from_slice(&h2_frame(
      FRAME_HEADERS,
      FLAG_END_HEADERS | FLAG_END_STREAM,
      stream_id,
      &trailer,
    ));
  }
  out
}

async fn read_exact<Rx: AsyncReadRent>(rx: &mut Rx, n: usize) -> IoResult<Vec<u8>> {
  let mut out = Vec::with_capacity(n);
  while out.len() < n {
    let mut buf = LocalBufMut::with_shared_cap(n - out.len());
    let (res, view) = rx.read(buf.slice_mut(0..n - out.len())).await;
    let cnt = res?;
    if cnt == 0 {
      return Err(IoError::new(ErrorKind::UnexpectedEof));
    }
    buf = view.into_inner();
    out.extend_from_slice(buf.as_slice());
  }
  Ok(out)
}

async fn read_frame<Rx: AsyncReadRent>(rx: &mut Rx) -> IoResult<(u8, u8, u32, Vec<u8>)> {
  let head = read_exact(rx, HEAD_LEN).await?;
  let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
  let payload = read_exact(rx, len).await?;
  let id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff;
  Ok((head[3], head[4], id, payload))
}

async fn write_raw<Tx: AsyncWriteRent>(tx: &mut Tx, raw: &[u8]) -> IoResult<()> {
  let mut pos = 0;
  while pos < raw.len() {
    let buf = LocalBuf::copy_from_slice(&raw[pos..]);
    let total = buf.len();
    let (res, _) = tx.write(buf).await;
    let written = res?;
    pos += written;
    if written >= total {
      break;
    }
  }
  Ok(())
}

async fn h2_handshake<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  rx: &mut Rx,
  tx: &mut Tx,
) -> IoResult<()> {
  let preface = read_exact(rx, PREFACE.len()).await?;
  if preface != PREFACE {
    return Err(IoError::new(ErrorKind::InvalidData));
  }
  let mut setting = Vec::with_capacity(6);
  setting.extend_from_slice(&SETTING_INITIAL_WINDOW.to_be_bytes());
  setting.extend_from_slice(&INITIAL_WINDOW_VAL.to_be_bytes());
  loop {
    let (kind, flag, ..) = read_frame(rx).await?;
    if kind == FRAME_SETTINGS && flag & FLAG_ACK == 0 {
      write_raw(tx, &h2_frame(FRAME_SETTINGS, FLAG_ACK, 0, &[])).await?;
      write_raw(tx, &h2_frame(FRAME_SETTINGS, 0, 0, &setting)).await?;
      return Ok(());
    }
  }
}

/// Handle to a running in-process `BatchCommands` TiKV store server.
pub struct MockBatchStore {
  pub addr: String,
  pub stat: Rc<BatchStoreStat>,
  stop_tx: Option<oneshot::OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
}

impl MockBatchStore {
  /// Shuts down the mock store server and waits for its task to exit.
  pub async fn shutdown(mut self) {
    if let Some(tx) = self.stop_tx.take() {
      let _ = tx.send(());
    }
    let _ = self.task.await;
  }
}

/// Spawns a mock TiKV store handling multiplexed `BatchCommands` streams concurrently.
pub fn spawn_batch_store(handler: StoreHandler) -> Result<MockBatchStore, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?.to_string();
  let stat = Rc::new(BatchStoreStat::default());
  let stat_ref = Rc::clone(&stat);
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = hio::try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    loop {
      let stream = match select(listener.accept(), &mut stop_rx).await {
        Either::Left(Ok((stream, _))) => stream,
        Either::Left(Err(err)) => return Err(err),
        Either::Right(_) => return Ok(()),
      };
      let (mut h2_rx, mut h2_tx) = stream.into_split();
      if h2_handshake(&mut h2_rx, &mut h2_tx).await.is_err() {
        continue;
      }
      let (out_tx, mut out_rx) = mpsc::channel::<Vec<u8>>(4096);
      let writer_task = hio::try_spawn_local(async move {
        while let Some(raw) = out_rx.recv().await {
          write_raw(&mut h2_tx, &raw).await?;
        }
        Ok::<(), IoError>(())
      })
      .map_err(|_| IoError::new(ErrorKind::Other))?;

      let mut data_map: HashMap<u32, Vec<u8>> = HashMap::new();
      let mut started_map: HashMap<u32, bool> = HashMap::new();
      let mut worker_li: Vec<JoinHandle<()>> = Vec::new();
      loop {
        let frame = match select(read_frame(&mut h2_rx), &mut stop_rx).await {
          Either::Left(Ok(frame)) => frame,
          Either::Left(Err(_)) => break,
          Either::Right(_) => {
            for handle in worker_li {
              handle.abort();
            }
            drop(out_tx);
            let _ = writer_task.await;
            return Ok(());
          }
        };
        let (kind, flag, id, payload) = frame;
        match kind {
          FRAME_HEADERS if id != 0 && !started_map.contains_key(&id) => {
            started_map.insert(id, true);
            let mut head = vec![0x88];
            encode_hpack_literal(&mut head, b"content-type", b"application/grpc");
            let _ = out_tx
              .send(h2_frame(FRAME_HEADERS, FLAG_END_HEADERS, id, &head))
              .await;
          }
          FRAME_DATA => {
            if !payload.is_empty() {
              let win = u32::try_from(payload.len())
                .unwrap_or(u32::MAX)
                .to_be_bytes();
              let mut wu = h2_frame(FRAME_WINDOW_UPDATE, 0, 0, &win);
              wu.extend_from_slice(&h2_frame(FRAME_WINDOW_UPDATE, 0, id, &win));
              let _ = out_tx.send(wu).await;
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
              let Ok(batch_req) = BatchCommandsRequest::decode(msg_raw.as_slice()) else {
                continue;
              };
              for (req, req_id) in batch_req
                .request_li
                .into_iter()
                .zip(batch_req.request_id_li)
              {
                let info = inspect_batch_req(&req);
                let byte_cnt = info.byte_cnt;
                stat_ref
                  .req_cnt
                  .set(stat_ref.req_cnt.get().saturating_add(1));
                stat_ref.region_li.borrow_mut().push(info.region_id);
                stat_ref.key_li.borrow_mut().extend(info.key_li);
                stat_ref.cmd_li.borrow_mut().push(info.cmd_name);
                stat_ref
                  .disk_full_opt_li
                  .borrow_mut()
                  .push(info.disk_full_opt);
                stat_ref.enter(byte_cnt);
                let stat_done = Rc::clone(&stat_ref);
                let handler = Rc::clone(&handler);
                let out_tx = out_tx.clone();
                if let Ok(handle) = hio::try_spawn_local(async move {
                  let resp = handler(req_id, req).await;
                  stat_done.leave(byte_cnt);
                  let frame = grpc_frame_msg(
                    id,
                    &BatchCommandsResponse {
                      response_li: vec![resp],
                      request_id_li: vec![req_id],
                      health_feedback: None,
                      ..BatchCommandsResponse::default()
                    },
                    false,
                  );
                  let _ = out_tx.send(frame).await;
                }) {
                  worker_li.push(handle);
                }
              }
            }
          }
          FRAME_PING if flag & FLAG_ACK == 0 => {
            let _ = out_tx
              .send(h2_frame(FRAME_PING, FLAG_ACK, 0, &payload))
              .await;
          }
          _ => {}
        }
      }
      for handle in worker_li {
        handle.abort();
      }
      drop(out_tx);
      let _ = writer_task.await;
    }
  })?;

  Ok(MockBatchStore {
    addr,
    stat,
    stop_tx: Some(stop_tx),
    task,
  })
}

/// Handle to a running in-process mock PD peer supporting `GetStore` and `BatchScanRegions`.
pub struct MockBatchPd {
  pub pd: Rc<PdClient>,
  stop_tx: Option<oneshot::OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
}

impl MockBatchPd {
  /// Shuts down the mock PD peer.
  pub async fn shutdown(mut self) {
    if let Some(tx) = self.stop_tx.take() {
      let _ = tx.send(());
    }
    let _ = self.task.await;
  }
}

/// Spawns a mock PD peer serving `store_addr` for store 1 and dynamic `region_li`.
pub async fn spawn_batch_pd(
  store_addr: String,
  region_li: Rc<RefCell<Vec<PdRegion>>>,
) -> Result<MockBatchPd, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let sock_addr = listener.local_addr()?;
  let region_ref = Rc::clone(&region_li);
  let (stop_tx, stop_rx) = oneshot::channel::<()>();

  let task = hio::try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    let stream = match select(listener.accept(), &mut stop_rx).await {
      Either::Left(Ok((stream, _))) => stream,
      Either::Left(Err(err)) => return Err(err),
      Either::Right(_) => return Ok(()),
    };
    let (mut h2_rx, mut h2_tx) = stream.into_split();
    h2_handshake(&mut h2_rx, &mut h2_tx).await?;
    let mut data_map: HashMap<u32, Vec<u8>> = HashMap::new();
    loop {
      let frame = match select(read_frame(&mut h2_rx), &mut stop_rx).await {
        Either::Left(Ok(frame)) => frame,
        Either::Left(Err(_)) => break,
        Either::Right(_) => break,
      };
      let (kind, flag, id, payload) = frame;
      match kind {
        FRAME_HEADERS => {}
        FRAME_DATA => {
          let buf = data_map.entry(id).or_default();
          buf.extend_from_slice(&payload);
          if buf.len() >= 5 {
            let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
            if buf.len() >= 5 + msg_len {
              let raw = buf[5..5 + msg_len].to_vec();
              buf.drain(..5 + msg_len);
              let header = Some(ResponseHeader {
                cluster_id: CLUSTER_ID,
                error: None,
              });
              let mut head = vec![0x88];
              encode_hpack_literal(&mut head, b"content-type", b"application/grpc");
              write_raw(
                &mut h2_tx,
                &h2_frame(FRAME_HEADERS, FLAG_END_HEADERS, id, &head),
              )
              .await?;
              // Distinguish `GetStore` vs `BatchScanRegions`: `BatchScanRegions` has `range_li` (field 3)
              // or `need_bucket` (field 2), while `GetStoreRequest` has `store_id` (field 2 varint).
              // Decoding as `BatchScanRegionsRequest` when `range_li` is non-empty handles both cleanly.
              let body = if let Ok(scan) = BatchScanRegionsRequest::decode(raw.as_slice())
                && !scan.range_li.is_empty()
              {
                let resp = BatchScanRegionsResponse {
                  header,
                  region_li: region_ref.borrow().clone(),
                };
                grpc_frame_msg(id, &resp, true)
              } else {
                let req = GetStoreRequest::decode(raw.as_slice())
                  .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
                let resp = GetStoreResponse {
                  header,
                  store: Some(Store {
                    id: req.store_id,
                    address: store_addr.clone(),
                    state: StoreState::Up as i32,
                    ..Default::default()
                  }),
                };
                grpc_frame_msg(id, &resp, true)
              };
              write_raw(&mut h2_tx, &body).await?;
            }
          }
        }
        FRAME_PING if flag & FLAG_ACK == 0 => {
          write_raw(&mut h2_tx, &h2_frame(FRAME_PING, FLAG_ACK, 0, &payload)).await?;
        }
        _ => {}
      }
    }
    Ok(())
  })?;

  let channel = GrpcChannel::connect("127.0.0.1", sock_addr.port(), H2Cfg::default()).await?;
  let pd = Rc::new(PdClient::with_channel(
    channel,
    CLUSTER_ID,
    sock_addr.to_string(),
  ));
  Ok(MockBatchPd {
    pd,
    stop_tx: Some(stop_tx),
    task,
  })
}

/// Seeds `cache` with `key_li.len()` contiguous regions (`region_id = 1..=R`).
pub fn seed_region_cache(
  cache: &mut LocalRegionCache,
  codec: &KeyspaceCodec,
  key_li: &[Vec<u8>],
  store_id: u64,
) {
  for (idx, logical_key) in key_li.iter().enumerate() {
    let region_id = u64::try_from(idx + 1).unwrap_or(1);
    let start_key = if idx == 0 {
      Vec::new()
    } else {
      codec.pack_key(logical_key)
    };
    let end_key = match key_li.get(idx + 1) {
      Some(next) => codec.pack_key(next),
      None => Vec::new(),
    };
    let peer = Peer {
      id: store_id,
      store_id,
      role: 0,
      is_witness: false,
    };
    let region = Region {
      id: region_id,
      start_key,
      end_key,
      region_epoch: Some(RegionEpoch {
        conf_ver: 1,
        version: 1,
      }),
      peer_li: vec![peer],
      ..Default::default()
    };
    let meta = RegionMeta::from_pd(&region, Some(&peer));
    cache.insert(meta);
  }
}
