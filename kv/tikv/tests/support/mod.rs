//! Minimal HTTP/2 peer and CDC event builders shared by the TiKV CDC tests.

use std::{
  cell::{Cell, RefCell},
  net::Ipv4Addr,
  rc::Rc,
  time::Duration,
};

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KvError, PdClient};
use anydb_kv_proto::{cdcpb, errorpb, metapb, pdpb};
use anydb_tuple::encode_memcmp;
use hio::{
  IoError, IoResult, JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut, WriteRentExt},
  chan::oneshot,
  tcp::listen,
  time::sleep,
};
use hio_trait::ErrorKind;
use prost::Message;

pub type TestResult = Result<(), KvError>;

/// One MemComparable scan range captured from a PD request.
pub type RangePair = (Vec<u8>, Vec<u8>);

/// Scan ranges captured from every PD request of one test.
pub type ScanLi = Rc<RefCell<Vec<RangePair>>>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_RESET: u8 = 0x3;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;

/// Minimal HTTP/2 peer used to script PD and store responses.
pub struct H2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
  buf_li: Vec<(u32, Vec<u8>)>,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  pub fn new(rx: Rx, tx: Tx) -> Self {
    Self {
      rx,
      tx,
      buf_li: Vec::new(),
    }
  }

  async fn read_exact(&mut self, n: usize) -> IoResult<Vec<u8>> {
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
      let mut buf = LocalBufMut::with_shared_cap(n - out.len());
      let (res, view) = self.rx.read(buf.slice_mut(0..n - out.len())).await;
      let cnt = res?;
      if cnt == 0 {
        return Err(IoError::new(ErrorKind::UnexpectedEof));
      }
      buf = view.into_inner();
      out.extend_from_slice(buf.as_slice());
    }
    Ok(out)
  }

  async fn read_frame(&mut self) -> IoResult<(u8, u8, u32, Vec<u8>)> {
    let head = self.read_exact(HEAD_LEN).await?;
    let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
    let payload = self.read_exact(len).await?;
    let id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff;
    Ok((head[3], head[4], id, payload))
  }

  async fn write_raw(&mut self, raw: &[u8]) -> IoResult<()> {
    let mut pos = 0;
    while pos < raw.len() {
      let buf = LocalBuf::copy_from_slice(&raw[pos..]);
      let total = buf.len();
      let (res, _) = self.tx.write(buf).await;
      let written = res?;
      pos += written;
      if written >= total {
        break;
      }
    }
    Ok(())
  }

  fn frame(kind: u8, flag: u8, id: u32, payload: &[u8]) -> Vec<u8> {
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

  pub async fn handshake(&mut self) -> IoResult<()> {
    let preface = self.read_exact(PREFACE.len()).await?;
    if preface != PREFACE {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    loop {
      let (kind, flag, ..) = self.read_frame().await?;
      if kind == FRAME_SETTINGS && flag & FLAG_ACK == 0 {
        self
          .write_raw(&Self::frame(FRAME_SETTINGS, FLAG_ACK, 0, &[]))
          .await?;
        self
          .write_raw(&Self::frame(FRAME_SETTINGS, 0, 0, &[]))
          .await?;
        return Ok(());
      }
    }
  }

  pub async fn send_head(&mut self, id: u32, trailer: bool) -> IoResult<()> {
    let mut block = Vec::new();
    if trailer {
      encode_hpack_literal(&mut block, b"grpc-status", b"0");
    } else {
      block.push(0x88);
      encode_hpack_literal(&mut block, b"content-type", b"application/grpc");
    }
    let flag = FLAG_END_HEADERS | if trailer { FLAG_END_STREAM } else { 0 };
    self
      .write_raw(&Self::frame(FRAME_HEADERS, flag, id, &block))
      .await
  }

  /// Sends one non-OK gRPC trailer status for a unary response.
  pub async fn send_trailer_status(&mut self, id: u32, code: u32, message: &str) -> IoResult<()> {
    let mut block = Vec::new();
    encode_hpack_literal(&mut block, b"grpc-status", code.to_string().as_bytes());
    if !message.is_empty() {
      encode_hpack_literal(&mut block, b"grpc-message", message.as_bytes());
    }
    let flag = FLAG_END_HEADERS | FLAG_END_STREAM;
    self
      .write_raw(&Self::frame(FRAME_HEADERS, flag, id, &block))
      .await
  }

  pub async fn send_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    self
      .write_raw(&Self::frame(FRAME_DATA, 0, id, &payload))
      .await
  }

  /// Sends one gRPC message split across DATA frames within the frame limit.
  pub async fn send_msg_split<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    const MAX_DATA: usize = 16_384;
    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    for chunk in payload.chunks(MAX_DATA) {
      self
        .write_raw(&Self::frame(FRAME_DATA, 0, id, chunk))
        .await?;
    }
    Ok(())
  }

  pub async fn send_reset(&mut self, id: u32) -> IoResult<()> {
    self
      .write_raw(&Self::frame(FRAME_RESET, 0, id, &8_u32.to_be_bytes()))
      .await
  }

  pub async fn next_grpc_msg(&mut self) -> IoResult<(u32, Vec<u8>)> {
    loop {
      for (id, buf) in &mut self.buf_li {
        if buf.len() < 5 {
          continue;
        }
        let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
        if buf.len() >= 5 + msg_len {
          let msg = buf[5..5 + msg_len].to_vec();
          buf.drain(..5 + msg_len);
          return Ok((*id, msg));
        }
      }
      let (kind, flag, id, payload) = self.read_frame().await?;
      match kind {
        FRAME_DATA => {
          if let Some((_, buf)) = self.buf_li.iter_mut().find(|(sid, _)| *sid == id) {
            buf.extend_from_slice(&payload);
          } else {
            self.buf_li.push((id, payload));
          }
        }
        FRAME_PING if flag & FLAG_ACK == 0 => {
          self
            .write_raw(&Self::frame(FRAME_PING, FLAG_ACK, 0, &payload))
            .await?;
        }
        _ => {}
      }
    }
  }
}

fn encode_hpack_literal(out: &mut Vec<u8>, name: &[u8], val: &[u8]) {
  out.push(0x00);
  out.push(name.len() as u8);
  out.extend_from_slice(name);
  out.push(val.len() as u8);
  out.extend_from_slice(val);
}

/// Sends one unary response head, body and trailer on `id`.
pub async fn send_unary<Rx: AsyncReadRent, Tx: AsyncWriteRent, M: Message>(
  srv: &mut H2Server<Rx, Tx>,
  id: u32,
  msg: &M,
) -> IoResult<()> {
  srv.send_head(id, false).await?;
  srv.send_msg(id, msg).await?;
  srv.send_head(id, true).await
}

pub fn encode(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  encode_memcmp(raw, &mut out);
  out
}

fn ok_header() -> pdpb::ResponseHeader {
  pdpb::ResponseHeader {
    cluster_id: 9,
    error: None,
  }
}

fn peer(store_id: u64) -> metapb::Peer {
  metapb::Peer {
    id: store_id,
    store_id,
    role: 0,
    is_witness: false,
  }
}

pub fn region(id: u64, start: Vec<u8>, end: Vec<u8>, store_id: u64) -> pdpb::PdRegion {
  pdpb::PdRegion {
    region: Some(metapb::Region {
      id,
      start_key: start,
      end_key: end,
      region_epoch: Some(metapb::RegionEpoch {
        conf_ver: 1,
        version: 1,
      }),
      peer_li: vec![peer(store_id)],
      ..Default::default()
    }),
    leader: Some(peer(store_id)),
    ..Default::default()
  }
}

pub fn scan_resp(region_li: Vec<pdpb::PdRegion>) -> pdpb::BatchScanRegionsResponse {
  pdpb::BatchScanRegionsResponse {
    header: Some(ok_header()),
    region_li,
  }
}

pub fn store_resp(address: &str) -> pdpb::GetStoreResponse {
  pdpb::GetStoreResponse {
    header: Some(ok_header()),
    store: Some(metapb::Store {
      id: 1,
      address: address.to_owned(),
      state: metapb::StoreState::Up as i32,
      ..Default::default()
    }),
  }
}

/// Decodes the single scan range of one PD request.
pub fn scan_range(raw: &[u8]) -> IoResult<RangePair> {
  let req =
    pdpb::BatchScanRegionsRequest::decode(raw).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  let range = req
    .range_li
    .first()
    .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
  Ok((range.start_key.clone(), range.end_key.clone()))
}

pub fn resolved_event(ts: u64, region_li: &[u64]) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: Vec::new(),
    resolved_ts: Some(cdcpb::ResolvedTs {
      region_li: region_li.to_vec(),
      ts,
      request_id: 0,
    }),
  }
}

pub fn error_event(region_id: u64) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: vec![cdcpb::Event {
      region_id,
      body: Some(cdcpb::event::Body::Error(Box::default())),
      ..Default::default()
    }],
    resolved_ts: None,
  }
}

pub fn region_not_found_event(region_id: u64) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: vec![cdcpb::Event {
      region_id,
      body: Some(cdcpb::event::Body::Error(Box::new(cdcpb::Error {
        region_not_found: Some(Box::new(errorpb::RegionNotFound { region_id })),
        ..Default::default()
      }))),
      ..Default::default()
    }],
    resolved_ts: None,
  }
}

/// One committed row followed by a region error and a store watermark.
pub fn kept_event(region_id: u64, key: &[u8], value: &[u8]) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: vec![
      cdcpb::Event {
        region_id,
        body: Some(cdcpb::event::Body::Entries(cdcpb::EventEntries {
          entry_li: vec![cdcpb::EventRow {
            start_ts: 1,
            commit_ts: 10,
            r#type: cdcpb::EventType::Commit as i32,
            op_type: cdcpb::OpType::Put as i32,
            key: key.to_vec(),
            value: value.to_vec(),
            ..Default::default()
          }],
        })),
        ..Default::default()
      },
      cdcpb::Event {
        region_id,
        body: Some(cdcpb::event::Body::Error(Box::default())),
        ..Default::default()
      },
    ],
    resolved_ts: Some(cdcpb::ResolvedTs {
      region_li: vec![region_id],
      ts: 100,
      request_id: 0,
    }),
  }
}

fn feed_req(raw: &[u8]) -> Option<cdcpb::ChangeDataRequest> {
  let req = cdcpb::ChangeDataRequest::decode(raw).ok()?;
  matches!(
    req.request,
    Some(cdcpb::change_data_request::Request::Register(_))
      | Some(cdcpb::change_data_request::Request::Deregister(_))
  )
  .then_some(req)
}

pub async fn next_feed<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  srv: &mut H2Server<Rx, Tx>,
) -> IoResult<(u32, cdcpb::ChangeDataRequest)> {
  loop {
    let (id, raw) = srv.next_grpc_msg().await?;
    if let Some(req) = feed_req(&raw) {
      return Ok((id, req));
    }
  }
}

/// Builds a live bootstrap channel whose peer only completes the handshake.
pub async fn bootstrap_channel() -> Result<
  (
    GrpcChannel,
    oneshot::OneshotTx<()>,
    hio::JoinHandle<IoResult<()>>,
  ),
  KvError,
> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))
    .map_err(|_| KvError::RegionError("bootstrap listener failed"))?;
  let addr = listener
    .local_addr()
    .map_err(|_| KvError::RegionError("bootstrap address unavailable"))?;
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = hio::try_spawn_local(async move {
    let (stream, _peer) = listener.accept().await?;
    let (rx, tx) = stream.into_split();
    H2Server::new(rx, tx).handshake().await?;
    let _ = stop_rx.await;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("bootstrap spawn failed"))?;
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("bootstrap connect failed"))?;
  Ok((channel, stop_tx, task))
}

/// One scripted HTTP/1.1 response for the keyspace creation tests.
pub struct HttpReply {
  pub status: u16,
  pub declared_len: u64,
  pub body: Vec<u8>,
  pub send_len: usize,
  pub delay: Duration,
}

impl HttpReply {
  pub fn json(status: u16, body: &[u8]) -> Self {
    Self {
      status,
      declared_len: body.len() as u64,
      body: body.to_vec(),
      send_len: body.len(),
      delay: Duration::ZERO,
    }
  }
}

/// Reads one HTTP/1.1 request head so the response is sent after the request.
async fn read_http_head(stream: &mut impl AsyncReadRent) -> IoResult<Vec<u8>> {
  let mut out = Vec::new();
  loop {
    let mut buf = LocalBufMut::with_shared_cap(1024);
    let (res, view) = stream.read(buf.slice_mut(0..1024)).await;
    let cnt = res?;
    if cnt == 0 {
      break;
    }
    buf = view.into_inner();
    out.extend_from_slice(&buf.as_slice()[..cnt]);
    if out.windows(4).any(|window| window == b"\r\n\r\n") {
      break;
    }
  }
  Ok(out)
}

/// Starts a minimal gRPC peer for the channel and one scripted HTTP response.
pub async fn pd_with_http(
  reply: HttpReply,
) -> Result<
  (
    PdClient,
    Rc<Cell<u32>>,
    oneshot::OneshotTx<()>,
    Vec<JoinHandle<IoResult<()>>>,
  ),
  KvError,
> {
  let grpc_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("grpc listen failed"))?;
  let grpc_addr = grpc_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("grpc address unavailable"))?;
  let http_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("http listen failed"))?;
  let http_addr = http_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("http address unavailable"))?;
  let (stop, stopped) = oneshot::channel::<()>();
  let grpc = hio::try_spawn_local(async move {
    let (stream, _) = grpc_listener.accept().await?;
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let _ = stopped.await;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("grpc peer spawn failed"))?;
  let request_cnt = Rc::new(Cell::new(0_u32));
  let server_cnt = Rc::clone(&request_cnt);
  let http = hio::try_spawn_local(async move {
    let (mut stream, _) = http_listener.accept().await?;
    let _head = read_http_head(&mut stream).await?;
    server_cnt.set(server_cnt.get().saturating_add(1));
    if !reply.delay.is_zero() {
      sleep(reply.delay).await;
    }
    let head = format!(
      "HTTP/1.1 {} test\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
      reply.status, reply.declared_len
    );
    let mut out = head.into_bytes();
    out.extend_from_slice(&reply.body[..reply.send_len]);
    stream
      .write_all(LocalBuf::copy_from_slice(&out))
      .await
      .0?;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("http peer spawn failed"))?;
  let channel = GrpcChannel::connect("127.0.0.1", grpc_addr.port(), H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("grpc connect failed"))?;
  let pd = PdClient::with_channel(channel, 9, format!("http://{http_addr}"));
  Ok((pd, request_cnt, stop, vec![grpc, http]))
}

/// Stops the scripted peers and reports their join results.
pub async fn finish_http(
  stop: oneshot::OneshotTx<()>,
  handles: Vec<JoinHandle<IoResult<()>>>,
) -> TestResult {
  stop
    .send(())
    .map_err(|_| KvError::RegionError("stop send failed"))?;
  for handle in handles {
    handle
      .await
      .map_err(|_| KvError::RegionError("peer join failed"))?
      .map_err(|err| KvError::Grpc(anydb_grpc::GrpcError::Io(err)))?;
  }
  Ok(())
}
