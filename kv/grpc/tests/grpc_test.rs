//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use core::{future::poll_fn, task::Poll};
use std::{
  collections::VecDeque,
  error,
  future::Future,
  io::{Read, Write},
  pin::pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_grpc::{
  BatchCmdMux, GrpcChannel, GrpcCompression, GrpcCompressionCfg, GrpcError, H2Cfg, H2CoreConn,
};
use anydb_kv_proto::{
  cdcpb::{
    ChangeDataEvent, ChangeDataRequest, Header, KvApi, Register, ResolvedTs,
    change_data_request::Request,
  },
  kvrpcpb::{GetRequest, GetResponse, HealthFeedback},
  path,
  tikvpb::{
    BatchCommandsEmptyRequest, BatchCommandsEmptyResponse, BatchCommandsRequest,
    BatchCommandsResponse, BatchReq, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use flate2::{
  Compression,
  read::GzDecoder,
  write::{GzEncoder, ZlibEncoder},
};
use hio::{
  IoError, MockRuntime,
  buf::{
    AsyncReadRent, AsyncWriteRent, BufResult, IoBuf, IoBufMut, IoBufMutExt, IoVecBuf, IoVecBufMut,
    LocalBuf, LocalBufMut,
  },
  sync::oneshot,
  time::{sleep, timeout_at},
};
use hio_mock::{MockDriver, MockSock};
use hio_req::{HpackDecoder, HpackEncoder};
use hio_trait::{ErrorKind, IoResult, Shutdown, TcpDriver};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_RST_STREAM: u8 = 0x3;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FRAME_GOAWAY: u8 = 0x7;
const FRAME_WINDOW_UPDATE: u8 = 0x8;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;

/// Mock socket adapter implementing the owning stream traits.
#[derive(Clone)]
struct MockIo {
  drv: Rc<MockDriver>,
  sock: Rc<MockSock>,
}

impl AsyncReadRent for MockIo {
  fn read<'a, B: IoBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_recv(&sock, buf).await }
  }

  fn read_vec<'a, B: IoVecBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_recv_vec(&sock, buf).await }
  }
}

impl AsyncWriteRent for MockIo {
  fn write<'a, B: IoBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_send(&sock, buf).await }
  }

  fn write_vec<'a, B: IoVecBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_send_vec(&sock, buf).await }
  }

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    drv.tcp_shutdown(&sock, Shutdown::Both).await
  }
}

/// One decoded frame.
struct Frame {
  kind: u8,
  flag: u8,
  id: u32,
  payload: Vec<u8>,
}

/// Header settings announced by the client.
#[derive(Default)]
struct SettingSeen {
  header_table: Option<u32>,
  enable_push: Option<u32>,
  initial_window: Option<u32>,
}

/// Scripted HTTP/2 server used by the tests.
struct Server {
  rx: MockIo,
  tx: MockIo,
  dec: HpackDecoder,
  enc: HpackEncoder,
  pending_li: VecDeque<Frame>,
}

impl Server {
  fn new(io: MockIo) -> Self {
    Self {
      rx: io.clone(),
      tx: io,
      dec: HpackDecoder::new(),
      enc: HpackEncoder::new(),
      pending_li: VecDeque::new(),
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

  async fn read_frame(&mut self) -> IoResult<Frame> {
    if let Some(frame) = self.pending_li.pop_front() {
      return Ok(frame);
    }
    let head = self.read_exact(HEAD_LEN).await?;
    let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
    let payload = self.read_exact(len).await?;
    Ok(Frame {
      kind: head[3],
      flag: head[4],
      id: u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff,
      payload,
    })
  }

  async fn write_raw(&mut self, raw: &[u8]) -> IoResult<()> {
    let mut pos = 0;
    while pos < raw.len() {
      let buf = LocalBuf::copy_from_slice(&raw[pos..]);
      let total = buf.len();
      let (res, back) = self.tx.write(buf).await;
      let written = res?;
      pos += written;
      let _ = back;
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

  async fn handshake(&mut self) -> IoResult<SettingSeen> {
    let preface = self.read_exact(PREFACE.len()).await?;
    assert_eq!(preface, PREFACE);
    let mut seen = SettingSeen::default();
    loop {
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_SETTINGS if frame.flag & FLAG_ACK == 0 => {
          let mut pos = 0;
          while pos + 6 <= frame.payload.len() {
            let key = u16::from_be_bytes([frame.payload[pos], frame.payload[pos + 1]]);
            let val = u32::from_be_bytes([
              frame.payload[pos + 2],
              frame.payload[pos + 3],
              frame.payload[pos + 4],
              frame.payload[pos + 5],
            ]);
            match key {
              0x1 => seen.header_table = Some(val),
              0x2 => seen.enable_push = Some(val),
              0x4 => seen.initial_window = Some(val),
              _ => {}
            }
            pos += 6;
          }
          // Advertise an empty table so every response block is a literal.
          self.enc.set_max_size(0);
          let frame = Self::frame(FRAME_SETTINGS, 0, 0, &[]);
          self.write_raw(&frame).await?;
          return Ok(seen);
        }
        _ => {}
      }
    }
  }

  /// Waits until the client acknowledges the server `SETTINGS`.
  async fn wait_settings_ack(&mut self) -> IoResult<()> {
    loop {
      let frame = self.read_frame().await?;
      if frame.kind == FRAME_SETTINGS && frame.flag & FLAG_ACK != 0 {
        return Ok(());
      }
      self.pending_li.push_back(frame);
    }
  }

  /// Waits for the next request `HEADERS` and returns its fields.
  async fn next_head(&mut self) -> IoResult<(u32, Vec<(String, String)>)> {
    loop {
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_HEADERS => {
          let field_li = self
            .dec
            .decode(&frame.payload, 64 * 1024)
            .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
          let field_li = field_li
            .into_iter()
            .map(|field| {
              (
                String::from_utf8_lossy(field.name.as_slice()).into_owned(),
                String::from_utf8_lossy(field.val.as_slice()).into_owned(),
              )
            })
            .collect();
          return Ok((frame.id, field_li));
        }
        FRAME_SETTINGS | FRAME_WINDOW_UPDATE | FRAME_PING => {}
        _ => {}
      }
    }
  }

  /// Waits for the next request `DATA` frame.
  async fn next_data(&mut self) -> IoResult<(u32, Vec<u8>)> {
    loop {
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_DATA => return Ok((frame.id, frame.payload)),
        FRAME_SETTINGS | FRAME_WINDOW_UPDATE | FRAME_PING => {}
        _ => {}
      }
    }
  }

  /// Reads one length-prefixed request message.
  async fn read_msg<M: Message + Default>(&mut self) -> IoResult<M> {
    let (_id, raw) = self.next_data().await?;
    if raw.len() < 5 || raw[0] != 0 {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
    M::decode(&raw[5..5 + len]).map_err(|_| IoError::new(ErrorKind::InvalidData))
  }

  /// Reads one gRPC frame and returns its compression flag and payload.
  async fn read_grpc_frame(&mut self) -> IoResult<(u8, Vec<u8>)> {
    let (_id, raw) = self.next_data().await?;
    if raw.len() < 5 {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
    if raw.len() < 5 + len {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    Ok((raw[0], raw[5..5 + len].to_vec()))
  }

  /// Reads frames until a `WINDOW_UPDATE` for `stream_id` and the connection.
  async fn read_window_update_pair(&mut self, stream_id: u32) -> IoResult<(bool, bool)> {
    let mut conn = false;
    let mut stream = false;
    while !(conn && stream) {
      let frame = self.read_frame().await?;
      if frame.kind == FRAME_WINDOW_UPDATE {
        if frame.id == 0 {
          conn = true;
        } else if frame.id == stream_id {
          stream = true;
        }
      }
      if frame.kind == FRAME_RST_STREAM {
        break;
      }
    }
    Ok((conn, stream))
  }

  async fn send_head(
    &mut self,
    id: u32,
    field_li: &[(&str, &str)],
    end_stream: bool,
  ) -> IoResult<()> {
    let mut block = LocalBufMut::with_shared_cap(256);
    for &(name, val) in field_li {
      self.enc.encode_header(&mut block, name, val);
    }
    let flag = FLAG_END_HEADERS | if end_stream { FLAG_END_STREAM } else { 0 };
    let frame = Self::frame(FRAME_HEADERS, flag, id, block.as_slice());
    self.write_raw(&frame).await
  }

  async fn send_data(&mut self, id: u32, payload: &[u8], end_stream: bool) -> IoResult<()> {
    let flag = if end_stream { FLAG_END_STREAM } else { 0 };
    let frame = Self::frame(FRAME_DATA, flag, id, payload);
    self.write_raw(&frame).await
  }

  async fn send_window(&mut self, id: u32, inc: u32) -> IoResult<()> {
    let frame = Self::frame(FRAME_WINDOW_UPDATE, 0, id, &inc.to_be_bytes());
    self.write_raw(&frame).await
  }
}

/// Encodes one gRPC message with its five-byte prefix.
fn grpc_payload<M: Message>(msg: &M) -> Vec<u8> {
  grpc_frame(0, &msg.encode_to_vec())
}

/// Wraps an encoded payload with one gRPC frame flag.
fn grpc_frame(flag: u8, body: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(5 + body.len());
  out.push(flag);
  out.extend_from_slice(&(body.len() as u32).to_be_bytes());
  out.extend_from_slice(body);
  out
}

/// Compresses one payload as RFC 1952 gzip.
fn gzip_encode(raw: &[u8], level: u32) -> Result<Vec<u8>, hio::IoError> {
  let mut enc = GzEncoder::new(Vec::new(), Compression::new(level));
  enc
    .write_all(raw)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  enc
    .finish()
    .map_err(|_| IoError::new(ErrorKind::InvalidData))
}

/// Compresses one payload as RFC 1950 zlib.
fn zlib_encode(raw: &[u8]) -> Result<Vec<u8>, hio::IoError> {
  let mut enc = ZlibEncoder::new(Vec::new(), Compression::new(2));
  enc
    .write_all(raw)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  enc
    .finish()
    .map_err(|_| IoError::new(ErrorKind::InvalidData))
}

/// Inflates one gzip payload.
fn gzip_decode(raw: &[u8]) -> Result<Vec<u8>, hio::IoError> {
  let mut out = Vec::new();
  GzDecoder::new(raw)
    .read_to_end(&mut out)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  Ok(out)
}

/// Deterministic high-entropy bytes that gzip cannot shrink.
fn high_entropy(len: usize) -> Vec<u8> {
  let mut state = 0x9e37_79b9_7f4a_7c15u64;
  let mut out = Vec::with_capacity(len);
  for _ in 0..len {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    out.push((state >> 24) as u8);
  }
  out
}

fn pair(rt: &MockRuntime) -> TestResult2<(MockIo, MockIo)> {
  let (a, b) = rt.driver().tcp_pair()?;
  let drv = Rc::clone(rt.driver());
  Ok((
    MockIo {
      drv: Rc::clone(&drv),
      sock: Rc::new(a),
    },
    MockIo {
      drv,
      sock: Rc::new(b),
    },
  ))
}

type TestResult2<T> = Result<T, hio::IoError>;

fn header<'a>(field_li: &'a [(String, String)], name: &str) -> Option<&'a str> {
  field_li
    .iter()
    .find(|(key, _)| key == name)
    .map(|(_, val)| val.as_str())
}

#[test]
fn unary_response_trailer_and_trailer_only_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      let seen = s.handshake().await?;

      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::KV_GET));
      let req: GetRequest = s.read_msg().await?;
      assert_eq!(req.key, b"key");
      s.send_head(
        id,
        &[(":status", "200"), ("content-type", "application/grpc")],
        false,
      )
      .await?;
      let resp = GetResponse {
        value: b"value".to_vec(),
        ..GetResponse::default()
      };
      s.send_data(id, &grpc_payload(&resp), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;

      let (id2, field_li2) = s.next_head().await?;
      assert_eq!(header(&field_li2, ":path"), Some(path::tikv::KV_GET));
      let _req2: GetRequest = s.read_msg().await?;
      s.send_head(
        id2,
        &[
          (":status", "200"),
          ("content-type", "application/grpc"),
          ("grpc-status", "3"),
          ("grpc-message", "bad%20request"),
        ],
        true,
      )
      .await?;
      let _ = release_rx.await;
      Ok::<SettingSeen, hio::IoError>(seen)
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let req = GetRequest {
      key: b"key".to_vec(),
      version: 1,
      ..GetRequest::default()
    };
    let budget = TimeoutBudget::empty();
    let resp: GetResponse = channel
      .unary(path::tikv::KV_GET, &req, budget, Instant::now())
      .await?;
    assert_eq!(resp.value, b"value");

    let err = match channel
      .unary::<_, GetResponse>(path::tikv::KV_GET, &req, budget, Instant::now())
      .await
    {
      Ok(_) => return Err("expected a status error".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Status(status) => {
        assert_eq!(status.code, 3);
        assert_eq!(status.message, "bad request");
      }
      other => return Err(format!("unexpected error: {other}").into()),
    }

    let _ = release_tx.send(());
    let seen = srv.await??;
    assert_eq!(seen.header_table, Some(0));
    assert_eq!(seen.enable_push, Some(0));
    assert_eq!(seen.initial_window, Some(4 * 1024 * 1024));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fragmented_and_coalesced_frame_plus_window_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;

      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      let resp = GetResponse {
        value: vec![1u8; 700],
        ..GetResponse::default()
      };
      let mut all = Vec::new();
      let mut block = LocalBufMut::with_shared_cap(64);
      s.enc.encode_header(&mut block, ":status", "200");
      s.enc
        .encode_header(&mut block, "content-type", "application/grpc");
      all.extend_from_slice(&Server::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS,
        id,
        block.as_slice(),
      ));
      all.extend_from_slice(&Server::frame(FRAME_DATA, 0, id, &grpc_payload(&resp)));
      let mut tail = LocalBufMut::with_shared_cap(32);
      s.enc.encode_header(&mut tail, "grpc-status", "0");
      all.extend_from_slice(&Server::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS | FLAG_END_STREAM,
        id,
        tail.as_slice(),
      ));
      // One byte per write exercises the split-read path.
      for byte in &all {
        s.write_raw(&[*byte]).await?;
      }
      let (conn_ack, stream_ack) = s.read_window_update_pair(id).await?;
      assert!(conn_ack);
      assert!(stream_ack);

      // The second response arrives as one coalesced buffer.
      let (id2, _) = s.next_head().await?;
      let _req2: GetRequest = s.read_msg().await?;
      let resp2 = GetResponse {
        value: vec![2u8; 700],
        ..GetResponse::default()
      };
      let mut merged = Vec::new();
      let mut block = LocalBufMut::with_shared_cap(64);
      s.enc.encode_header(&mut block, ":status", "200");
      merged.extend_from_slice(&Server::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS,
        id2,
        block.as_slice(),
      ));
      merged.extend_from_slice(&Server::frame(FRAME_DATA, 0, id2, &grpc_payload(&resp2)));
      let mut tail = LocalBufMut::with_shared_cap(32);
      s.enc.encode_header(&mut tail, "grpc-status", "0");
      merged.extend_from_slice(&Server::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS | FLAG_END_STREAM,
        id2,
        tail.as_slice(),
      ));
      s.write_raw(&merged).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      initial_window: 1024,
      max_header_block: 64 * 1024,
      ..H2Cfg::default()
    };
    let conn = H2CoreConn::from_split("test", client.clone(), client, cfg)?;
    let channel = GrpcChannel::with_conn(conn);
    let req = GetRequest {
      key: b"k".to_vec(),
      ..GetRequest::default()
    };
    let budget = TimeoutBudget::empty();
    let first: GetResponse = channel
      .unary(path::tikv::KV_GET, &req, budget, Instant::now())
      .await?;
    assert_eq!(first.value, vec![1u8; 700]);
    let second: GetResponse = channel
      .unary(path::tikv::KV_GET, &req, budget, Instant::now())
      .await?;
    assert_eq!(second.value, vec![2u8; 700]);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ping_ack_and_goaway_marks_connection_unusable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let ping = Server::frame(FRAME_PING, 0, 0, b"12345678");
      s.write_raw(&ping).await?;
      loop {
        let frame = s.read_frame().await?;
        if frame.kind == FRAME_PING && frame.flag & FLAG_ACK != 0 {
          assert_eq!(frame.payload, b"12345678");
          break;
        }
      }
      let goaway = Server::frame(FRAME_GOAWAY, 0, 0, &[0, 0, 0, 0, 0, 0, 0, 0]);
      s.write_raw(&goaway).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    for _ in 0..200 {
      if !conn.is_usable() {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    assert!(!conn.is_usable());
    let err = match conn.open(path::tikv::KV_GET, &[]) {
      Ok(_) => return Err("new stream after GOAWAY must fail".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Closed));
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_dispatches_health_and_cleans_timed_out_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      for _ in 0..2 {
        let raw = match s.next_data().await {
          Ok((_, raw)) => raw,
          Err(_) => break,
        };
        if raw.len() < 5 {
          continue;
        }
        let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
        let req = BatchCommandsRequest::decode(&raw[5..5 + len])
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        let test_id = match req.request_li[0].cmd.as_ref() {
          Some(BatchCmd::Empty(empty)) => empty.test_id,
          _ => 0,
        };
        if test_id == 99 {
          continue;
        }
        let resp = BatchCommandsResponse {
          response_li: vec![BatchResp {
            cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
              test_id,
            })),
          }],
          request_id_li: req.request_id_li.clone(),
          transport_layer_load: 280,
          health_feedback: Some(HealthFeedback {
            store_id: 5,
            feedback_seq_no: 1,
            slow_score: 77,
          }),
        };
        s.send_data(id, &grpc_payload(&resp), false).await?;
      }
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let mux = BatchCmdMux::open(&channel)?;
    let req = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 1,
        delay_time: 0,
      })),
    };
    let resp = mux
      .submit(req, TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 1),
      _ => return Err("unexpected batch response".into()),
    }
    assert_eq!(mux.health_feedback().map(|h| h.slow_score), Some(77));
    assert_eq!(mux.transport_layer_load(), 280);
    assert_eq!(mux.pending_cnt(), 0);

    let dropped = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 99,
        delay_time: 0,
      })),
    };
    let deadline = Instant::now() + Duration::from_millis(20);
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let err = match mux.submit(dropped, budget, Instant::now()).await {
      Ok(_) => return Err("dropped reply must time out".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Timeout(_)));
    assert_eq!(mux.pending_cnt(), 0);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn event_feed_v2_sends_multiplexing_feature_and_ticdc_version() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::cdc::EVENT_FEED_V2));
      assert_eq!(header(&field_li, "features"), Some("stream-multiplexing"));
      let req: ChangeDataRequest = s.read_msg().await?;
      assert_eq!(
        req.header.as_ref().map(|h| h.ticdc_version.as_str()),
        Some("9.0.0")
      );
      assert_eq!(req.kv_api, KvApi::TxnKv as i32);
      let event = ChangeDataEvent {
        event_li: Vec::new(),
        resolved_ts: Some(ResolvedTs {
          region_li: vec![7],
          ts: 99,
          request_id: req.request_id,
        }),
      };
      s.send_data(id, &grpc_payload(&event), false).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let (sender, mut receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    let req = ChangeDataRequest {
      header: Some(Header {
        cluster_id: 1,
        ticdc_version: "9.0.0".to_string(),
      }),
      region_id: 7,
      request_id: 11,
      kv_api: KvApi::TxnKv as i32,
      request: Some(Request::Register(Register {})),
      ..ChangeDataRequest::default()
    };
    sender.send_msg(&req).await?;
    let event: ChangeDataEvent = receiver.recv_msg().await?;
    let Some(resolved) = event.resolved_ts else {
      return Err("missing resolved timestamp".into());
    };
    assert_eq!(resolved.region_li, vec![7]);
    assert_eq!(resolved.ts, 99);
    assert_eq!(resolved.request_id, 11);
    sender.close_send().await?;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

const PEER_FRAME: usize = 16_384;

#[test]
fn data_payload_splits_at_peer_frame_size() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let req = ChangeDataRequest {
      header: Some(Header {
        cluster_id: 1,
        ticdc_version: "9.0.0".to_string(),
      }),
      region_id: 3,
      request_id: 5,
      kv_api: KvApi::TxnKv as i32,
      start_key: vec![7u8; 40 * 1024],
      request: Some(Request::Register(Register {})),
      ..ChangeDataRequest::default()
    };
    let expected = req.encoded_len() + 5;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, _) = s.next_head().await?;
      let mut msg = Vec::new();
      let mut frame_cnt = 0;
      while msg.len() < expected {
        let (_, payload) = s.next_data().await?;
        assert!(payload.len() <= PEER_FRAME);
        frame_cnt += 1;
        msg.extend_from_slice(&payload);
      }
      assert!(frame_cnt > 2);
      let req = ChangeDataRequest::decode(&msg[5..expected])
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.start_key.len(), 40 * 1024);
      let _ = s.send_window(id, 1024).await;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let (sender, _receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn outbound_flow_control_waits_for_window_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let req = ChangeDataRequest {
      header: Some(Header {
        cluster_id: 1,
        ticdc_version: "9.0.0".to_string(),
      }),
      region_id: 3,
      request_id: 5,
      kv_api: KvApi::TxnKv as i32,
      start_key: vec![9u8; 80 * 1024],
      request: Some(Request::Register(Register {})),
      ..ChangeDataRequest::default()
    };
    let expected = req.encoded_len() + 5;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, _) = s.next_head().await?;
      let mut msg = Vec::new();
      while msg.len() < 65_535 {
        let (_, payload) = s.next_data().await?;
        msg.extend_from_slice(&payload);
      }
      assert_eq!(msg.len(), 65_535);
      s.send_window(0, 65_535).await?;
      s.send_window(id, 65_535).await?;
      while msg.len() < expected {
        let (_, payload) = s.next_data().await?;
        msg.extend_from_slice(&payload);
      }
      let req = ChangeDataRequest::decode(&msg[5..expected])
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.start_key.len(), 80 * 1024);
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let (sender, _receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_drop_sends_at_most_one_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Dropping without close sends exactly one RST_STREAM(CANCEL).
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (_, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      let _ = release_rx.await;
      let mut reset_cnt = 0;
      let deadline = Instant::now() + Duration::from_millis(10);
      while let Ok(Ok(frame)) = timeout_at(deadline, s.read_frame()).await {
        if frame.kind == FRAME_RST_STREAM {
          reset_cnt += 1;
        }
      }
      assert_eq!(reset_cnt, 1);
      Ok::<(), hio::IoError>(())
    })?;
    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let mux = BatchCmdMux::open(&channel)?;
    drop(mux);
    let _ = release_tx.send(());
    srv.await??;

    // Dropping after close still cancels the unfinished response direction, so
    // the server sees exactly one reset rather than leaked stream work.
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      s.next_head().await?;
      let _ = release_rx.await;
      let mut reset_cnt = 0;
      let deadline = Instant::now() + Duration::from_millis(10);
      while let Ok(Ok(frame)) = timeout_at(deadline, s.read_frame()).await {
        if frame.kind == FRAME_RST_STREAM {
          reset_cnt += 1;
        }
      }
      assert_eq!(reset_cnt, 1);
      Ok::<(), hio::IoError>(())
    })?;
    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let mux = BatchCmdMux::open(&channel)?;
    mux.close().await?;
    drop(mux);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dropping_parked_receiver_sends_reset_and_wakes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (_, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::cdc::EVENT_FEED_V2));
      let _ = release_rx.await;
      let mut reset_cnt = 0;
      let deadline = Instant::now() + Duration::from_millis(10);
      while let Ok(Ok(frame)) = timeout_at(deadline, s.read_frame()).await {
        if frame.kind == FRAME_RST_STREAM {
          reset_cnt += 1;
        }
      }
      assert_eq!(reset_cnt, 1);
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let (_sender, mut receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    let task = hio::try_spawn_local(async move {
      let _ = receiver.recv_msg::<ChangeDataEvent>().await;
    })?;
    hio::yield_now().await;
    task.abort();
    hio::yield_now().await;
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn out_of_range_max_frame_setting_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      // SETTINGS_MAX_FRAME_SIZE below the protocol minimum.
      let mut payload = Vec::new();
      payload.extend_from_slice(&5u16.to_be_bytes());
      payload.extend_from_slice(&16_000u32.to_be_bytes());
      let frame = Server::frame(FRAME_SETTINGS, 0, 0, &payload);
      s.write_raw(&frame).await?;
      let deadline = Instant::now() + Duration::from_millis(20);
      let mut kind_li = Vec::new();
      loop {
        let frame = match timeout_at(deadline, s.read_frame()).await {
          Ok(Ok(frame)) => frame,
          _ => break,
        };
        kind_li.push(frame.kind);
        if frame.kind == FRAME_GOAWAY {
          let code = u32::from_be_bytes([
            frame.payload[4],
            frame.payload[5],
            frame.payload[6],
            frame.payload[7],
          ]);
          assert_eq!(code, 1);
          break;
        }
      }
      assert!(kind_li.contains(&FRAME_GOAWAY), "client kinds: {kind_li:?}");
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    srv.await??;
    assert!(!conn.is_usable());
    let err = match conn.open(path::tikv::KV_GET, &[]) {
      Ok(_) => return Err("connection must reject new streams".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Closed));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn half_closed_sender_keeps_receiver_alive() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::cdc::EVENT_FEED_V2));
      let req: ChangeDataRequest = s.read_msg().await?;
      let event = ChangeDataEvent {
        event_li: Vec::new(),
        resolved_ts: Some(ResolvedTs {
          region_li: vec![req.region_id],
          ts: 77,
          request_id: req.request_id,
        }),
      };
      s.send_head(id, &[(":status", "200")], false).await?;
      s.send_data(id, &grpc_payload(&event), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let (sender, mut receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    let req = ChangeDataRequest {
      header: Some(Header {
        cluster_id: 1,
        ticdc_version: "9.0.0".to_string(),
      }),
      region_id: 4,
      request_id: 8,
      kv_api: KvApi::TxnKv as i32,
      request: Some(Request::Register(Register {})),
      ..ChangeDataRequest::default()
    };
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    drop(sender);
    let event: ChangeDataEvent = receiver.recv_msg().await?;
    assert_eq!(event.resolved_ts.as_ref().map(|r| r.ts), Some(77));
    let status = receiver.recv_status().await?;
    assert_eq!(status.code, 0);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_submit_times_out_with_zero_peer_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (ready_tx, ready_rx) = oneshot::channel();
    let (done_tx, done_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      // SETTINGS_INITIAL_WINDOW_SIZE = 0 leaves every stream without credit.
      let mut payload = Vec::new();
      payload.extend_from_slice(&4u16.to_be_bytes());
      payload.extend_from_slice(&0u32.to_be_bytes());
      let frame = Server::frame(FRAME_SETTINGS, 0, 0, &payload);
      s.write_raw(&frame).await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      // One ACK for the handshake settings, one for the zero window.
      s.wait_settings_ack().await?;
      s.wait_settings_ack().await?;
      let _ = ready_tx.send(());

      // The first submit must give up without emitting any DATA frame.
      let _ = done_rx.await;
      let probe = Instant::now() + Duration::from_millis(2);
      if let Ok(Ok(frame)) = timeout_at(probe, s.read_frame()).await {
        assert_ne!(frame.kind, FRAME_DATA, "client sent DATA without credit");
      }

      // Grant credit: the stream must still carry a well-framed message.
      s.send_window(0, 65_535).await?;
      s.send_window(id, 65_535).await?;
      let (_, raw) = s.next_data().await?;
      let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
      let req = BatchCommandsRequest::decode(&raw[5..5 + len])
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      let test_id = match req.request_li[0].cmd.as_ref() {
        Some(BatchCmd::Empty(empty)) => empty.test_id,
        _ => 0,
      };
      assert_eq!(test_id, 2);
      let resp = BatchCommandsResponse {
        response_li: vec![BatchResp {
          cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
            test_id,
          })),
        }],
        request_id_li: req.request_id_li.clone(),
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(id, &grpc_payload(&resp), false).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let mux = BatchCmdMux::open(&channel)?;
    let _ = ready_rx.await;
    let deadline = Instant::now() + Duration::from_millis(10);
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let first = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 1,
        delay_time: 0,
      })),
    };
    let err = match mux.submit(first, budget, Instant::now()).await {
      Ok(_) => return Err("submit must time out with a zero window".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Timeout(TimeoutKind::Statement) => {}
      other => return Err(format!("unexpected error: {other}").into()),
    }
    assert_eq!(mux.pending_cnt(), 0);
    let _ = done_tx.send(());

    let second = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 2,
        delay_time: 0,
      })),
    };
    let resp = mux
      .submit(second, TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 2),
      _ => return Err("unexpected batch response".into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gzip_small_message_keeps_identity_frame_and_negotiates_header() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      assert_eq!(
        header(&field_li, "grpc-accept-encoding"),
        Some("identity,gzip")
      );
      let (flag, body) = s.read_grpc_frame().await?;
      assert_eq!(flag, 0);
      let req =
        GetRequest::decode(body.as_slice()).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.key, b"k");
      let resp = GetResponse {
        value: b"v".to_vec(),
        ..GetResponse::default()
      };
      s.send_head(
        id,
        &[(":status", "200"), ("content-type", "application/grpc")],
        false,
      )
      .await?;
      s.send_data(id, &grpc_payload(&resp), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        outbound: GrpcCompression::gzip(2, 4096),
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let conn = H2CoreConn::from_split("test", client.clone(), client, cfg)?;
    let channel = GrpcChannel::with_conn(conn);
    let req = GetRequest {
      key: b"k".to_vec(),
      ..GetRequest::default()
    };
    let resp: GetResponse = channel
      .unary(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    assert_eq!(resp.value, b"v");
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gzip_large_compressible_message_roundtrips() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let key = vec![b'a'; 4096];
    let expected_key = key.clone();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      let (flag, body) = s.read_grpc_frame().await?;
      assert_eq!(flag, 1);
      let raw = gzip_decode(&body)?;
      let req =
        GetRequest::decode(raw.as_slice()).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.key, expected_key);
      let resp = GetResponse {
        value: vec![b'z'; 4096],
        ..GetResponse::default()
      };
      let compressed = gzip_encode(&resp.encode_to_vec(), 2)?;
      s.send_head(
        id,
        &[
          (":status", "200"),
          ("content-type", "application/grpc"),
          ("grpc-encoding", "gzip"),
        ],
        false,
      )
      .await?;
      s.send_data(id, &grpc_frame(1, &compressed), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        outbound: GrpcCompression::gzip(2, 1024),
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let conn = H2CoreConn::from_split("test", client.clone(), client, cfg)?;
    let channel = GrpcChannel::with_conn(conn);
    let req = GetRequest {
      key,
      ..GetRequest::default()
    };
    let resp: GetResponse = channel
      .unary(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    assert_eq!(resp.value, vec![b'z'; 4096]);
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn incompressible_payload_falls_back_to_identity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let key = high_entropy(8192);
    let expected_key = key.clone();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      let (flag, body) = s.read_grpc_frame().await?;
      assert_eq!(flag, 0);
      let req =
        GetRequest::decode(body.as_slice()).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(req.key, expected_key);
      let resp = GetResponse {
        value: b"ok".to_vec(),
        ..GetResponse::default()
      };
      s.send_head(id, &[(":status", "200")], false).await?;
      s.send_data(id, &grpc_payload(&resp), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        outbound: GrpcCompression::gzip(2, 1024),
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let conn = H2CoreConn::from_split("test", client.clone(), client, cfg)?;
    let channel = GrpcChannel::with_conn(conn);
    let req = GetRequest {
      key,
      ..GetRequest::default()
    };
    let resp: GetResponse = channel
      .unary(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    assert_eq!(resp.value, b"ok");
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compressed_frame_follows_declared_encoding() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;

      // RFC 1950 deflate is accepted for TiKV clusters configured that way.
      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      let resp = GetResponse {
        value: b"deflate".to_vec(),
        ..GetResponse::default()
      };
      s.send_head(
        id,
        &[(":status", "200"), ("grpc-encoding", "deflate")],
        false,
      )
      .await?;
      s.send_data(
        id,
        &grpc_frame(1, &zlib_encode(&resp.encode_to_vec())?),
        false,
      )
      .await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;

      // A compressed frame under `identity` is a protocol violation.
      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      s.send_head(
        id,
        &[(":status", "200"), ("grpc-encoding", "identity")],
        false,
      )
      .await?;
      s.send_data(id, &grpc_frame(1, &gzip_encode(b"bad", 2)?), false)
        .await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;

      // Unknown encodings are rejected, not guessed.
      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      s.send_head(
        id,
        &[(":status", "200"), ("grpc-encoding", "snappy")],
        false,
      )
      .await?;
      s.send_data(id, &grpc_frame(1, &gzip_encode(b"bad", 2)?), false)
        .await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;

      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let req = GetRequest {
      key: b"k".to_vec(),
      ..GetRequest::default()
    };
    let resp: GetResponse = channel
      .unary(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    assert_eq!(resp.value, b"deflate");

    let err = match channel
      .unary::<_, GetResponse>(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await
    {
      Ok(_) => return Err("identity-encoded compressed frame must fail".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Protocol(msg) => assert_eq!(msg, "compressed frame with identity encoding"),
      other => return Err(format!("unexpected error: {other}").into()),
    }

    let err = match channel
      .unary::<_, GetResponse>(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await
    {
      Ok(_) => return Err("unknown encoding must fail".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Protocol(msg) => assert_eq!(msg, "unsupported grpc-encoding"),
      other => return Err(format!("unexpected error: {other}").into()),
    }

    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn decompression_bomb_is_rejected_at_the_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, _) = s.next_head().await?;
      let _req: GetRequest = s.read_msg().await?;
      let bomb = vec![0u8; 1024];
      s.send_head(id, &[(":status", "200"), ("grpc-encoding", "gzip")], false)
        .await?;
      s.send_data(id, &grpc_frame(1, &gzip_encode(&bomb, 9)?), false)
        .await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        max_decode_byte_cnt: 256,
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let conn = H2CoreConn::from_split("test", client.clone(), client, cfg)?;
    let channel = GrpcChannel::with_conn(conn);
    let req = GetRequest {
      key: b"k".to_vec(),
      ..GetRequest::default()
    };
    let err = match channel
      .unary::<_, GetResponse>(
        path::tikv::KV_GET,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await
    {
      Ok(_) => return Err("a decompression bomb must be rejected".into()),
      Err(err) => err,
    };
    match err {
      GrpcError::Protocol(msg) => assert!(msg.contains("max_decode_byte_cnt"), "{msg}"),
      other => return Err(format!("unexpected error: {other}").into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_roundtrips_mixed_compressed_frame() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      assert_eq!(header(&field_li, "grpc-encoding"), Some("gzip"));
      s.send_head(id, &[(":status", "200"), ("grpc-encoding", "gzip")], false)
        .await?;
      for expected_flag in [0u8, 1u8] {
        let (flag, body) = s.read_grpc_frame().await?;
        assert_eq!(flag, expected_flag);
        let raw = if flag == 0 { body } else { gzip_decode(&body)? };
        let req = BatchCommandsRequest::decode(raw.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        let cmd = match req.request_li.into_iter().next() {
          Some(BatchReq { cmd: Some(cmd) }) => cmd,
          _ => return Err(IoError::new(ErrorKind::InvalidData)),
        };
        let response = match cmd {
          BatchCmd::Empty(empty) => batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
            test_id: empty.test_id,
          }),
          BatchCmd::Get(_) => batch_resp::Cmd::Get(GetResponse {
            value: vec![b'r'; 4096],
            ..GetResponse::default()
          }),
          _ => return Err(IoError::new(ErrorKind::InvalidData)),
        };
        let resp = BatchCommandsResponse {
          response_li: vec![BatchResp {
            cmd: Some(response),
          }],
          request_id_li: req.request_id_li.clone(),
          transport_layer_load: 0,
          health_feedback: None,
        };
        let payload = if expected_flag == 0 {
          grpc_payload(&resp)
        } else {
          grpc_frame(1, &gzip_encode(&resp.encode_to_vec(), 2)?)
        };
        s.send_data(id, &payload, false).await?;
      }
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let cfg = H2Cfg {
      compression: GrpcCompressionCfg {
        outbound: GrpcCompression::gzip(2, 1024),
        ..GrpcCompressionCfg::default()
      },
      ..H2Cfg::default()
    };
    let conn = H2CoreConn::from_split("test", client.clone(), client, cfg)?;
    let channel = GrpcChannel::with_conn(conn);
    let mux = BatchCmdMux::open(&channel)?;
    let small = BatchReq {
      cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
        test_id: 7,
        delay_time: 0,
      })),
    };
    let resp = mux
      .submit(small, TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 7),
      _ => return Err("unexpected small batch response".into()),
    }
    let large = BatchReq {
      cmd: Some(BatchCmd::Get(GetRequest {
        key: vec![b'k'; 4096],
        ..GetRequest::default()
      })),
    };
    let resp = mux
      .submit(large, TimeoutBudget::empty(), Instant::now())
      .await?;
    match resp.cmd {
      Some(batch_resp::Cmd::Get(get)) => assert_eq!(get.value, vec![b'r'; 4096]),
      _ => return Err("unexpected large batch response".into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn batch_mux_coalesces_concurrent_local_requests() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, field_li) = s.next_head().await?;
      assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
      s.send_head(id, &[(":status", "200")], false).await?;

      let (_flag, body) = s.read_grpc_frame().await?;
      let req = BatchCommandsRequest::decode(body.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      assert_eq!(
        req.request_li.len(),
        2,
        "concurrent submits should coalesce into one frame"
      );
      let mut response_li = Vec::with_capacity(2);
      for item in req.request_li {
        let test_id = match item.cmd {
          Some(BatchCmd::Empty(empty)) => empty.test_id,
          _ => return Err(IoError::new(ErrorKind::InvalidData)),
        };
        response_li.push(BatchResp {
          cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
            test_id,
          })),
        });
      }
      let resp = BatchCommandsResponse {
        response_li,
        request_id_li: req.request_id_li,
        transport_layer_load: 0,
        health_feedback: None,
      };
      s.send_data(id, &grpc_payload(&resp), false).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let conn = H2CoreConn::from_split("test", client.clone(), client, H2Cfg::default())?;
    let channel = GrpcChannel::with_conn(conn);
    let mux = Rc::new(BatchCmdMux::open(&channel)?);
    let mut f1 = pin!(mux.submit(
      BatchReq {
        cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
          test_id: 11,
          delay_time: 0,
        })),
      },
      TimeoutBudget::empty(),
      Instant::now(),
    ));
    let mut f2 = pin!(mux.submit(
      BatchReq {
        cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
          test_id: 22,
          delay_time: 0,
        })),
      },
      TimeoutBudget::empty(),
      Instant::now(),
    ));
    let mut r1_out = None;
    let mut r2_out = None;
    poll_fn(|cx| {
      if r1_out.is_none()
        && let Poll::Ready(res) = f1.as_mut().poll(cx)
      {
        r1_out = Some(res);
      }
      if r2_out.is_none()
        && let Poll::Ready(res) = f2.as_mut().poll(cx)
      {
        r2_out = Some(res);
      }
      if r1_out.is_some() && r2_out.is_some() {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;
    let r1 = r1_out.ok_or("missing waiter 1")??;
    let r2 = r2_out.ok_or("missing waiter 2")??;
    match r1.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 11),
      _ => return Err("unexpected response for waiter 1".into()),
    }
    match r2.cmd {
      Some(batch_resp::Cmd::Empty(empty)) => assert_eq!(empty.test_id, 22),
      _ => return Err("unexpected response for waiter 2".into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
