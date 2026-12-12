//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use std::{
  collections::VecDeque,
  error,
  future::Future,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::{GetRequest, GetResponse},
  path,
};
use hio::{
  IoError, MockRuntime,
  buf::{
    AsyncReadRent, AsyncReadRentVec, AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut,
    IoBufMutExt, IoVecBuf, IoVecBufMut, LocalBuf, LocalBufMut,
  },
  chan::oneshot,
  http::h2::hpack::{HpackDecoder, HpackEncoder},
  time::{sleep, timeout_at},
};
use hio_mock::{MockDriver, MockSock};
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
}

impl AsyncReadRentVec for MockIo {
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

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    drv.tcp_shutdown(&sock, Shutdown::Both).await
  }
}

impl AsyncWriteRentVec for MockIo {
  fn write_vec<'a, B: IoVecBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_send_vec(&sock, buf).await }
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

  /// Waits for the next request `HEADERS` and returns its fields.
  async fn next_head(&mut self) -> IoResult<(u32, Vec<(String, String)>)> {
    loop {
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_HEADERS => {
          let field_li = self
            .dec
            .decode(&frame.payload, 64 * 1024, 128)
            .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
          let field_li = field_li
            .field_li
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    for _ in 0..200 {
      if !channel.is_usable() {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    assert!(!channel.is_usable());
    let err = match channel.bidi_stream(path::tikv::KV_GET, &[]) {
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    srv.await??;
    assert!(!channel.is_usable());
    let err = match channel.bidi_stream(path::tikv::KV_GET, &[]) {
      Ok(_) => return Err("connection must reject new streams".into()),
      Err(err) => err,
    };
    assert!(matches!(err, GrpcError::Closed));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
