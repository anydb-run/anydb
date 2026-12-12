//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use std::{
  collections::VecDeque,
  error,
  future::Future,
  io::{Read, Write},
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcCompression, GrpcCompressionCfg, GrpcError, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::{GetRequest, GetResponse},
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
    AsyncReadRent, AsyncReadRentVec, AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut,
    IoBufMutExt, IoVecBuf, IoVecBufMut, LocalBuf, LocalBufMut,
  },
  chan::oneshot,
  http::h2::hpack::{HpackDecoder, HpackEncoder},
};
use hio_mock::{MockDriver, MockSock};
use hio_trait::{ErrorKind, IoResult, Shutdown, TcpDriver};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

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

/// Inflates one gzip payload.
fn gzip_decode(raw: &[u8]) -> Result<Vec<u8>, hio::IoError> {
  let mut out = Vec::new();
  GzDecoder::new(raw)
    .read_to_end(&mut out)
    .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  Ok(out)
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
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
    let channel = GrpcChannel::from_split("test", client.clone(), client, cfg)?;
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
