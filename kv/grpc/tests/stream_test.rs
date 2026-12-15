//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use std::{
  cell::Cell,
  collections::VecDeque,
  error,
  future::Future,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg};
use anydb_kv_proto::{
  cdcpb::{
    ChangeDataEvent, ChangeDataRequest, Header, KvApi, Register, ResolvedTs,
    change_data_request::Request,
  },
  path,
};
use hio::{
  IoError, MockRuntime,
  buf::{AsyncReadRent, AsyncWriteRent, BufResult, IoBufMut, IoBufMutExt, LocalBuf, LocalBufMut},
  chan::oneshot,
  http::h2::hpack::{HpackDecoder, HpackEncoder},
  time::timeout_at,
};
use hio_trait::{ErrorKind, IoResult};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_RST_STREAM: u8 = 0x3;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FRAME_WINDOW_UPDATE: u8 = 0x8;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock_io;
use mock_io::{MockIo, mock_pair};

/// Read half that reports one interrupted syscall before delegating.
struct FlakyIo {
  io: MockIo,
  interrupted: Rc<Cell<bool>>,
}

impl AsyncReadRent for FlakyIo {
  fn read<'a, B: IoBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let interrupted = Rc::clone(&self.interrupted);
    let io = &mut self.io;
    async move {
      if interrupted.replace(false) {
        return (Err(IoError::new(ErrorKind::Interrupted)), buf);
      }
      io.read(buf).await
    }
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

fn pair(rt: &MockRuntime) -> TestResult2<(MockIo, MockIo)> {
  mock_pair(rt)
}

type TestResult2<T> = Result<T, hio::IoError>;

fn header<'a>(field_li: &'a [(String, String)], name: &str) -> Option<&'a str> {
  field_li
    .iter()
    .find(|(key, _)| key == name)
    .map(|(_, val)| val.as_str())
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
      s.send_head(id, &[(":status", "200")], false).await?;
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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
      s.send_head(id, &[(":status", "103")], false).await?;
      s.send_head(id, &[(":status", "200")], false).await?;
      s.send_data(id, &grpc_payload(&event), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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
    assert!(matches!(
      receiver.recv_msg::<ChangeDataEvent>().await,
      Err(GrpcError::Closed)
    ));
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn interrupted_transport_read_is_retried() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      let (id, _) = s.next_head().await?;
      let req: ChangeDataRequest = s.read_msg().await?;
      s.send_head(id, &[(":status", "200")], false).await?;
      let event = ChangeDataEvent {
        event_li: Vec::new(),
        resolved_ts: Some(ResolvedTs {
          region_li: vec![req.region_id],
          ts: 42,
          request_id: req.request_id,
        }),
      };
      s.send_data(id, &grpc_payload(&event), false).await?;
      s.send_head(id, &[("grpc-status", "0")], true).await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    // The first transport read reports `EINTR`; the frame reader must retry it
    // instead of tearing the connection down.
    let rx = FlakyIo {
      io: client.clone(),
      interrupted: Rc::new(Cell::new(true)),
    };
    let channel = GrpcChannel::from_split("test", rx, client, H2Cfg::default())?;
    let (sender, mut receiver) = channel.bidi_stream(path::cdc::EVENT_FEED_V2, &[])?;
    let req = ChangeDataRequest {
      region_id: 3,
      request_id: 5,
      kv_api: KvApi::TxnKv as i32,
      request: Some(Request::Register(Register {})),
      ..ChangeDataRequest::default()
    };
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    let event: ChangeDataEvent = receiver.recv_msg().await?;
    assert_eq!(event.resolved_ts.as_ref().map(|r| r.ts), Some(42));
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn malformed_response_or_trailer_closes_connection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let status = (":status", "200");
    let ok = ("grpc-status", "0");
    for (trailing, field_li) in [
      (false, [(":status", "101"), ok]),
      (false, [(":status", "2x0"), status]),
      (false, [status, ("te", "trailers")]),
      (false, [status, ("grpc-message", " leading")]),
      (true, [("content-length", "0"), ok]),
      (true, [status, ok]),
    ] {
      let (client, server_io) = pair(&rt)?;
      let (release_tx, release_rx) = oneshot::channel();
      let srv = hio::try_spawn_local(async move {
        let mut s = Server::new(server_io);
        s.handshake().await?;
        let (id, _) = s.next_head().await?;
        if trailing {
          s.send_head(id, &[status, ("content-length", "0")], false)
            .await?;
        }
        if field_li[0].1 == "101" {
          s.send_head(id, &field_li, false).await?;
          s.send_head(id, &[status, ok], true).await?;
        } else {
          s.send_head(id, &field_li, true).await?;
        }
        let _ = release_rx.await;
        Ok::<(), hio::IoError>(())
      })?;
      let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
      let (_sender, mut receiver) = channel.bidi_stream(path::cdc::EVENT_FEED_V2, &[])?;
      let result = receiver.recv_msg::<ChangeDataEvent>().await;
      assert!(
        matches!(result, Err(GrpcError::Closed)),
        "{field_li:?}: {result:?}"
      );
      assert!(!channel.is_usable(), "{field_li:?}");
      let _ = release_tx.send(());
      srv.await??;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn end_without_valid_grpc_status_is_protocol_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (client, server_io) = pair(&rt)?;
    let (release_tx, release_rx) = oneshot::channel();
    let srv = hio::try_spawn_local(async move {
      let mut s = Server::new(server_io);
      s.handshake().await?;
      // A valid informational and final head still require a gRPC status.
      let (id, _) = s.next_head().await?;
      s.send_head(id, &[(":status", "103")], false).await?;
      s.send_head(id, &[(":status", "200"), ("content-length", "0")], true)
        .await?;
      // Trailers-only response whose `grpc-status` is not an integer.
      let (id, _) = s.next_head().await?;
      s.send_head(id, &[(":status", "200"), ("grpc-status", "abc")], true)
        .await?;
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let (_sender, mut receiver) = channel.bidi_stream(path::cdc::EVENT_FEED_V2, &[])?;
    match receiver.recv_msg::<ChangeDataEvent>().await {
      Err(GrpcError::Protocol(msg)) => assert_eq!(msg, "missing grpc-status"),
      other => return Err(format!("unexpected result: {other:?}").into()),
    }
    let (_sender, mut receiver) = channel.bidi_stream(path::cdc::EVENT_FEED_V2, &[])?;
    match receiver.recv_msg::<ChangeDataEvent>().await {
      Err(GrpcError::Protocol(msg)) => assert_eq!(msg, "invalid grpc-status"),
      other => return Err(format!("unexpected result: {other:?}").into()),
    }
    let _ = release_tx.send(());
    srv.await??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
