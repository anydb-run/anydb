//! HTTP/2 and gRPC behaviour against an in-memory mock transport.

use core::{future::poll_fn, task::Poll};
use std::{
  collections::VecDeque,
  error,
  future::Future,
  pin::pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_grpc::{BatchCmdMux, GrpcChannel, GrpcError, H2Cfg};
use anydb_kv_proto::{
  kvrpcpb::HealthFeedback,
  path,
  tikvpb::{
    BatchCommandsEmptyRequest, BatchCommandsEmptyResponse, BatchCommandsRequest,
    BatchCommandsResponse, BatchReq, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use hio::{
  IoError, MockRuntime,
  buf::{
    AsyncReadRent, AsyncReadRentVec, AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut,
    IoBufMutExt, IoVecBuf, IoVecBufMut, LocalBuf, LocalBufMut,
  },
  chan::oneshot,
  http::h2::hpack::{HpackDecoder, HpackEncoder},
  time::timeout_at,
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
      s.send_head(id, &[(":status", "200")], false).await?;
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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
    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
    let mux = BatchCmdMux::open(&channel)?;
    drop(mux);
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
      s.send_head(id, &[(":status", "200")], false).await?;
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
      // The cancelled command was already framed and parked on the zero
      // window, so the server sees it before the second command; answering it
      // is harmless because its waiter is gone.
      loop {
        let (_, raw) = s.next_data().await?;
        let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
        let req = BatchCommandsRequest::decode(&raw[5..5 + len])
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        let test_id = match req.request_li[0].cmd.as_ref() {
          Some(BatchCmd::Empty(empty)) => empty.test_id,
          _ => 0,
        };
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
        if test_id == 2 {
          break;
        }
      }
      let _ = release_rx.await;
      Ok::<(), hio::IoError>(())
    })?;

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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
fn batch_mux_coalesces_concurrent_local_request() -> TestResult {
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

    let channel = GrpcChannel::from_split("test", client.clone(), client, H2Cfg::default())?;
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
