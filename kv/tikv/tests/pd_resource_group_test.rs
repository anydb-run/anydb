//! H2 mock-PD tests for the PD resource group query and failure classification.

use std::{cell::Cell, error, io, net::Ipv4Addr, rc::Rc};

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KvError, PdClient};
use anydb_kv_proto::resource_managerpb::{
  Error as ResourceError, GetResourceGroupRequest, GetResourceGroupResponse, ResourceGroup,
};
use hio::{
  IoError, IoResult, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  chan::oneshot,
  tcp::listen,
};
use hio_trait::ErrorKind;
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;
const STATUS_NOT_FOUND: u32 = 5;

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
    let (res, _) = tx.write(buf).await;
    let written = res?;
    if written == 0 {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::WriteZero,
        "h2 peer made no write progress",
      )));
    }
    pos += written;
  }
  Ok(())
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

struct MockH2<Rx, Tx> {
  rx: Rx,
  tx: Tx,
  buf_li: Vec<(u32, Vec<u8>)>,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> MockH2<Rx, Tx> {
  fn new(rx: Rx, tx: Tx) -> Self {
    Self {
      rx,
      tx,
      buf_li: Vec::new(),
    }
  }

  async fn handshake(&mut self) -> IoResult<()> {
    let preface = read_exact(&mut self.rx, PREFACE.len()).await?;
    if preface != PREFACE {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    loop {
      let (kind, flag, ..) = read_frame(&mut self.rx).await?;
      if kind == FRAME_SETTINGS && flag & FLAG_ACK == 0 {
        write_raw(&mut self.tx, &h2_frame(FRAME_SETTINGS, FLAG_ACK, 0, &[])).await?;
        write_raw(&mut self.tx, &h2_frame(FRAME_SETTINGS, 0, 0, &[])).await?;
        return Ok(());
      }
    }
  }

  async fn send_head(&mut self, id: u32, trailer: bool) -> IoResult<()> {
    let mut block = Vec::new();
    if trailer {
      encode_hpack_literal(&mut block, b"grpc-status", b"0");
    } else {
      block.push(0x88);
      encode_hpack_literal(&mut block, b"content-type", b"application/grpc");
    }
    let flag = FLAG_END_HEADERS | if trailer { FLAG_END_STREAM } else { 0 };
    write_raw(&mut self.tx, &h2_frame(FRAME_HEADERS, flag, id, &block)).await
  }

  async fn send_trailer_status(&mut self, id: u32, code: u32, message: &str) -> IoResult<()> {
    let mut block = Vec::new();
    encode_hpack_literal(&mut block, b"grpc-status", code.to_string().as_bytes());
    if !message.is_empty() {
      encode_hpack_literal(&mut block, b"grpc-message", message.as_bytes());
    }
    let flag = FLAG_END_HEADERS | FLAG_END_STREAM;
    write_raw(&mut self.tx, &h2_frame(FRAME_HEADERS, flag, id, &block)).await
  }

  async fn send_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    write_raw(&mut self.tx, &h2_frame(FRAME_DATA, 0, id, &payload)).await
  }

  async fn next_grpc_msg(&mut self) -> IoResult<(u32, Vec<u8>)> {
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
      let (kind, flag, id, payload) = read_frame(&mut self.rx).await?;
      match kind {
        FRAME_DATA => {
          if let Some((_, buf)) = self.buf_li.iter_mut().find(|(sid, _)| *sid == id) {
            buf.extend_from_slice(&payload);
          } else {
            self.buf_li.push((id, payload));
          }
        }
        FRAME_PING if flag & FLAG_ACK == 0 => {
          write_raw(&mut self.tx, &h2_frame(FRAME_PING, FLAG_ACK, 0, &payload)).await?;
        }
        _ => {}
      }
    }
  }
}

/// Sends one unary response head, body and trailer on `id`.
async fn send_unary<Rx: AsyncReadRent, Tx: AsyncWriteRent, M: Message>(
  srv: &mut MockH2<Rx, Tx>,
  id: u32,
  msg: &M,
) -> IoResult<()> {
  srv.send_head(id, false).await?;
  srv.send_msg(id, msg).await?;
  srv.send_head(id, true).await
}

fn decode_name(raw: &[u8]) -> String {
  let req = GetResourceGroupRequest::decode(raw).expect("resource group request");
  req.resource_group_name
}

#[test]
fn present_group_reuses_the_pd_connection() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("address");
    let request_cnt = Rc::new(Cell::new(0_u32));
    let server_cnt = Rc::clone(&request_cnt);
    let (stop, stopped) = oneshot::channel::<()>();
    let server = hio::try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = MockH2::new(rx, tx);
      srv.handshake().await?;
      for _ in 0..2 {
        let (id, raw) = srv.next_grpc_msg().await?;
        assert_eq!(decode_name(&raw), "anydb_external");
        server_cnt.set(server_cnt.get().saturating_add(1));
        let resp = GetResourceGroupResponse {
          error: None,
          group: Some(ResourceGroup {
            name: String::from("anydb_external"),
          }),
        };
        send_unary(&mut srv, id, &resp).await?;
      }
      let _ = stopped.await;
      Ok::<(), IoError>(())
    })
    .expect("spawn PD");

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect");
    let pd = PdClient::with_channel(channel, 9, addr.to_string());
    assert!(pd.resource_group_exists("anydb_external").await?);
    assert!(
      pd.resource_group_exists(" anydb_external ").await?,
      "the same connection must serve the second verification"
    );
    assert_eq!(request_cnt.get(), 2);
    assert!(matches!(
      pd.resource_group_exists("   ").await,
      Err(KvError::RegionError(_))
    ));
    stop.send(()).expect("stop server");
    server.await.expect("join").expect("server");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn missing_group_is_reported_as_absent_without_retry() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("address");
    let (stop, stopped) = oneshot::channel::<()>();
    let server = hio::try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = MockH2::new(rx, tx);
      srv.handshake().await?;
      let (id, raw) = srv.next_grpc_msg().await?;
      assert_eq!(decode_name(&raw), "missing_group");
      srv.send_head(id, false).await?;
      srv
        .send_trailer_status(
          id,
          2,
          "the missing_group resource group does not exist [PD:resourcemanager:ErrGroupNotExists]",
        )
        .await?;
      let _ = stopped.await;
      Ok::<(), IoError>(())
    })
    .expect("spawn PD");

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect");
    let pd = PdClient::with_channel(channel, 9, addr.to_string());
    assert!(!pd.resource_group_exists("missing_group").await?);
    stop.send(()).expect("stop server");
    server.await.expect("join").expect("server");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn only_exact_missing_shapes_are_classified_as_missing() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("address");
    let (stop, stopped) = oneshot::channel::<()>();
    let server = hio::try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = MockH2::new(rx, tx);
      srv.handshake().await?;

      let (id, _) = srv.next_grpc_msg().await?;
      srv.send_head(id, false).await?;
      srv
        .send_trailer_status(id, STATUS_NOT_FOUND, "absent")
        .await?;

      let (id, _) = srv.next_grpc_msg().await?;
      srv.send_head(id, false).await?;
      srv
        .send_trailer_status(id, 2, "pd leader is not ready")
        .await?;

      let (id, _) = srv.next_grpc_msg().await?;
      send_unary(
        &mut srv,
        id,
        &GetResourceGroupResponse {
          error: Some(ResourceError {
            message: String::from("the anydb_internal resource group does not exist"),
          }),
          group: None,
        },
      )
      .await?;

      let (id, _) = srv.next_grpc_msg().await?;
      send_unary(
        &mut srv,
        id,
        &GetResourceGroupResponse {
          error: Some(ResourceError {
            message: String::from("ErrGroupNotExists"),
          }),
          group: None,
        },
      )
      .await?;

      let (id, _) = srv.next_grpc_msg().await?;
      send_unary(
        &mut srv,
        id,
        &GetResourceGroupResponse {
          error: Some(ResourceError {
            message: String::from("resource group quota rejected"),
          }),
          group: None,
        },
      )
      .await?;

      let _ = stopped.await;
      Ok::<(), IoError>(())
    })
    .expect("spawn PD");

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect");
    let pd = PdClient::with_channel(channel, 9, addr.to_string());
    assert!(!pd.resource_group_exists("not_found_code").await?);
    assert!(pd.resource_group_exists("leader_not_ready").await.is_err());
    assert!(!pd.resource_group_exists("anydb_internal").await?);
    assert!(!pd.resource_group_exists("code_only").await?);
    assert!(matches!(
      pd.resource_group_exists("quota_rejected").await,
      Err(KvError::PdError { .. })
    ));
    stop.send(()).expect("stop server");
    server.await.expect("join").expect("server");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
