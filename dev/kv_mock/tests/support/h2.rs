//! Minimal HTTP/2 and PD fixtures shared by the transport integration tests.

use core::future::Future;
use std::rc::Rc;

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KvError, PdClient, TiKvTransport};
use anydb_kv_proto::{
  metapb::{Store, StoreState},
  pdpb,
};
use hio::{
  IoError, MockRuntime,
  buf::{
    AsyncReadRent, AsyncReadRentVec, AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut,
    IoBufMutExt, IoVecBuf, IoVecBufMut, LocalBuf, LocalBufMut,
  },
  net::Shutdown,
};
use hio_mock::{MockDriver, MockSock};
use hio_trait::{ErrorKind, IoResult, TcpDriver};
use ihash::{HashMap, HashMapExt};
use prost::Message;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
pub(crate) const FRAME_DATA: u8 = 0x0;
pub(crate) const FRAME_HEADERS: u8 = 0x1;
pub(crate) const FRAME_SETTINGS: u8 = 0x4;
pub(crate) const FRAME_PING: u8 = 0x6;
const FRAME_WINDOW_UPDATE: u8 = 0x8;
pub(crate) const FLAG_END_STREAM: u8 = 0x1;
pub(crate) const FLAG_ACK: u8 = 0x1;
pub(crate) const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;

/// One connected mock socket pair endpoint.
#[derive(Clone)]
pub(crate) struct MockIo {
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

/// One decoded HTTP/2 frame.
pub(crate) struct Frame {
  pub(crate) kind: u8,
  pub(crate) flag: u8,
  pub(crate) id: u32,
  pub(crate) payload: Vec<u8>,
}

/// Minimal HTTP/2 mock server over any connected transport.
pub(crate) struct H2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
  buf_map: HashMap<u32, Vec<u8>>,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  pub(crate) fn new(rx: Rx, tx: Tx) -> Self {
    Self {
      rx,
      tx,
      buf_map: HashMap::new(),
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

  pub(crate) async fn write_raw(&mut self, raw: &[u8]) -> IoResult<()> {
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

  pub(crate) fn frame(kind: u8, flag: u8, id: u32, payload: &[u8]) -> Vec<u8> {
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

  pub(crate) async fn handshake(&mut self) -> IoResult<()> {
    let preface = self.read_exact(PREFACE.len()).await?;
    if preface != PREFACE {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    loop {
      let frame = self.read_frame().await?;
      if frame.kind == FRAME_SETTINGS && frame.flag & FLAG_ACK == 0 {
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

  pub(crate) async fn send_head(&mut self, id: u32, trailer: bool) -> IoResult<()> {
    let mut block = Vec::new();
    if trailer {
      encode_hpack_literal(&mut block, b"grpc-status", b"0");
    } else {
      // Static table index 8 => `:status: 200`.
      block.push(0x88);
      encode_hpack_literal(&mut block, b"content-type", b"application/grpc");
    }
    let flag = FLAG_END_HEADERS | if trailer { FLAG_END_STREAM } else { 0 };
    self
      .write_raw(&Self::frame(FRAME_HEADERS, flag, id, &block))
      .await
  }

  pub(crate) async fn send_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    self
      .write_raw(&Self::frame(FRAME_DATA, 0, id, &payload))
      .await
  }

  /// Reads the next complete gRPC message on any stream.
  pub(crate) async fn next_grpc_msg(&mut self) -> IoResult<(u32, Vec<u8>)> {
    loop {
      for (&stream_id, buf) in &mut self.buf_map {
        if buf.len() >= 5 {
          let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
          if buf.len() >= 5 + msg_len {
            let msg = buf[5..5 + msg_len].to_vec();
            buf.drain(..5 + msg_len);
            return Ok((stream_id, msg));
          }
        }
      }
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_DATA => {
          self
            .buf_map
            .entry(frame.id)
            .or_default()
            .extend_from_slice(&frame.payload);
        }
        FRAME_PING if frame.flag & FLAG_ACK == 0 => {
          self
            .write_raw(&Self::frame(FRAME_PING, FLAG_ACK, 0, &frame.payload))
            .await?;
        }
        FRAME_HEADERS | FRAME_SETTINGS | FRAME_WINDOW_UPDATE | FRAME_PING => {}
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

/// Builds one in-memory socket pair wrapped as mock I/O endpoints.
pub(crate) fn mock_pair(rt: &MockRuntime) -> IoResult<(MockIo, MockIo)> {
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

/// Builds one client channel and its mock server endpoint.
pub(crate) fn open_channel(rt: &MockRuntime) -> Result<(GrpcChannel, MockIo), KvError> {
  let (client_io, server_io) =
    mock_pair(rt).map_err(|_| KvError::RegionError("tcp pair failed"))?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  Ok((channel, server_io))
}

/// Address and identity of the synthetic store behind one transport.
pub(crate) struct TransportCfg<'a> {
  pub(crate) cluster_id: u64,
  pub(crate) store_id: u64,
  pub(crate) store_addr: &'a str,
  pub(crate) bootstrap_addr: Option<&'a str>,
}

impl<'a> TransportCfg<'a> {
  /// Defaults to a bootstrap store reached through "test://bootstrap".
  pub(crate) fn new(cluster_id: u64, store_id: u64) -> Self {
    Self {
      cluster_id,
      store_id,
      store_addr: "test://bootstrap",
      bootstrap_addr: Some("test://bootstrap"),
    }
  }
}

/// Builds a transport whose store address is served by a live mock PD.
pub(crate) fn test_transport(
  rt: &MockRuntime,
  channel: GrpcChannel,
  cfg: TransportCfg<'_>,
) -> TiKvTransport {
  let (pd_io, pd_server_io) = mock_pair(rt).expect("mock pd pair");
  let pd_channel =
    GrpcChannel::from_split("pd", pd_io.clone(), pd_io, H2Cfg::default()).expect("mock pd channel");
  let store_addr = cfg.store_addr.to_owned();
  let cluster_id = cfg.cluster_id;
  let store_id = cfg.store_id;
  let _pd = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(pd_server_io.clone(), pd_server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      if pdpb::GetStoreRequest::decode(raw.as_slice()).is_err() {
        continue;
      }
      let resp = pdpb::GetStoreResponse {
        header: Some(pdpb::ResponseHeader {
          cluster_id,
          error: None,
        }),
        store: Some(Store {
          id: store_id,
          address: store_addr.clone(),
          state: StoreState::Up as i32,
          ..Store::default()
        }),
      };
      if srv.send_head(stream_id, false).await.is_err()
        || srv.send_msg(stream_id, &resp).await.is_err()
        || srv.send_head(stream_id, true).await.is_err()
      {
        break;
      }
    }
  })
  .expect("spawn mock pd");
  let pd = Rc::new(PdClient::with_shared_channel(
    Rc::new(pd_channel),
    cfg.cluster_id,
    String::from("test://bootstrap"),
  ));
  let bootstrap_addr = cfg.bootstrap_addr.map(str::to_owned);
  TiKvTransport::from_pd(pd, Rc::new(channel), bootstrap_addr)
}
