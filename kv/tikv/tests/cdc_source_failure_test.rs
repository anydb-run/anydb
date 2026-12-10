//! `GrpcCdcSource` failure paths: empty discovery and failed re-registration.

use std::{
  io,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::KeyspaceId;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CdcPollReq, CdcSource, GrpcCdcSource, KeyspaceCodec, KvError, PdClient, TiKvClient, TiKvTransport,
};
use anydb_kv_proto::{cdcpb, metapb, pdpb};
use anydb_tuple::encode_memcmp;
use hio::{
  IoError, IoResult, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  sync::oneshot,
  tcp::listen,
  time::timeout_at,
};
use hio_trait::ErrorKind;
use prost::Message;

type TestResult = Result<(), KvError>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;

/// Minimal HTTP/2 peer used to script PD and store responses.
struct H2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  fn new(rx: Rx, tx: Tx) -> Self {
    Self { rx, tx }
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
      let (res, _) = self.tx.write(buf).await;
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

  async fn handshake(&mut self) -> IoResult<()> {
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

  async fn send_head(&mut self, id: u32, trailer: bool) -> IoResult<()> {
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

  async fn send_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    self
      .write_raw(&Self::frame(FRAME_DATA, 0, id, &payload))
      .await
  }

  async fn next_grpc_msg(&mut self) -> IoResult<(u32, Vec<u8>)> {
    let mut acc: Vec<(u32, Vec<u8>)> = Vec::new();
    loop {
      for (id, buf) in &mut acc {
        if buf.len() >= 5 {
          let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
          if buf.len() >= 5 + msg_len {
            return Ok((*id, buf[5..5 + msg_len].to_vec()));
          }
        }
      }
      let (kind, flag, id, payload) = self.read_frame().await?;
      match kind {
        FRAME_DATA => {
          if let Some((_, buf)) = acc.iter_mut().find(|(stream_id, _)| *stream_id == id) {
            buf.extend_from_slice(&payload);
          } else {
            acc.push((id, payload));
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

fn ok_header() -> pdpb::ResponseHeader {
  pdpb::ResponseHeader {
    cluster_id: 9,
    error: None,
  }
}

fn region(id: u64, start: Vec<u8>, end: Vec<u8>, store_id: u64) -> pdpb::PdRegion {
  let peer = metapb::Peer {
    id: store_id,
    store_id,
    role: 0,
    is_witness: false,
  };
  pdpb::PdRegion {
    region: Some(metapb::Region {
      id,
      start_key: start,
      end_key: end,
      region_epoch: Some(metapb::RegionEpoch {
        conf_ver: 1,
        version: 1,
      }),
      peer_li: vec![peer],
      encryption_meta: Vec::new(),
      is_in_flashback: false,
      flashback_start_ts: 0,
    }),
    leader: Some(peer),
    down_peer_li: Vec::new(),
    pending_peer_li: Vec::new(),
    bucket: None,
  }
}

fn scan_resp(region_li: Vec<pdpb::PdRegion>) -> pdpb::BatchScanRegionsResponse {
  pdpb::BatchScanRegionsResponse {
    header: Some(ok_header()),
    region_li,
  }
}

fn error_event(region_id: u64) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: vec![cdcpb::Event {
      region_id,
      body: Some(cdcpb::event::Body::Error(Box::default())),
      ..Default::default()
    }],
    resolved_ts: None,
  }
}

fn encode(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  encode_memcmp(raw, &mut out);
  out
}

fn poll_req() -> CdcPollReq {
  CdcPollReq {
    observed_start: b"a".to_vec(),
    observed_end: b"z".to_vec(),
    checkpoint_ts: 0,
    filter_loop: false,
    extra_op_old_value: false,
  }
}

async fn connect_port(port: u16) -> Result<GrpcChannel, KvError> {
  GrpcChannel::connect("127.0.0.1", port, H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("mock connect failed"))
}

fn client_of(transport: &TiKvTransport) -> Result<TiKvClient, KvError> {
  let codec = KeyspaceCodec::new(KeyspaceId::new(7)?, "anydb");
  Ok(TiKvClient::from_transport(transport.clone(), codec))
}

#[test]
fn register_all_rejects_an_empty_region_scan() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd bind failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd addr failed"))?;
    let boot_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("boot bind failed"))?;
    let boot_addr = boot_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("boot addr failed"))?;
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, raw) = srv.next_grpc_msg().await?;
      pdpb::BatchScanRegionsRequest::decode(raw.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      srv.send_head(stream_id, false).await?;
      srv.send_msg(stream_id, &scan_resp(Vec::new())).await?;
      srv.send_head(stream_id, true).await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd spawn failed"))?;
    let (boot_stop_tx, boot_stop_rx) = oneshot::channel::<()>();
    let boot = hio::try_spawn_local(async move {
      let (stream, _peer) = boot_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let _ = boot_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("boot spawn failed"))?;

    let pd_channel = connect_port(pd_addr.port()).await?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let boot_channel = connect_port(boot_addr.port()).await?;
    let transport = TiKvTransport::from_pd(pd, Rc::new(boot_channel), None);
    let client = client_of(&transport)?;
    let source = GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client);

    let poll = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(poll_req()),
    )
    .await;
    let err = match poll {
      Ok(Err(err)) => err,
      Ok(Ok(_)) => return Err(KvError::Cdc("an empty scan must fail discovery")),
      Err(_) => return Err(KvError::Cdc("empty discovery poll timed out")),
    };
    assert!(matches!(&err, KvError::Cdc(message) if message.contains("no region")));

    let _ = boot_stop_tx.send(());
    let _ = stop_tx.send(());
    let _ = boot.await;
    let _ = pd_server.await;
    Ok(())
  })
}

#[test]
fn recover_region_reports_a_failed_reregistration() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd bind failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd addr failed"))?;
    let store_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("store bind failed"))?;
    let store_addr = store_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("store addr failed"))?
      .to_string();
    let boot_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("boot bind failed"))?;
    let boot_addr = boot_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("boot addr failed"))?;

    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let start = encode(b"a");
    let end = encode(b"z");
    let pd_store_addr = store_addr.clone();
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for step in 0..5 {
        let (stream_id, raw) = srv.next_grpc_msg().await?;
        srv.send_head(stream_id, false).await?;
        match step {
          1 | 3 => {
            pdpb::GetStoreRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            // The first store resolves; the recovery child's store does not.
            let store = (step == 1).then(|| metapb::Store {
              id: 1,
              address: pd_store_addr.clone(),
              ..metapb::Store::default()
            });
            let resp = pdpb::GetStoreResponse {
              header: Some(ok_header()),
              store,
            };
            srv.send_msg(stream_id, &resp).await?;
          }
          _ => {
            pdpb::BatchScanRegionsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let region_li = match step {
              0 => vec![region(10, start.clone(), end.clone(), 1)],
              2 => vec![region(20, start.clone(), end.clone(), 2)],
              _ => Vec::new(),
            };
            srv.send_msg(stream_id, &scan_resp(region_li)).await?;
          }
        }
        srv.send_head(stream_id, true).await?;
      }
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd spawn failed"))?;

    let (store_stop_tx, store_stop_rx) = oneshot::channel::<()>();
    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (stream_id, _raw) = srv.next_grpc_msg().await?;
      srv.send_head(stream_id, false).await?;
      srv.send_msg(stream_id, &error_event(10)).await?;
      let _ = store_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store spawn failed"))?;

    let (boot_stop_tx, boot_stop_rx) = oneshot::channel::<()>();
    let boot = hio::try_spawn_local(async move {
      let (stream, _peer) = boot_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let _ = boot_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("boot spawn failed"))?;

    let pd_channel = connect_port(pd_addr.port()).await?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let boot_channel = connect_port(boot_addr.port()).await?;
    let transport = TiKvTransport::from_pd(pd, Rc::new(boot_channel), None);
    let client = client_of(&transport)?;
    let source = GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client);

    let first = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(poll_req()),
    )
    .await;
    let first = match first {
      Ok(result) => result,
      Err(_) => return Err(KvError::Cdc("recovery poll timed out")),
    };
    assert!(first.is_err(), "a failed re-registration must surface");

    // The failed pass cleared `registry_ready`, so the next poll repeats full
    // discovery instead of trusting the partial registry.
    let second = match timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(poll_req()),
    )
    .await
    {
      Ok(result) => result,
      Err(_) => return Err(KvError::Cdc("second poll timed out")),
    };
    assert!(matches!(&second, Err(KvError::Cdc(message)) if message.contains("no region")));

    let _ = boot_stop_tx.send(());
    let _ = store_stop_tx.send(());
    let _ = stop_tx.send(());
    let _ = boot.await;
    let _ = store_server.await;
    let _ = pd_server.await;
    Ok(())
  })
}
