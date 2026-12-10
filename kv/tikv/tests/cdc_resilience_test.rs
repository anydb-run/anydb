//! Real `GrpcCdcSource` resilience: multi-page split recovery, stream
//! registration failure and cancellation keep-alive.

use std::{
  cell::RefCell,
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
  Either, IoError, IoResult, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  sync::oneshot,
  tcp::listen,
  time::{sleep, timeout_at},
};
use hio_trait::ErrorKind;
use prost::Message;

type TestResult = Result<(), KvError>;

/// One MemComparable scan range captured from a PD request.
type RangePair = (Vec<u8>, Vec<u8>);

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
struct H2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
  buf_li: Vec<(u32, Vec<u8>)>,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  fn new(rx: Rx, tx: Tx) -> Self {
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

  async fn send_reset(&mut self, id: u32) -> IoResult<()> {
    self
      .write_raw(&Self::frame(FRAME_RESET, 0, id, &8_u32.to_be_bytes()))
      .await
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
async fn send_unary<Rx: AsyncReadRent, Tx: AsyncWriteRent, M: Message>(
  srv: &mut H2Server<Rx, Tx>,
  id: u32,
  msg: &M,
) -> IoResult<()> {
  srv.send_head(id, false).await?;
  srv.send_msg(id, msg).await?;
  srv.send_head(id, true).await
}

fn encode(raw: &[u8]) -> Vec<u8> {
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

fn region(id: u64, start: Vec<u8>, end: Vec<u8>, store_id: u64) -> pdpb::PdRegion {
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

fn scan_resp(region_li: Vec<pdpb::PdRegion>) -> pdpb::BatchScanRegionsResponse {
  pdpb::BatchScanRegionsResponse {
    header: Some(ok_header()),
    region_li,
  }
}

fn store_resp(address: &str) -> pdpb::GetStoreResponse {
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
fn scan_range(raw: &[u8]) -> IoResult<RangePair> {
  let req =
    pdpb::BatchScanRegionsRequest::decode(raw).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  let range = req
    .range_li
    .first()
    .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
  Ok((range.start_key.clone(), range.end_key.clone()))
}

fn resolved_event(ts: u64, region_li: &[u64]) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: Vec::new(),
    resolved_ts: Some(cdcpb::ResolvedTs {
      region_li: region_li.to_vec(),
      ts,
      request_id: 0,
    }),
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

/// One committed row followed by a region error and a store watermark.
fn kept_event(region_id: u64, key: &[u8], value: &[u8]) -> cdcpb::ChangeDataEvent {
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

async fn next_feed<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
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
async fn bootstrap_channel() -> Result<
  (
    GrpcChannel,
    oneshot::Sender<()>,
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

#[test]
fn split_recovery_scans_every_page_and_reopens_a_rejected_stream() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();
    let m = encode(b"m");
    let n = encode(b"n");

    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    let store_listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("store listener failed"))?;
    let store_addr = store_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("store address unavailable"))?
      .to_string();

    type ScanLi = Rc<RefCell<Vec<RangePair>>>;
    type RecordLi = Rc<RefCell<Vec<(u32, u64, bool)>>>;
    let scan_li: ScanLi = Rc::new(RefCell::new(Vec::new()));
    let record_li: RecordLi = Rc::new(RefCell::new(Vec::new()));
    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, mut store_stop_rx) = oneshot::channel::<()>();

    let pd_scan = Rc::clone(&scan_li);
    let (pd_a, pd_z, pd_m, pd_n) = (a.clone(), z.clone(), m.clone(), n.clone());
    let addr = store_addr.clone();
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for step in 0..5 {
        let (id, raw) = srv.next_grpc_msg().await?;
        let resp = match step {
          0 => Some(scan_resp(vec![region(10, pd_a.clone(), pd_z.clone(), 1)])),
          1 => None,
          2 => Some(scan_resp(vec![region(20, pd_m.clone(), pd_n.clone(), 1)])),
          3 => Some(scan_resp(vec![region(21, pd_n.clone(), pd_z.clone(), 1)])),
          _ => Some(scan_resp(vec![
            region(20, pd_m.clone(), pd_n.clone(), 1),
            region(21, pd_n.clone(), pd_z.clone(), 1),
          ])),
        };
        match resp {
          Some(resp) => {
            pd_scan.borrow_mut().push(scan_range(&raw)?);
            send_unary(&mut srv, id, &resp).await?;
          }
          None => send_unary(&mut srv, id, &store_resp(&addr)).await?,
        }
      }
      let _ = pd_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    let record_ref = Rc::clone(&record_li);
    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (first_id, first) = next_feed(&mut srv).await?;
      record_ref
        .borrow_mut()
        .push((first_id, first.region_id, true));
      srv.send_head(first_id, false).await?;
      srv.send_msg(first_id, &error_event(10)).await?;
      srv.send_reset(first_id).await?;
      let mut second_id = None;
      loop {
        let next = next_feed(&mut srv);
        match hio::select(
          &mut store_stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((id, req)))) => {
            let register = matches!(
              req.request,
              Some(cdcpb::change_data_request::Request::Register(_))
            );
            record_ref.borrow_mut().push((id, req.region_id, register));
            if id != first_id && second_id != Some(id) {
              second_id = Some(id);
              srv.send_head(id, false).await?;
              srv.send_msg(id, &resolved_event(120, &[20, 21])).await?;
            }
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?;

    let (bootstrap, boot_stop_tx, boot) = bootstrap_channel().await?;
    let pd_channel = GrpcChannel::connect("127.0.0.1", pd_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("pd connect failed"))?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let transport = TiKvTransport::from_pd(pd, Rc::new(bootstrap), Vec::new(), None);
    let codec = KeyspaceCodec::new(
      KeyspaceId::new(7).map_err(|_| KvError::Cdc("keyspace id rejected"))?,
      "anydb",
    );
    let client = TiKvClient::from_transport(transport.clone(), codec);
    let source = Rc::new(GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client));
    let req = CdcPollReq {
      observed_start: a.clone(),
      observed_end: z.clone(),
      checkpoint_ts: 0,
      filter_loop: false,
      extra_op_old_value: false,
    };

    // The split error arrives before the reset, so the child registration on
    // the rejected stream fails and must evict it.
    let first = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req.clone()),
    )
    .await
    .map_err(|_| KvError::Cdc("first poll timed out"))?;
    assert!(matches!(first, Err(KvError::Grpc(_))));

    let second = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("recovery poll timed out"))??;
    assert!(!second.active_region_li.contains(&10));
    assert!(second.active_region_li.contains(&20));
    assert!(second.active_region_li.contains(&21));

    for _ in 0..200 {
      let ready = record_li
        .borrow()
        .iter()
        .filter(|(_, region_id, register)| *register && (*region_id == 20 || *region_id == 21))
        .count();
      if ready >= 2 {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    let scan_snapshot = scan_li.borrow().clone();
    assert_eq!(scan_snapshot[1], (a.clone(), z.clone()));
    assert_eq!(scan_snapshot[2], (n.clone(), z.clone()));
    let record_snapshot = record_li.borrow().clone();
    assert!(record_snapshot.iter().any(|(_, id, reg)| *id == 20 && *reg));
    assert!(record_snapshot.iter().any(|(_, id, reg)| *id == 21 && *reg));

    let _ = store_stop_tx.send(());
    let _ = pd_stop_tx.send(());
    let _ = boot_stop_tx.send(());
    store_server
      .await
      .map_err(|_| KvError::RegionError("store server join failed"))?
      .map_err(|_| KvError::RegionError("store server io failed"))?;
    pd_server
      .await
      .map_err(|_| KvError::RegionError("pd server join failed"))?
      .map_err(|_| KvError::RegionError("pd server io failed"))?;
    boot
      .await
      .map_err(|_| KvError::RegionError("bootstrap join failed"))?
      .map_err(|_| KvError::RegionError("bootstrap io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_recovery_keeps_decoded_row_and_watermark() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let a = b"a".to_vec();
    let z = b"z".to_vec();
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    let store_listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("store listener failed"))?;
    let store_addr = store_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("store address unavailable"))?
      .to_string();

    let (pd_stop_tx, pd_stop_rx) = oneshot::channel::<()>();
    let (store_stop_tx, mut store_stop_rx) = oneshot::channel::<()>();
    let (scan_started_tx, scan_started_rx) = oneshot::channel::<()>();

    let addr = store_addr.clone();
    let (pd_a, pd_z) = (a.clone(), z.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut scan_tx = Some(scan_started_tx);
      for step in 0..4 {
        let (id, raw) = srv.next_grpc_msg().await?;
        match step {
          0 | 3 => {
            let _ = scan_range(&raw)?;
            send_unary(
              &mut srv,
              id,
              &scan_resp(vec![region(10, pd_a.clone(), pd_z.clone(), 1)]),
            )
            .await?;
          }
          1 => send_unary(&mut srv, id, &store_resp(&addr)).await?,
          _ => {
            // Hold the recovery scan open so the caller can cancel in flight.
            let _ = scan_range(&raw)?;
            if let Some(tx) = scan_tx.take() {
              let _ = tx.send(());
            }
          }
        }
      }
      let _ = pd_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, _first) = next_feed(&mut srv).await?;
      srv.send_head(id, false).await?;
      srv.send_msg(id, &kept_event(10, b"kept", b"v")).await?;
      let mut reregistered = false;
      loop {
        let next = next_feed(&mut srv);
        match hio::select(
          &mut store_stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((id, req)))) => {
            if !reregistered
              && matches!(
                req.request,
                Some(cdcpb::change_data_request::Request::Register(_))
              )
            {
              reregistered = true;
              srv.send_msg(id, &resolved_event(120, &[10])).await?;
            }
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?;

    let (bootstrap, boot_stop_tx, boot) = bootstrap_channel().await?;
    let pd_channel = GrpcChannel::connect("127.0.0.1", pd_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("pd connect failed"))?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let transport = TiKvTransport::from_pd(pd, Rc::new(bootstrap), Vec::new(), None);
    let codec = KeyspaceCodec::new(
      KeyspaceId::new(7).map_err(|_| KvError::Cdc("keyspace id rejected"))?,
      "anydb",
    );
    let client = TiKvClient::from_transport(transport.clone(), codec);
    let source = Rc::new(GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client));
    let req = CdcPollReq {
      observed_start: a,
      observed_end: z,
      checkpoint_ts: 0,
      filter_loop: false,
      extra_op_old_value: false,
    };

    let task = {
      let source = Rc::clone(&source);
      let req = req.clone();
      hio::spawn_local(async move { source.poll_commit(req).await })
    };
    let _ = scan_started_rx.await;
    task.cancel();
    let _ = task.await;

    let second = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("recovery poll timed out"))??;
    assert_eq!(second.row_li.len(), 1);
    assert_eq!(second.row_li[0].value, b"v");
    assert_eq!(second.resolved_ts, 100);

    let _ = store_stop_tx.send(());
    let _ = pd_stop_tx.send(());
    let _ = boot_stop_tx.send(());
    store_server
      .await
      .map_err(|_| KvError::RegionError("store server join failed"))?
      .map_err(|_| KvError::RegionError("store server io failed"))?;
    pd_server
      .await
      .map_err(|_| KvError::RegionError("pd server join failed"))?
      .map_err(|_| KvError::RegionError("pd server io failed"))?;
    boot
      .await
      .map_err(|_| KvError::RegionError("bootstrap join failed"))?
      .map_err(|_| KvError::RegionError("bootstrap io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
