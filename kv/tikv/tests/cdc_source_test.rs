//! Real `GrpcCdcSource` behaviour: encoded region bounds, keyspace clipping,
//! split recovery and poll cancellation safety.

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
  IoError, IoResult, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  sync::oneshot,
  tcp::listen,
  time::{sleep, timeout_at},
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

/// One feed request observed by the store server.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FeedRecord {
  region_id: u64,
  start: Vec<u8>,
  end: Vec<u8>,
  register: bool,
}

type RecordLi = Rc<RefCell<Vec<FeedRecord>>>;
type ScanLi = Rc<RefCell<Vec<(Vec<u8>, Vec<u8>)>>>;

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
      encryption_meta: Vec::new(),
      is_in_flashback: false,
      flashback_start_ts: 0,
    }),
    leader: Some(peer(store_id)),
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
    event_li: vec![
      cdcpb::Event {
        region_id,
        body: Some(cdcpb::event::Body::Error(Box::default())),
        ..Default::default()
      },
      cdcpb::Event {
        region_id,
        body: Some(cdcpb::event::Body::ResolvedTs(160)),
        ..Default::default()
      },
    ],
    resolved_ts: None,
  }
}

/// Records one feed request; other streams on the connection are ignored.
fn record(raw: &[u8], record_li: &RecordLi) -> bool {
  let Ok(req) = cdcpb::ChangeDataRequest::decode(raw) else {
    return false;
  };
  let (register, keep) = match req.request {
    Some(cdcpb::change_data_request::Request::Register(_)) => (true, true),
    Some(cdcpb::change_data_request::Request::Deregister(_)) => (false, true),
    _ => (false, false),
  };
  if !keep {
    return false;
  }
  record_li.borrow_mut().push(FeedRecord {
    region_id: req.region_id,
    start: req.start_key,
    end: req.end_key,
    register,
  });
  true
}

/// Reads messages until one feed request decoded, returning its stream id.
async fn next_feed_msg<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  srv: &mut H2Server<Rx, Tx>,
  record_li: &RecordLi,
) -> IoResult<u32> {
  loop {
    let (stream_id, raw) = srv.next_grpc_msg().await?;
    if record(raw.as_slice(), record_li) {
      return Ok(stream_id);
    }
  }
}

#[test]
fn cdc_source_keeps_encoded_bound_and_registers_split_child() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let observed_start = b"a".to_vec();
    let observed_end = b"z".to_vec();
    let mid = encode(b"m");
    let end = encode(b"p");
    let mid2 = encode(b"n");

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

    let record_li: RecordLi = Rc::new(RefCell::new(Vec::new()));
    let scan_li: ScanLi = Rc::new(RefCell::new(Vec::new()));
    let (step1_tx, step1_rx) = oneshot::channel::<()>();
    let (step2_tx, step2_rx) = oneshot::channel::<()>();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();

    // Scripted PD: two discovery scans, one store lookup and one recovery scan.
    let pd_scan = Rc::clone(&scan_li);
    let (pd_mid, pd_end, pd_mid2) = (mid.clone(), end.clone(), mid2.clone());
    let pd_server = hio::try_spawn_local(async move {
      let (stream, _peer) = pd_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for step in 0..4 {
        let (stream_id, raw) = srv.next_grpc_msg().await?;
        match step {
          0 => {
            let req = pdpb::BatchScanRegionsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let range = req
              .range_li
              .first()
              .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
            pd_scan
              .borrow_mut()
              .push((range.start_key.clone(), range.end_key.clone()));
            let resp = scan_resp(vec![region(10, pd_mid.clone(), pd_end.clone(), 1)]);
            srv.send_head(stream_id, false).await?;
            srv.send_msg(stream_id, &resp).await?;
            srv.send_head(stream_id, true).await?;
          }
          1 => {
            let req = pdpb::BatchScanRegionsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let range = req
              .range_li
              .first()
              .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
            pd_scan
              .borrow_mut()
              .push((range.start_key.clone(), range.end_key.clone()));
            let resp = scan_resp(vec![region(11, pd_end.clone(), Vec::new(), 1)]);
            srv.send_head(stream_id, false).await?;
            srv.send_msg(stream_id, &resp).await?;
            srv.send_head(stream_id, true).await?;
          }
          2 => {
            let resp = pdpb::GetStoreResponse {
              header: Some(ok_header()),
              store: Some(metapb::Store {
                id: 1,
                address: store_addr.clone(),
                state: metapb::StoreState::Up as i32,
                label_li: Vec::new(),
                version: String::new(),
                peer_address: String::new(),
                status_address: String::new(),
                git_hash: String::new(),
                start_timestamp: 0,
                deploy_path: String::new(),
                last_heartbeat: 0,
                physically_destroyed: false,
                node_state: 0,
              }),
            };
            srv.send_head(stream_id, false).await?;
            srv.send_msg(stream_id, &resp).await?;
            srv.send_head(stream_id, true).await?;
          }
          _ => {
            let req = pdpb::BatchScanRegionsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let range = req
              .range_li
              .first()
              .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
            pd_scan
              .borrow_mut()
              .push((range.start_key.clone(), range.end_key.clone()));
            let resp = scan_resp(vec![
              region(20, pd_mid.clone(), pd_mid2.clone(), 1),
              region(21, pd_mid2.clone(), pd_end.clone(), 1),
            ]);
            srv.send_head(stream_id, false).await?;
            srv.send_msg(stream_id, &resp).await?;
            srv.send_head(stream_id, true).await?;
          }
        }
      }
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    // Scripted store: registers, one resolved frame, then a split error.
    let store_record = Rc::clone(&record_li);
    let store_server = hio::try_spawn_local(async move {
      let (stream, _peer) = store_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let stream_id = next_feed_msg(&mut srv, &store_record).await?;
      srv.send_head(stream_id, false).await?;
      let _ = next_feed_msg(&mut srv, &store_record).await?;

      let _ = step1_rx.await;
      srv
        .send_msg(stream_id, &resolved_event(100, &[10, 11]))
        .await?;
      let _ = step2_rx.await;
      srv.send_msg(stream_id, &error_event(10)).await?;
      for _ in 0..3 {
        let _ = next_feed_msg(&mut srv, &store_record).await?;
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("store server spawn failed"))?;

    // The bootstrap channel stays unused but must be a live connection.
    let boot_listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bootstrap listener failed"))?;
    let boot_addr = boot_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("bootstrap address unavailable"))?;
    let (boot_stop_tx, boot_stop_rx) = oneshot::channel::<()>();
    let boot = hio::try_spawn_local(async move {
      let (stream, _peer) = boot_listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let _ = boot_stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("bootstrap spawn failed"))?;
    let bootstrap_channel = GrpcChannel::connect("127.0.0.1", boot_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("bootstrap connect failed"))?;

    let pd_channel = GrpcChannel::connect("127.0.0.1", pd_addr.port(), H2Cfg::default())
      .await
      .map_err(|_| KvError::RegionError("pd connect failed"))?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let transport = TiKvTransport::from_pd(pd, Rc::new(bootstrap_channel), Vec::new(), None);
    let codec = KeyspaceCodec::new(
      KeyspaceId::new(7).map_err(|_| KvError::Cdc("keyspace id rejected"))?,
      "anydb",
    );
    let client = TiKvClient::from_transport(transport.clone(), codec);
    let source = Rc::new(GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client));

    let req = CdcPollReq {
      observed_start: observed_start.clone(),
      observed_end: observed_end.clone(),
      checkpoint_ts: 0,
      filter_loop: false,
      extra_op_old_value: false,
    };

    // The first poll registers both regions, then waits for a frame. Cancel it
    // while it waits: the stream and every later frame must survive.
    let first_task = {
      let source = Rc::clone(&source);
      let req = req.clone();
      hio::spawn_local(async move { source.poll_commit(req).await })
    };
    let (ready_tx, ready_rx) = oneshot::channel::<()>();
    let watch_record = Rc::clone(&record_li);
    let watcher = hio::spawn_local(async move {
      for _ in 0..200 {
        if watch_record.borrow().len() >= 2 {
          break;
        }
        sleep(Duration::from_millis(5)).await;
      }
      let _ = ready_tx.send(());
    });
    let _ = ready_rx.await;
    let _ = watcher.await;
    first_task.cancel();
    let _ = first_task.await;

    let _ = step1_tx.send(());
    let first = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req.clone()),
    )
    .await
    .map_err(|_| KvError::Cdc("first poll timed out"))??;
    assert_eq!(first.resolved_ts, 100);
    assert_eq!(first.active_region_li.len(), 2);

    let _ = step2_tx.send(());
    let second = timeout_at(
      Instant::now() + Duration::from_secs(2),
      source.poll_commit(req),
    )
    .await
    .map_err(|_| KvError::Cdc("recovery poll timed out"))??;
    assert!(!second.active_region_li.contains(&10));
    assert!(second.active_region_li.contains(&20));
    assert!(second.active_region_li.contains(&21));

    let (done_tx, done_rx) = oneshot::channel::<()>();
    let watch_record = Rc::clone(&record_li);
    let watcher = hio::spawn_local(async move {
      for _ in 0..200 {
        if watch_record.borrow().len() >= 5 {
          break;
        }
        sleep(Duration::from_millis(5)).await;
      }
      let _ = done_tx.send(());
    });
    let _ = done_rx.await;
    let _ = watcher.await;
    let record_snapshot = record_li.borrow().clone();
    assert_eq!(
      record_snapshot[0],
      FeedRecord {
        region_id: 10,
        start: mid.clone(),
        end: end.clone(),
        register: true,
      }
    );
    assert_eq!(
      record_snapshot[1],
      FeedRecord {
        region_id: 11,
        start: end.clone(),
        end: observed_end.clone(),
        register: true,
      }
    );
    assert_eq!(record_snapshot[2].region_id, 10);
    assert!(!record_snapshot[2].register);
    assert_eq!(
      record_snapshot[3],
      FeedRecord {
        region_id: 20,
        start: mid.clone(),
        end: mid2.clone(),
        register: true,
      }
    );
    assert_eq!(
      record_snapshot[4],
      FeedRecord {
        region_id: 21,
        start: mid2.clone(),
        end: end.clone(),
        register: true,
      }
    );

    // Discovery scanned the whole observed range, then the retired half.
    let scan_snapshot = scan_li.borrow().clone();
    assert_eq!(
      scan_snapshot[0],
      (observed_start.clone(), observed_end.clone())
    );
    assert_eq!(scan_snapshot[1], (end.clone(), observed_end));
    assert_eq!(scan_snapshot[2], (mid, end));

    let _ = boot_stop_tx.send(());
    boot
      .await
      .map_err(|_| KvError::RegionError("bootstrap join failed"))?
      .map_err(|_| KvError::RegionError("bootstrap io failed"))?;
    let _ = stop_tx.send(());
    store_server
      .await
      .map_err(|_| KvError::RegionError("store server join failed"))?
      .map_err(|_| KvError::RegionError("store server io failed"))?;
    pd_server
      .await
      .map_err(|_| KvError::RegionError("pd server join failed"))?
      .map_err(|_| KvError::RegionError("pd server io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
