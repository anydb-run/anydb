//! Region retry, transaction-status verification and read-mode behavior.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
  thread::Builder as ThreadBuilder,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprReq, CoprTask, DagPlan, ExecNode, KvClient, KvError, PdClient, REQ_TYPE_DAG, ReadMode,
  RegionMeta, ScanReq, TiKvClient, TiKvTransport,
  rpc::{CheckTxnStatusReq, KvTxnRpc},
};
use anydb_kv_mock::{MockCluster, MockRegion, MockTiKvClient};
use anydb_kv_proto::{
  coprocessor, errorpb, kvrpcpb,
  metapb::{self, Peer, RegionEpoch},
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use anydb_tuple::encode_memcmp;
use hio::{
  Either, IoError, MockRuntime,
  buf::{
    AsyncReadRent, AsyncWriteRent, BufResult, IoBuf, IoBufMut, IoBufMutExt, IoVecBuf, IoVecBufMut,
    LocalBuf, LocalBufMut,
  },
  net::Shutdown,
  sync::oneshot,
  time::timeout_at,
};
use hio_mock::{MockDriver, MockSock};
use hio_trait::{ErrorKind, IoResult, TcpDriver};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use prost::Message;

type TestResult = Result<(), KvError>;

/// Builds a transport over one connected channel with a synthetic PD snapshot.
///
/// The PD channel is a closed mock pair: the tests never serve PD, and a
/// closed peer makes any incidental TSO probe fail without touching the store
/// connection.
fn test_transport(
  rt: &MockRuntime,
  channel: GrpcChannel,
  cluster_id: u64,
  store_id: u64,
) -> TiKvTransport {
  let (pd_io, _dead_pd) = mock_pair(rt).expect("mock pd pair");
  let pd_channel = Rc::new(
    GrpcChannel::from_split("pd", pd_io.clone(), pd_io, H2Cfg::default()).expect("mock pd channel"),
  );
  let pd = Rc::new(PdClient::with_shared_channel(
    pd_channel,
    cluster_id,
    String::new(),
  ));
  let channel = Rc::new(channel);
  let addr = String::from("test://bootstrap");
  TiKvTransport::from_pd(
    pd,
    channel,
    vec![metapb::Store {
      id: store_id,
      address: addr.clone(),
      ..metapb::Store::default()
    }],
    Some(addr),
  )
}

fn check_txn_status_req(primary: Vec<u8>, lock_ts: u64) -> CheckTxnStatusReq {
  CheckTxnStatusReq {
    primary,
    lock_ts,
    caller_start_ts: lock_ts + 1,
    current_ts: lock_ts + 1,
    rollback_if_not_exist: false,
    resolving_pessimistic_lock: false,
    verify_is_primary: true,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

#[test]
fn transaction_status_reports_a_committed_transaction() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let key = codec.pack_key(b"undetermined");
    let start_ts = cluster.tso_one();
    let commit_ts = start_ts + 5;
    cluster.commit_write(
      vec![(key.clone(), Some(b"value".to_vec()))],
      start_ts,
      commit_ts,
      0,
    );
    let status = client
      .check_txn_status(check_txn_status_req(key, start_ts))
      .await?;
    assert_eq!(status.commit_ts, commit_ts);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn transaction_status_reports_an_unknown_transaction() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let lock_ts = cluster.tso_one();
    let status = client
      .check_txn_status(check_txn_status_req(codec.pack_key(b"missing"), lock_ts))
      .await?;
    assert_eq!(
      status.commit_ts, 0,
      "an unknown transaction was reported committed"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn stale_read_falls_back_to_the_leader() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let start_ts = cluster.tso_one();
    let commit_ts = cluster.tso_one();
    cluster.commit_write(
      vec![(codec.pack_key(b"fallback"), Some(b"value".to_vec()))],
      start_ts,
      commit_ts,
      0,
    );
    cluster.set_stale_not_ready(true);
    let pair_li = client
      .scan(ScanReq {
        begin: b"a".to_vec(),
        end: b"z".to_vec(),
        limit: 8,
        ts: commit_ts,
        mode: ReadMode::Follower,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: LocalHipStr::from("external"),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(pair_li, vec![(b"fallback".to_vec(), b"value".to_vec())]);
    assert_eq!(cluster.stale_fallback_cnt(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn follower_read_skips_witness_and_leader_peer() {
  let leader = Peer {
    id: 1,
    store_id: 101,
    role: 0,
    is_witness: false,
  };
  let follower = Peer {
    id: 2,
    store_id: 102,
    role: 0,
    is_witness: false,
  };
  let witness = Peer {
    id: 3,
    store_id: 103,
    role: 0,
    is_witness: true,
  };
  let meta = RegionMeta {
    id: 10,
    start_key: Vec::new(),
    end_key: Vec::new(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(leader),
    peer_li: vec![leader, witness, follower],
    term: 7,
    store_id: leader.store_id,
    bucket: None,
  };
  assert_eq!(meta.select_peer(ReadMode::Leader, 0), Some(&leader));
  assert_eq!(meta.select_peer(ReadMode::Follower, 0), Some(&follower));
  assert_eq!(meta.select_peer(ReadMode::StaleRead, 1), Some(&follower));
  assert_eq!(meta.select_peer(ReadMode::RcCheckTs, 0), Some(&leader));
}

#[test]
fn key_error_maps_retryable_and_abort_flag() {
  let retryable = kvrpcpb::KeyError {
    retryable: String::from("retry"),
    ..kvrpcpb::KeyError::default()
  };
  assert!(matches!(
    TiKvClient::key_error(retryable),
    KvError::Conflict
  ));
  let abort = kvrpcpb::KeyError {
    abort: String::from("abort"),
    ..kvrpcpb::KeyError::default()
  };
  assert!(matches!(
    TiKvClient::key_error(abort),
    KvError::RegionError(_)
  ));
}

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

struct Frame {
  kind: u8,
  flag: u8,
  id: u32,
  payload: Vec<u8>,
}

/// Minimal HTTP/2 mock server over an in-memory socket pair.
struct H2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
  buf_map: HashMap<u32, Vec<u8>>,
  pending_li: VecDeque<Frame>,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  fn new(rx: Rx, tx: Tx) -> Self {
    Self {
      rx,
      tx,
      buf_map: HashMap::new(),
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
      let frame = self.read_frame().await?;
      if frame.kind == FRAME_SETTINGS && frame.flag & FLAG_ACK == 0 {
        let ack = Self::frame(FRAME_SETTINGS, FLAG_ACK, 0, &[]);
        self.write_raw(&ack).await?;
        let srv_settings = Self::frame(FRAME_SETTINGS, 0, 0, &[]);
        self.write_raw(&srv_settings).await?;
        return Ok(());
      }
    }
  }

  async fn send_head(&mut self, id: u32, trailer: bool) -> IoResult<()> {
    let mut block = Vec::new();
    if trailer {
      encode_hpack_literal(&mut block, b"grpc-status", b"0");
    } else {
      // Static table index 8 => `:status: 200`.
      block.push(0x88);
      encode_hpack_literal(&mut block, b"content-type", b"application/grpc");
    }
    let flag = FLAG_END_HEADERS | if trailer { FLAG_END_STREAM } else { 0 };
    let frame = Self::frame(FRAME_HEADERS, flag, id, &block);
    self.write_raw(&frame).await
  }

  async fn send_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    let frame = Self::frame(FRAME_DATA, 0, id, &payload);
    self.write_raw(&frame).await
  }

  async fn next_grpc_msg(&mut self) -> IoResult<(u32, Vec<u8>)> {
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
          let ack = Self::frame(FRAME_PING, FLAG_ACK, 0, &frame.payload);
          self.write_raw(&ack).await?;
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

fn mock_pair(rt: &MockRuntime) -> IoResult<(MockIo, MockIo)> {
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

fn open_channel(rt: &MockRuntime) -> Result<(GrpcChannel, MockIo), KvError> {
  let (client_io, server_io) =
    mock_pair(rt).map_err(|_| KvError::RegionError("tcp pair failed"))?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  Ok((channel, server_io))
}

/// Encodes one physical region bound as a memcmp key for the error payload.
fn encoded_region(region: &MockRegion, store_id: u64) -> metapb::Region {
  let mut start_key = Vec::new();
  encode_memcmp(&region.start_key, &mut start_key);
  let mut end_key = Vec::new();
  if !region.end_key.is_empty() {
    encode_memcmp(&region.end_key, &mut end_key);
  }
  metapb::Region {
    id: region.id,
    start_key,
    end_key,
    region_epoch: Some(RegionEpoch {
      conf_ver: 1,
      version: 1,
    }),
    peer_li: vec![Peer {
      id: 1,
      store_id,
      role: 0,
      is_witness: false,
    }],
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  }
}

#[test]
fn scan_retry_resumes_after_a_region_error() -> TestResult {
  // The retry stack plus the in-memory HTTP/2 server overflow the default test
  // thread stack in debug builds, so run the body on an explicitly sized one.
  let result = ThreadBuilder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(|| scan_retry_body().map_err(|error| error.to_string()))
    .map_err(|_| KvError::RegionError("scan retry thread spawn failed"))?
    .join()
    .map_err(|_| KvError::RegionError("scan retry thread panicked"))?;
  result.map_err(|_| KvError::RegionError("scan retry body failed"))?;
  Ok(())
}

fn scan_retry_body() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let region_li = cluster.region_li();
    let region = region_li
      .first()
      .ok_or(KvError::RegionError("missing mock region"))?
      .clone();
    let encoded = encoded_region(&region, region.store_id);
    let lock_info = kvrpcpb::LockInfo {
      primary_lock: codec.pack_key(b"b"),
      lock_version: 10,
      key: codec.pack_key(b"b"),
      lock_ttl: 3_000,
      txn_size: 1,
      lock_type: kvrpcpb::Op::Put as i32,
      lock_for_update_ts: 0,
      use_async_commit: false,
      min_commit_ts: 0,
      secondary_li: Vec::new(),
      duration_to_last_update_ms: 0,
      shared_lock_li: Vec::new(),
      is_txn_file: false,
    };

    let (channel, server_io) = open_channel(&rt)?;
    let scan_cnt = Rc::new(Cell::new(0_u32));
    let srv_scan_cnt = Rc::clone(&scan_cnt);
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let mut stream_head_sent = false;
      loop {
        let next = srv.next_grpc_msg();
        match hio::select(
          &mut stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((stream_id, raw)))) => {
            if !stream_head_sent {
              srv.send_head(stream_id, false).await?;
              stream_head_sent = true;
            }
            let batch_req = BatchCommandsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let mut resp_li = Vec::with_capacity(batch_req.request_li.len());
            for req in batch_req.request_li {
              let resp = match req.cmd {
                Some(BatchCmd::Scan(scan_req)) => {
                  let index = srv_scan_cnt.get();
                  srv_scan_cnt.set(index.saturating_add(1));
                  match index {
                    0 => batch_resp::Cmd::Scan(kvrpcpb::ScanResponse {
                      pair_li: vec![
                        kvrpcpb::KvPair {
                          error: None,
                          key: scan_req.start_key.clone(),
                          value: b"v0".to_vec(),
                        },
                        kvrpcpb::KvPair {
                          error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(Box::new(lock_info.clone())),
                            ..kvrpcpb::KeyError::default()
                          })),
                          key: lock_info.key.clone(),
                          value: Vec::new(),
                        },
                      ],
                      ..kvrpcpb::ScanResponse::default()
                    }),
                    1 => batch_resp::Cmd::Scan(kvrpcpb::ScanResponse {
                      region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
                          current_region_li: vec![encoded.clone()],
                        })),
                        ..errorpb::Error::default()
                      })),
                      ..kvrpcpb::ScanResponse::default()
                    }),
                    _ => batch_resp::Cmd::Scan(kvrpcpb::ScanResponse {
                      pair_li: vec![kvrpcpb::KvPair {
                        error: None,
                        key: scan_req.start_key.clone(),
                        value: b"v2".to_vec(),
                      }],
                      ..kvrpcpb::ScanResponse::default()
                    }),
                  }
                }
                Some(BatchCmd::CheckTxnStatus(_)) => {
                  batch_resp::Cmd::CheckTxnStatus(kvrpcpb::CheckTxnStatusResponse {
                    action: kvrpcpb::Action::TtlExpireRollback as i32,
                    ..kvrpcpb::CheckTxnStatusResponse::default()
                  })
                }
                Some(BatchCmd::ResolveLock(_)) => {
                  batch_resp::Cmd::ResolveLock(kvrpcpb::ResolveLockResponse::default())
                }
                _ => return Err(IoError::new(ErrorKind::InvalidData)),
              };
              resp_li.push(BatchResp { cmd: Some(resp) });
            }
            let batch_resp = BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: batch_req.request_id_li,
              transport_layer_load: 1,
              health_feedback: None,
            };
            srv.send_msg(stream_id, &batch_resp).await?;
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn tikv mock failed"))?;

    let transport = test_transport(&rt, channel, cluster.cluster_id(), region.store_id);
    cluster.fill_cache(&mut transport.cache().borrow_mut());
    let client = transport.client_for(codec);
    let pair_li = client
      .scan(ScanReq {
        begin: b"a".to_vec(),
        end: b"z".to_vec(),
        limit: 4,
        ts: cluster.tso_one(),
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: LocalHipStr::from("external"),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    let _ = stop_tx.send(());
    let _ = srv.await;
    assert_eq!(pair_li.len(), 2, "scan dropped a retried page: {pair_li:?}");
    assert_eq!(pair_li[0].0, b"a");
    assert_ne!(
      pair_li[1].0, b"a",
      "the retried scan re-read the region head"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn descending_index_scan_pages_toward_the_lower_bound() -> TestResult {
  let result = ThreadBuilder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(|| desc_paging_body().map_err(|error| error.to_string()))
    .map_err(|_| KvError::RegionError("desc paging thread spawn failed"))?
    .join()
    .map_err(|_| KvError::RegionError("desc paging thread panicked"))?;
  result.map_err(|_| KvError::RegionError("desc paging body failed"))?;
  Ok(())
}

fn desc_paging_body() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let region = cluster
      .region_li()
      .first()
      .cloned()
      .ok_or(KvError::RegionError("missing mock region"))?;
    let (channel, server_io) = open_channel(&rt)?;
    let recorded = Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new()));
    let srv_recorded = Rc::clone(&recorded);
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      loop {
        let next = srv.next_grpc_msg();
        match hio::select(
          &mut stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((stream_id, raw)))) => {
            let req = coprocessor::Request::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let range = req
              .range_li
              .first()
              .cloned()
              .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
            let first = srv_recorded.borrow().is_empty();
            srv_recorded
              .borrow_mut()
              .push((range.start.clone(), range.end.clone()));
            // The first page covers the upper half; the second covers down to
            // the lower bound and stops the loop.
            let resp = if first {
              let mut mid = range.start.clone();
              mid.push(0);
              coprocessor::Response {
                range: Some(coprocessor::KeyRange {
                  start: mid,
                  end: range.end,
                }),
                ..coprocessor::Response::default()
              }
            } else {
              coprocessor::Response {
                range: Some(range),
                ..coprocessor::Response::default()
              }
            };
            srv.send_head(stream_id, false).await?;
            srv.send_msg(stream_id, &resp).await?;
            srv.send_head(stream_id, true).await?;
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn tikv mock failed"))?;

    let transport = test_transport(&rt, channel, cluster.cluster_id(), region.store_id);
    cluster.fill_cache(&mut transport.cache().borrow_mut());
    let client = transport.client_for(codec.clone());
    let task_range = codec.pack_range(b"a", b"z");
    let mut plan = DagPlan::index_scan(1024, 7, Vec::new(), false, Vec::new());
    match &mut plan.root {
      ExecNode::IndexScan { desc, .. } => *desc = true,
      _other => return Err(KvError::Coprocessor("not an index scan")),
    }
    let req = CoprReq {
      dag_data: plan.to_dag_request().encode_to_vec(),
      out_field_li: Vec::new(),
      task_li: vec![CoprTask {
        region_id: region.id,
        store_id: region.store_id,
        range: coprocessor::KeyRange {
          start: task_range.start.clone(),
          end: task_range.end.clone(),
        },
      }],
      desc: true,
      start_ts: 1,
      paging_size: 2,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: true,
      single_page: false,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };
    let _batch = client.coprocessor(req).await?;
    let _ = stop_tx.send(());
    let _ = srv.await;
    let recorded = recorded.borrow();
    assert_eq!(recorded.len(), 2, "descending paging did not continue");
    assert_eq!(recorded[0].0, task_range.start);
    assert_eq!(recorded[1].0, task_range.start);
    assert!(
      recorded[1].1 > recorded[0].0,
      "the second page did not shrink the upper bound"
    );
    assert!(
      recorded[1].1 < recorded[0].1,
      "the upper bound did not advance from resp.range.start"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
