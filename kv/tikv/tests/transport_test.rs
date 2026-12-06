//! Single-core shared `TiKvTransport`, `KeyspaceLayout` resolution and per-keyspace clients
//! multiplexing over one HTTP/2 connection, and single-keyspace transaction guards.

use core::alloc::Layout;
use std::{
  alloc::{GlobalAlloc, System},
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::Future,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, KeyspaceId, KeyspaceLayout, KeyspaceSlot, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CommitKind, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvTxnHandle, MockCluster,
  MockTxn, PdClient, ReadMode, RegionMeta, TiKvClient, TiKvTransport, TiKvTxn, TxnCfg,
  resolve_keyspace_layout,
};
use anydb_kv_proto::{
  keyspacepb::{KeyspaceMeta, KeyspaceState, LoadKeyspaceRequest, LoadKeyspaceResponse},
  kvrpcpb::{
    BatchGetResponse, ExecDetailsV2, GetResponse, HealthFeedback, KvPair, PrewriteResponse,
    StoreSafeTsRequest, StoreSafeTsResponse, TimeDetailV2,
  },
  metapb::{Peer, RegionEpoch},
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use hio::{
  Either, IoError, MockRuntime, Runtime,
  buf::{
    AsyncReadRent, AsyncWriteRent, BufResult, IoBuf, IoBufMut, IoBufMutExt, IoVecBuf, IoVecBufMut,
    LocalBuf, LocalBufMut,
  },
  net::Shutdown,
  sync::oneshot,
  tcp::listen,
  time::{sleep, timeout_at},
};
use hio_mock::{MockDriver, MockSock};
use hio_trait::{ErrorKind, IoResult, TcpDriver};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use prost::Message;

type TestResult<T = ()> = Result<T, KvError>;

// Thread-local allocation counter so one test core observes only its own heap.
thread_local! {
  static ALLOC_CNT: Cell<u64> = const { Cell::new(0) };
}

/// Allocation counter wrapper around the platform allocator.
struct CountingAlloc;

// SAFETY: every method forwards the exact layout and pointer it received to
// `System`, and the counter is thread-local, so no operation can race.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    note_alloc();
    // SAFETY: the caller upholds the `GlobalAlloc::alloc` contract and the
    // layout is forwarded unchanged.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    note_alloc();
    // SAFETY: same contract as `alloc`, zero-initialized by the system.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the pointer and layout come from a previous allocation.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    note_alloc();
    // SAFETY: the caller upholds the `GlobalAlloc::realloc` contract.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

/// Records one allocation without touching the allocator itself.
fn note_alloc() {
  let _ = ALLOC_CNT.try_with(|cell| cell.set(cell.get().saturating_add(1)));
}

/// Current thread's allocation count.
fn alloc_cnt() -> u64 {
  ALLOC_CNT.try_with(Cell::get).unwrap_or(0)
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

/// Minimal HTTP/2 mock server over any connected transport.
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

  /// Reads the next complete gRPC message on any stream.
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

#[derive(Debug, Clone)]
struct RecordedRpc {
  ks_id: u32,
  physical_key: Vec<u8>,
}

fn region_covering_all_keyspaces() -> RegionMeta {
  RegionMeta {
    id: 101,
    start_key: b"x".to_vec(),
    end_key: b"y".to_vec(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(Peer {
      id: 1,
      store_id: 1,
      role: 0,
      is_witness: false,
    }),
    peer_li: vec![Peer {
      id: 1,
      store_id: 1,
      role: 0,
      is_witness: false,
    }],
    term: 1,
    store_id: 1,
    bucket: None,
  }
}

#[test]
fn resolve_keyspace_layout_resolves_slots_and_rejects_missing_when_disabled() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let layout = KeyspaceLayout::new("tenant_a")?;
    let slot_li = [
      KeyspaceSlot::Sys,
      KeyspaceSlot::Engine(EngineKind::Pg),
      KeyspaceSlot::Engine(EngineKind::Valkey),
    ];

    // auto_create = false rejects missing keyspaces.
    let err = resolve_keyspace_layout(&cluster, &layout, &slot_li, false).await;
    assert!(matches!(err, Err(KvError::InvalidKeyspace(_))));

    // auto_create = true creates and resolves in exact slot order.
    let resolved_li = cluster.resolve_layout(&layout, &slot_li, true).await?;
    assert_eq!(resolved_li.len(), 3);
    assert_eq!(resolved_li[0].0, KeyspaceSlot::Sys);
    assert_eq!(resolved_li[0].1.name(), "tenant_a_sys");
    assert_eq!(resolved_li[1].0, KeyspaceSlot::Engine(EngineKind::Pg));
    assert_eq!(resolved_li[1].1.name(), "tenant_a_pg");
    assert_eq!(resolved_li[2].0, KeyspaceSlot::Engine(EngineKind::Valkey));
    assert_eq!(resolved_li[2].1.name(), "tenant_a_valkey");

    // Re-resolving with auto_create = false now succeeds and matches IDs.
    let reloaded_li = resolve_keyspace_layout(&cluster, &layout, &slot_li, false).await?;
    for ((_, a), (_, b)) in resolved_li.iter().zip(reloaded_li.iter()) {
      a.assert_keyspace_id(b.id())?;
    }
    let wrong_id = KeyspaceId::new(resolved_li[1].1.id().get())?;
    assert!(matches!(
      resolved_li[0].1.assert_keyspace_id(wrong_id),
      Err(KvError::InvalidKeyspace(_))
    ));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn resolve_layout_over_grpc_pd_channel_respects_auto_create_false() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (pd_channel, server_io) = open_channel(&rt)?;
    let (done_tx, done_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let mut ks_map = HashMap::new();
      ks_map.insert(
        String::from("prod_sys"),
        KeyspaceMeta {
          id: Some(10),
          name: String::from("prod_sys"),
          state: KeyspaceState::Enabled as i32,
          created_at: 0,
          state_changed_at: 0,
          config: Default::default(),
        },
      );
      ks_map.insert(
        String::from("prod_pg"),
        KeyspaceMeta {
          id: Some(11),
          name: String::from("prod_pg"),
          state: KeyspaceState::Enabled as i32,
          created_at: 0,
          state_changed_at: 0,
          config: Default::default(),
        },
      );
      let mut done_rx = done_rx;
      loop {
        let frame_fut = srv.next_grpc_msg();
        let wait = hio::select(
          &mut done_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), frame_fut),
        )
        .await;
        match wait {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((stream_id, raw)))) => {
            let req = LoadKeyspaceRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let resp = LoadKeyspaceResponse {
              header: None,
              keyspace: ks_map.get(&req.name).cloned(),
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
    .map_err(|_| KvError::RegionError("spawn pd mock failed"))?;

    let pd = Rc::new(PdClient::with_channel(
      pd_channel,
      42,
      String::from("127.0.0.1:2379"),
    ));
    let (tikv_channel, _tikv_peer) = open_channel(&rt)?;
    let transport = TiKvTransport::new(tikv_channel, 42).with_pd(pd);
    let layout = KeyspaceLayout::new("prod")?;

    let two_slot_li = [KeyspaceSlot::Sys, KeyspaceSlot::Engine(EngineKind::Pg)];
    let resolved_li = transport
      .resolve_layout(&layout, &two_slot_li, false)
      .await?;
    assert_eq!(resolved_li[0].1.id().get(), 10);
    assert_eq!(resolved_li[1].1.id().get(), 11);
    assert_eq!(
      transport
        .client_for_slot(KeyspaceSlot::Sys)?
        .keyspace_id()
        .get(),
      10
    );
    assert_eq!(
      transport
        .client_for_slot(KeyspaceSlot::Engine(EngineKind::Pg))?
        .keyspace_id()
        .get(),
      11
    );

    // Missing `_valkey` is rejected when auto_create = false.
    let err = transport
      .resolve_layout(&layout, &[KeyspaceSlot::Engine(EngineKind::Valkey)], false)
      .await;
    assert!(matches!(err, Err(KvError::InvalidKeyspace(_))));

    let _ = done_tx.send(());
    let _ = srv.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn shared_transport_multiplexes_keyspace_clients_with_strict_prefix_and_usage_isolation()
-> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (tikv_channel, server_io) = open_channel(&rt)?;
    let recorded = Rc::new(RefCell::new(Vec::<RecordedRpc>::new()));
    let recorded_srv = Rc::clone(&recorded);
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
              let Some(BatchCmd::Get(get_req)) = req.cmd else {
                return Err(IoError::new(ErrorKind::InvalidData));
              };
              let ctx = get_req
                .context
                .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
              let ks_id = ctx.keyspace_id;
              let expected_prefix = KeyspaceId::new(ks_id)
                .map_err(|_| IoError::new(ErrorKind::InvalidData))?
                .api_v2_prefix();
              if !get_req.key.starts_with(&expected_prefix) {
                return Err(IoError::new(ErrorKind::InvalidData));
              }
              recorded_srv.borrow_mut().push(RecordedRpc {
                ks_id,
                physical_key: get_req.key.clone(),
              });
              let cpu_ns = u64::from(ks_id) * 1_000;
              resp_li.push(BatchResp {
                cmd: Some(batch_resp::Cmd::Get(GetResponse {
                  value: format!("val_{ks_id}").into_bytes(),
                  not_found: false,
                  exec_details_v2: Some(Box::new(ExecDetailsV2 {
                    time_detail_v2: Some(TimeDetailV2 {
                      process_wall_time_ns: cpu_ns,
                      ..Default::default()
                    }),
                    ..Default::default()
                  })),
                  ..Default::default()
                })),
              });
            }
            let batch_resp = BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: batch_req.request_id_li,
              transport_layer_load: 3,
              health_feedback: Some(HealthFeedback {
                store_id: 1,
                slow_score: 17,
                feedback_seq_no: 1,
              }),
            };
            srv.send_msg(stream_id, &batch_resp).await?;
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn tikv mock failed"))?;

    let transport = TiKvTransport::new(tikv_channel, 77);
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_all_keyspaces());

    let slot_spec_li = [
      (KeyspaceSlot::Sys, 101_u32, "app_sys"),
      (KeyspaceSlot::Engine(EngineKind::Pg), 202_u32, "app_pg"),
      (
        KeyspaceSlot::Engine(EngineKind::Valkey),
        303_u32,
        "app_valkey",
      ),
    ];
    let mut handle_li: Vec<TiKvClient> = Vec::with_capacity(slot_spec_li.len());
    for (slot, id, name) in slot_spec_li {
      let codec = KeyspaceCodec::new(KeyspaceId::new(id)?, name);
      transport.register_keyspace(slot, codec);
      handle_li.push(transport.client_for_slot(slot)?);
    }

    for (idx, other) in handle_li.iter().enumerate() {
      assert_eq!(other.cluster_id(), 77);
      assert_eq!(other.keyspace().id().get(), slot_spec_li[idx].1);
      assert!(handle_li[0].transport().same_transport(other.transport()));
    }

    // Verify `begin_txn_at` creates a TiKvTxn locked to that handle's keyspace.
    let sys_txn = handle_li[0]
      .begin_txn_at(TxnCfg::new(), TimeoutBudget::empty(), 55)
      .await?;
    assert_eq!(sys_txn.keyspace_id().get(), 101);
    sys_txn.assert_keyspace(KeyspaceId::new(101)?)?;
    assert!(matches!(
      sys_txn.assert_keyspace(KeyspaceId::new(202)?),
      Err(KvError::InvalidKeyspace(
        "cross-keyspace transaction is forbidden"
      ))
    ));
    drop(sys_txn);

    // Issue concurrent GETs for the exact same logical key across all three handles.
    let mut join_li = Vec::with_capacity(handle_li.len());
    for handle in &handle_li {
      let h = handle.clone();
      join_li.push(
        hio::try_spawn_local(async move {
          let req = GetReq {
            key_li: vec![b"shared_key".to_vec()],
            ts: 100,
            mode: ReadMode::Leader,
            request_source: Some(LocalHipStr::from("external")),
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          };
          h.get(req).await
        })
        .map_err(|_| KvError::RegionError("spawn get task failed"))?,
      );
    }

    for (idx, task) in join_li.into_iter().enumerate() {
      let val_li = task
        .await
        .map_err(|_| KvError::RegionError("get task cancelled"))??;
      let expected_id = slot_spec_li[idx].1;
      assert_eq!(
        val_li,
        vec![Some(format!("val_{expected_id}").into_bytes())]
      );
    }

    assert!(transport.store_conn_cnt() <= 1);
    assert_eq!(transport.store_conn_cnt(), 1);
    assert_eq!(transport.health_score(1), Some(17));

    // Verify every outbound request carried its exact 4-byte `x{ks_id}` prefix + `context.keyspace_id`.
    {
      let rpc_li = recorded.borrow();
      assert_eq!(rpc_li.len(), 3);
      for &(_, id, _) in &slot_spec_li {
        let expected_prefix = KeyspaceId::new(id)?.api_v2_prefix();
        let mut expected_phys = expected_prefix.to_vec();
        expected_phys.extend_from_slice(b"shared_key");
        assert!(
          rpc_li
            .iter()
            .any(|rpc| rpc.ks_id == id && rpc.physical_key == expected_phys),
          "missing outbound RPC for keyspace {id}"
        );
      }
    }

    // Verify independent usage counters per client.
    for (idx, handle) in handle_li.iter().enumerate() {
      let expected_ns = u64::from(slot_spec_li[idx].1) * 1_000;
      assert_eq!(handle.usage().tikv_cpu_ns, expected_ns);
      let taken = handle.take_usage();
      assert_eq!(taken.tikv_cpu_ns, expected_ns);
      assert_eq!(handle.usage().tikv_cpu_ns, 0);
    }

    let _ = stop_tx.send(());
    srv
      .await
      .map_err(|_| KvError::RegionError("server join failed"))?
      .map_err(|_| KvError::RegionError("server io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn bootstrap_store_eviction_reconnects_from_real_address() -> TestResult {
  // A real runtime is required because the transport dials a loopback address
  // and `current_net_core` is only installed by the platform runtime.
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bind reconnect listener failed"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("read reconnect listener address failed"))?;
    let accept_cnt = Rc::new(Cell::new(0_usize));
    let srv_cnt = Rc::clone(&accept_cnt);
    let (close_second_tx, mut close_second_rx) = oneshot::channel::<()>();
    // Serve one safe-ts request per accepted connection, then keep it open
    // until the test consumed the response so the FIN never races the reply.
    let srv = hio::try_spawn_local(async move {
      while srv_cnt.get() < 2 {
        let (stream, _peer) = listener
          .accept()
          .await
          .map_err(|_| KvError::RegionError("accept reconnect client failed"))?;
        srv_cnt.set(srv_cnt.get().saturating_add(1));
        let (rx, tx) = stream.into_split();
        let mut srv = H2Server::new(rx, tx);
        srv
          .handshake()
          .await
          .map_err(|_| KvError::RegionError("reconnect handshake failed"))?;
        let (stream_id, raw) = srv
          .next_grpc_msg()
          .await
          .map_err(|_| KvError::RegionError("read reconnect request failed"))?;
        let _req = StoreSafeTsRequest::decode(raw.as_slice())
          .map_err(|_| KvError::RegionError("decode safe-ts request failed"))?;
        let safe_ts = 700 + srv_cnt.get() as u64;
        srv
          .send_head(stream_id, false)
          .await
          .map_err(|_| KvError::RegionError("send reconnect headers failed"))?;
        srv
          .send_msg(stream_id, &StoreSafeTsResponse { safe_ts })
          .await
          .map_err(|_| KvError::RegionError("send reconnect response failed"))?;
        srv
          .send_head(stream_id, true)
          .await
          .map_err(|_| KvError::RegionError("send reconnect trailer failed"))?;
        if srv_cnt.get() == 1 {
          // Closing while the follow-up request is in flight surfaces a
          // transport failure that evicts the dead pooled connection.
          let _ = srv.next_grpc_msg().await;
        } else {
          let _ = hio::select(&mut close_second_rx, srv.next_grpc_msg()).await;
        }
      }
      Ok::<(), KvError>(())
    })
    .map_err(|_| KvError::RegionError("spawn reconnect server failed"))?;

    let transport = TiKvTransport::connect(&addr.to_string(), 9, H2Cfg::default())
      .await
      .expect("connect transport");
    let codec = KeyspaceCodec::new(KeyspaceId::new(7)?, "anydb");
    let client = transport.client_for(codec);

    // The first request rides the live bootstrap channel.
    let first = client
      .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
      .await
      .expect("first safe ts");
    assert_eq!(first, 701);

    // The next request reaches the server while it still owns the bootstrap
    // connection; the server then closes, so this call fails and evicts it.
    let _ = client
      .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
      .await;
    sleep(Duration::from_millis(20)).await;

    // The reconnect must dial the real target address rather than reuse the
    // evicted bootstrap channel.
    let second = client
      .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
      .await
      .expect("reconnect safe ts");
    assert_eq!(second, 702);
    assert_eq!(accept_cnt.get(), 2);
    let _ = close_second_tx.send(());

    srv
      .await
      .map_err(|_| KvError::RegionError("reconnect server join failed"))??;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_cluster_concurrent_slots_isolate_keys_and_forbid_cross_keyspace_txn() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let layout = KeyspaceLayout::new("multi")?;
    let slot_li = [
      KeyspaceSlot::Sys,
      KeyspaceSlot::Engine(EngineKind::Pg),
      KeyspaceSlot::Engine(EngineKind::Valkey),
    ];
    let resolved_li = cluster.resolve_layout(&layout, &slot_li, true).await?;

    let mut task_li = Vec::with_capacity(resolved_li.len());
    for (slot, codec) in &resolved_li {
      let client = cluster.client_for_slot(&layout, *slot)?;
      assert_eq!(client.keyspace().id(), codec.id());
      let cluster_cloned = cluster.clone();
      let codec_cloned = codec.clone();
      let tag = slot.suffix().as_bytes().to_vec();
      task_li.push(
        hio::try_spawn_local(async move {
          let mut txn = MockTxn::begin(
            cluster_cloned,
            codec_cloned,
            TxnCfg::new(),
            TimeoutBudget::empty(),
          )
          .await?;
          txn.put(b"same_logical_key", &tag)?;
          txn.commit().await?;
          Ok::<(), KvError>(())
        })
        .map_err(|_| KvError::RegionError("spawn mock write failed"))?,
      );
    }

    for task in task_li {
      task
        .await
        .map_err(|_| KvError::RegionError("mock write join failed"))??;
    }

    let sys_id = resolved_li[0].1.id();
    let pg_id = resolved_li[1].1.id();
    for (slot, codec) in &resolved_li {
      let txn = MockTxn::begin(
        cluster.clone(),
        codec.clone(),
        TxnCfg::new(),
        TimeoutBudget::empty(),
      )
      .await?;
      let handle = KvTxnHandle::Mock(txn);
      assert_eq!(handle.keyspace_id(), codec.id());
      handle.assert_keyspace(codec.id())?;
      let other = if codec.id() == sys_id { pg_id } else { sys_id };
      assert!(matches!(
        handle.assert_keyspace(other),
        Err(KvError::InvalidKeyspace(
          "cross-keyspace transaction is forbidden"
        ))
      ));
      assert_eq!(
        handle.get(b"same_logical_key").await?,
        Some(slot.suffix().as_bytes().to_vec())
      );
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Max warm single-key point-get allocations observed on a mock core.
///
/// The fast path packs one physical key and returns one value; the HPACK
/// frame, the `prost` request/response and the coalescing queue account for
/// the rest. The steady-state count is 58, so the gate leaves headroom for a
/// runtime bookkeeping change while still failing if the generic multi-key
/// region map, done set and retry list are reintroduced on the hot path.
const WARM_POINT_GET_ALLOC_MAX: u64 = 72;

#[test]
fn warm_point_get_and_batch_point_get_share_one_region() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (tikv_channel, server_io) = open_channel(&rt)?;
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let get_cnt = Rc::new(Cell::new(0_u64));
    let batch_cnt = Rc::new(Cell::new(0_u64));
    let batch_key_cnt = Rc::new(Cell::new(0_u64));
    let srv_get_cnt = Rc::clone(&get_cnt);
    let srv_batch_cnt = Rc::clone(&batch_cnt);
    let srv_batch_key_cnt = Rc::clone(&batch_key_cnt);
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let mut head_sent = false;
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
            if !head_sent {
              srv.send_head(stream_id, false).await?;
              head_sent = true;
            }
            let batch_req = BatchCommandsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let mut resp_li = Vec::with_capacity(batch_req.request_li.len());
            for req in batch_req.request_li {
              let Some(cmd) = req.cmd else {
                return Err(IoError::new(ErrorKind::InvalidData));
              };
              let resp = match cmd {
                BatchCmd::Get(_) => {
                  srv_get_cnt.set(srv_get_cnt.get().saturating_add(1));
                  batch_resp::Cmd::Get(GetResponse {
                    value: b"payload".to_vec(),
                    not_found: false,
                    ..Default::default()
                  })
                }
                BatchCmd::BatchGet(batch) => {
                  srv_batch_cnt.set(srv_batch_cnt.get().saturating_add(1));
                  srv_batch_key_cnt.set(
                    srv_batch_key_cnt
                      .get()
                      .saturating_add(batch.key_li.len() as u64),
                  );
                  let pair_li = batch
                    .key_li
                    .into_iter()
                    .map(|key| KvPair {
                      key,
                      value: b"payload".to_vec(),
                      error: None,
                    })
                    .collect();
                  batch_resp::Cmd::BatchGet(BatchGetResponse {
                    pair_li,
                    ..Default::default()
                  })
                }
                _ => return Err(IoError::new(ErrorKind::InvalidData)),
              };
              resp_li.push(BatchResp { cmd: Some(resp) });
            }
            let batch_resp = BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: batch_req.request_id_li,
              transport_layer_load: 0,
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

    let transport = TiKvTransport::new(tikv_channel, 7);
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_all_keyspaces());
    let codec = MockCluster::new().codec("anydb")?;
    let client = TiKvClient::from_transport(transport, codec);

    let mk_req = |key_li: Vec<Vec<u8>>| GetReq {
      key_li,
      ts: 100,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    };

    let warm = client.get(mk_req(vec![b"point/warm".to_vec()])).await?;
    assert_eq!(warm[0].as_deref(), Some(b"payload".as_slice()));
    // A second warm round stabilizes the HPACK table and the shared frame pool.
    let warm = client.get(mk_req(vec![b"point/warm".to_vec()])).await?;
    assert_eq!(warm[0].as_deref(), Some(b"payload".as_slice()));

    let before = alloc_cnt();
    let value_li = client.get(mk_req(vec![b"point/warm".to_vec()])).await?;
    let alloc_n = alloc_cnt().saturating_sub(before);
    assert_eq!(value_li[0].as_deref(), Some(b"payload".as_slice()));
    assert!(
      alloc_n <= WARM_POINT_GET_ALLOC_MAX,
      "warm point get allocated {alloc_n} objects, above {WARM_POINT_GET_ALLOC_MAX}"
    );

    let batch = client
      .get(mk_req(vec![b"point/a".to_vec(), b"point/b".to_vec()]))
      .await?;
    assert_eq!(batch.len(), 2);
    assert!(batch.iter().all(Option::is_some));
    assert_eq!(get_cnt.get(), 3, "one Get per single-key read");
    assert_eq!(batch_cnt.get(), 1, "two keys share one BatchGet");
    assert_eq!(batch_key_cnt.get(), 2, "BatchGet carries both keys");

    let _ = stop_tx.send(());
    let _ = srv.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn tikv_txn_single_region_commits_with_one_pc() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (tikv_channel, server_io) = open_channel(&rt)?;
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let saw_one_pc = Rc::new(Cell::new(false));
    let srv_saw_one_pc = Rc::clone(&saw_one_pc);
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let mut head_sent = false;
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
            if !head_sent {
              srv.send_head(stream_id, false).await?;
              head_sent = true;
            }
            let batch_req = BatchCommandsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let mut resp_li = Vec::with_capacity(batch_req.request_li.len());
            for req in batch_req.request_li {
              let Some(cmd) = req.cmd else {
                return Err(IoError::new(ErrorKind::InvalidData));
              };
              let resp = match cmd {
                BatchCmd::Prewrite(prewrite) => {
                  srv_saw_one_pc.set(prewrite.try_one_pc);
                  batch_resp::Cmd::Prewrite(PrewriteResponse {
                    one_pc_commit_ts: 200,
                    min_commit_ts: 200,
                    ..Default::default()
                  })
                }
                _ => return Err(IoError::new(ErrorKind::InvalidData)),
              };
              resp_li.push(BatchResp { cmd: Some(resp) });
            }
            let batch_resp = BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: batch_req.request_id_li,
              transport_layer_load: 0,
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

    let transport = TiKvTransport::new(tikv_channel, 7);
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_all_keyspaces());
    let codec = MockCluster::new().codec("anydb")?;
    let client = TiKvClient::from_transport(transport, codec);
    let mut txn = TiKvTxn::begin_at(client, TxnCfg::new(), TimeoutBudget::empty(), 100).await?;
    txn.put(b"point/one-pc", b"value")?;
    let outcome = txn.commit().await?;
    assert!(saw_one_pc.get(), "single-region commit must request 1PC");
    assert_eq!(outcome.kind, CommitKind::OnePc);
    assert_eq!(outcome.commit_ts, 200);

    let _ = stop_tx.send(());
    let _ = srv.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
