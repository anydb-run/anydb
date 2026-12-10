//! Single-core shared `TiKvTransport`, `KeyspaceLayout` resolution and per-keyspace clients
//! multiplexing over one HTTP/2 connection, and single-keyspace transaction guards.

use std::{
  cell::Cell,
  future::Future,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, KeyspaceId, KeyspaceLayout, KeyspaceSlot, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CommitKind, GetReq, KeyspaceCodec, KvClient, KvError, PdClient, ReadMode, RegionMeta, TiKvClient,
  TiKvTransport, TiKvTxn, TxnCfg, resolve_keyspace_layout,
};
use anydb_kv_mock::{MockCluster, begin_mock};
use anydb_kv_proto::{
  keyspacepb::{KeyspaceMeta, KeyspaceState, LoadKeyspaceRequest, LoadKeyspaceResponse},
  kvrpcpb::{PrewriteResponse, StoreSafeTsRequest, StoreSafeTsResponse},
  metapb::{Peer, RegionEpoch, Store},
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
use ihash::{HashMap, HashMapExt};

/// Builds a transport over one connected channel with a synthetic PD snapshot.
fn test_transport(channel: GrpcChannel, cluster_id: u64, store_id: u64) -> TiKvTransport {
  let channel = Rc::new(channel);
  let addr = String::from("test://bootstrap");
  let pd = Rc::new(PdClient::with_shared_channel(
    Rc::clone(&channel),
    cluster_id,
    addr.clone(),
  ));
  TiKvTransport::from_pd(
    pd,
    channel,
    vec![Store {
      id: store_id,
      address: addr.clone(),
      ..Store::default()
    }],
    Some(addr),
  )
}
use prost::Message;

type TestResult<T = ()> = Result<T, KvError>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_RESET: u8 = 0x3;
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
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  fn new(rx: Rx, tx: Tx) -> Self {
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

  /// Resets one response stream so the client sees it as terminated.
  async fn send_reset(&mut self, id: u32) -> IoResult<()> {
    let frame = Self::frame(FRAME_RESET, 0, id, &8_u32.to_be_bytes());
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
fn region_covering_every_keyspace() -> RegionMeta {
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
fn resolve_keyspace_layout_resolves_slot_and_rejects_missing_when_disabled() -> TestResult {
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
    let transport = TiKvTransport::from_pd(pd, Rc::new(tikv_channel), Vec::new(), None);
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

    let channel = Rc::new(
      GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
        .await
        .expect("connect transport"),
    );
    let pd = Rc::new(PdClient::with_shared_channel(
      Rc::clone(&channel),
      9,
      addr.to_string(),
    ));
    let transport = TiKvTransport::from_pd(
      pd,
      channel,
      vec![Store {
        id: 1,
        address: addr.to_string(),
        ..Store::default()
      }],
      Some(addr.to_string()),
    );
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
fn mock_cluster_concurrent_slot_isolates_key_and_forbids_cross_keyspace_txn() -> TestResult {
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
          let mut txn = begin_mock(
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
      let txn = begin_mock(
        cluster.clone(),
        codec.clone(),
        TxnCfg::new(),
        TimeoutBudget::empty(),
      )
      .await?;
      assert_eq!(txn.keyspace_id(), codec.id());
      txn.assert_keyspace(codec.id())?;
      let other = if codec.id() == sys_id { pg_id } else { sys_id };
      assert!(matches!(
        txn.assert_keyspace(other),
        Err(KvError::InvalidKeyspace(
          "cross-keyspace transaction is forbidden"
        ))
      ));
      assert_eq!(
        txn.get(b"same_logical_key").await?,
        Some(slot.suffix().as_bytes().to_vec())
      );
    }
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
      let mut head_id = None;
      let mut batch_no = 0_u32;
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
            if head_id != Some(stream_id) {
              srv.send_head(stream_id, false).await?;
              head_id = Some(stream_id);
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
                  batch_no = batch_no.saturating_add(1);
                  let commit_ts = 199 + u64::from(batch_no);
                  batch_resp::Cmd::Prewrite(PrewriteResponse {
                    one_pc_commit_ts: commit_ts,
                    min_commit_ts: commit_ts,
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
            if batch_no == 1 {
              // Kill the coalesced stream: the next commit must rebuild it
              // instead of degrading to unary calls forever.
              srv.send_reset(stream_id).await?;
            }
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn tikv mock failed"))?;

    let transport = test_transport(tikv_channel, 7, 1);
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_every_keyspace());
    let codec = MockCluster::new().codec("anydb")?;
    let client = TiKvClient::from_transport(transport.clone(), codec.clone());
    let mut txn = TiKvTxn::begin_at(client, TxnCfg::new(), TimeoutBudget::empty(), 100).await?;
    txn.put(b"point/one-pc", b"value")?;
    let outcome = txn.commit().await?;
    assert!(saw_one_pc.get(), "single-region commit must request 1PC");
    assert_eq!(outcome.kind, CommitKind::OnePc);
    assert_eq!(outcome.commit_ts, 200);

    // Give the read pump time to observe the reset before the next command.
    sleep(Duration::from_millis(20)).await;
    let next_client = TiKvClient::from_transport(transport, codec);
    let mut next =
      TiKvTxn::begin_at(next_client, TxnCfg::new(), TimeoutBudget::empty(), 101).await?;
    next.put(b"point/one-pc", b"value")?;
    let rebuilt = next.commit().await?;
    assert_eq!(rebuilt.kind, CommitKind::OnePc);
    assert_eq!(rebuilt.commit_ts, 201);

    let _ = stop_tx.send(());
    let _ = srv.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn kv_call_store_connect_respects_budget() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let boot = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bind bootstrap listener failed"))?;
    let boot_addr = boot
      .local_addr()
      .map_err(|_| KvError::RegionError("read bootstrap address failed"))?;
    // Accepts TCP but never completes HTTP/2, so only the budget ends the dial.
    let hang = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bind store listener failed"))?;
    let hang_addr = hang
      .local_addr()
      .map_err(|_| KvError::RegionError("read store address failed"))?
      .to_string();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let (stream, _peer) = boot.accept().await?;
      let (rx, tx) = stream.into_split();
      H2Server::new(rx, tx).handshake().await?;
      let _held = hang.accept().await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn budget server failed"))?;

    let boot_channel =
      GrpcChannel::connect("127.0.0.1", boot_addr.port(), H2Cfg::default()).await?;
    let channel = Rc::new(boot_channel);
    let pd = Rc::new(PdClient::with_shared_channel(
      Rc::clone(&channel),
      7,
      boot_addr.to_string(),
    ));
    let transport = TiKvTransport::from_pd(
      pd,
      channel,
      vec![Store {
        id: 1,
        address: hang_addr,
        ..Default::default()
      }],
      Some(boot_addr.to_string()),
    );
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_every_keyspace());
    let client = TiKvClient::from_transport(transport, MockCluster::new().codec("anydb")?);
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(50)), None, None);
    let result = client
      .get(GetReq {
        key_li: vec![b"point/late".to_vec()],
        ts: 100,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await;
    assert!(
      matches!(result, Err(KvError::Timeout(_))),
      "an unbounded connect must surface the caller's timeout"
    );

    let _ = stop_tx.send(());
    srv
      .await
      .map_err(|_| KvError::RegionError("budget server join failed"))?
      .map_err(|_| KvError::RegionError("budget server io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
