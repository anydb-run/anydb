//! Integration tests for `RV5_02`: strict receiver-side `SnapBudget` accounting
//! (matching cumulative buffered bytes mid-stream), zero-overshoot on forged metadata,
//! and multi-follower concurrent snapshot delivery within `max_snap_queue_bytes`.

use core::cell::Cell;
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  thread,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  CrashableMemLog, DriverErr, DurableLog, ERR_NO_SNAPSHOT, EnvelopeAck, FsDurableLog,
  HioFsDurableLog, M_ENVELOPE, M_SNAP_STREAM, SVC_WITNESS, SnapChunkMsg, SnapEndMsg,
  SnapSpoolStore, SnapStreamReq, WitnessDriver, WitnessNetCfg, WitnessNode, envelope_to_wire,
};
use hio::{
  MockRuntime, PlatDriver, Runtime, current_driver, current_net_core, mock::MockDriver,
  spawn_local, time::sleep,
};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, read_frame, send_err, write_frame,
};
use hio_sync::Notify;
use hio_trait::{
  Advise, BufResult, Cap, DirEntry, ErrorKind, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver,
  IoError, IoResult, OpenOpt, PathView, SyncMode,
};
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Envelope, Msg, Slot, Snapshot};

#[derive(icode::Encode)]
struct WireSnapMeta {
  through_slot: u64,
  total_bytes: u64,
  crc32: u32,
  chunk_byte: u32,
  voter_cfg: Option<()>,
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn start_mock_witness(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  max_snap_queue_bytes: usize,
  net_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, CrashableMemLog>> {
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(15),
    rpc_timeout: Duration::from_millis(300),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(20),
    snap_timeout: Duration::from_secs(3),
    snap_chunk_byte: 8 * 1024,
    max_snap_queue_bytes,
    max_snap_total_bytes: 16 * 1024 * 1024,
    ..WitnessNetCfg::default()
  };
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 64 * 1024,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  Rc::new(
    WitnessNode::start(
      driver,
      PlainEndpoint::bind(
        net_core.clone(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap(),
      PlainEndpoint::bind(
        net_core,
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap(),
      cfg_net,
    )
    .unwrap(),
  )
}

#[derive(Clone)]
struct StagedSnapHandler {
  meta_only_16mib: bool,
  chunk_payload: Vec<u8>,
  chunk0_sent: Rc<Notify>,
  allow_finish: Rc<Notify>,
  opened: Rc<Cell<bool>>,
}

impl RpcHandler<MockDriver> for StagedSnapHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<MockDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_SNAP_STREAM {
      return Ok(());
    }
    self.opened.set(true);
    let _req: SnapStreamReq = decode_msg(&first.payload)?;
    if self.meta_only_16mib {
      let meta = WireSnapMeta {
        through_slot: 9,
        total_bytes: 16 * 1024 * 1024,
        crc32: 0x1234_5678,
        chunk_byte: 8 * 1024,
        voter_cfg: None,
      };
      let payload = encode_msg(&meta)?;
      write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, payload),
        true,
      )
      .await?;
      self.chunk0_sent.notify_one();
      return Ok(());
    }

    let snap = Snapshot::new(Slot(9), self.chunk_payload.clone());
    let meta = WireSnapMeta {
      through_slot: 9,
      total_bytes: snap.state_byte.len() as u64,
      crc32: snap.crc32,
      chunk_byte: 8 * 1024,
      voter_cfg: None,
    };
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&meta)?,
      ),
      false,
    )
    .await?;

    let mut chunks = snap.state_byte.chunks(8 * 1024).enumerate();
    if let Some((seq, data)) = chunks.next() {
      let frame_bytes = encode_msg(&SnapChunkMsg {
        seq: seq as u64,
        offset: 0,
        data: data.to_vec(),
      })?;
      write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, frame_bytes),
        false,
      )
      .await?;
      // Wait for receiver credit frame confirming chunk 0 is buffered on receiver.
      let _credit = read_frame(&mut stream).await?;
      self.chunk0_sent.notify_one();
    }
    self.allow_finish.notified().await;

    let mut off = 8 * 1024_u64;
    let mut cnt = 1_u64;
    for (seq, data) in chunks {
      let frame_bytes = encode_msg(&SnapChunkMsg {
        seq: seq as u64,
        offset: off,
        data: data.to_vec(),
      })?;
      write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, frame_bytes),
        false,
      )
      .await?;
      let _credit = read_frame(&mut stream).await?;
      off += data.len() as u64;
      cnt += 1;
    }
    let end_bytes = encode_msg(&SnapEndMsg {
      total_bytes: snap.state_byte.len() as u64,
      chunk_cnt: cnt,
      crc32: snap.crc32,
    })?;
    write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::StreamEnd, SVC_WITNESS, M_SNAP_STREAM, end_bytes),
      true,
    )
    .await?;
    Ok(())
  }
}

#[test]
fn rv5_02_forged_16mib_meta_zero_payload_holds_zero_budget() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2)];
    let node = start_mock_witness(
      NodeId(1),
      &members,
      CrashableMemLog::new(),
      32 * 1024,
      mock_core.clone(),
    )
    .await;

    let srv_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 77)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    let done = Rc::new(Notify::new());
    let opened = Rc::new(Cell::new(false));
    let handler = StagedSnapHandler {
      meta_only_16mib: true,
      chunk_payload: Vec::new(),
      chunk0_sent: Rc::clone(&done),
      allow_finish: Rc::new(Notify::new()),
      opened: Rc::clone(&opened),
    };
    let srv_task = spawn_local(async move {
      let _ = RpcServer::new(srv_ep).serve(handler).await;
    });

    node.try_set_peer_addr(NodeId(2), srv_addr).unwrap();
    let cli_ep = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 78)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli_ep.connect(node.local_addr()).await.unwrap();
    let trigger = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::CatchUpReply {
        entry_li: Vec::new(),
        snap_slot: Some(Slot(9)),
      },
    });
    let _: EnvelopeAck = RpcClient::new(conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &trigger,
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .unwrap();
    done.notified().await;
    while node.stats().snap_pull_active {
      sleep(Duration::from_millis(5)).await;
    }

    assert!(opened.get());
    assert_eq!(node.stats().peak_snap_queue_bytes, 0);
    assert_eq!(node.stats().cur_snap_queue_bytes, 0);
    assert!(node.last_snapshot().is_none());

    conn.close().await;
    srv_task.cancel();
    let _ = srv_task.await;
    node.shutdown().await;
  });
}

#[test]
fn rv5_02_receiver_holds_chunk_budget_until_stream_completes_and_serves_four_peers() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2)];
    let node = start_mock_witness(
      NodeId(1),
      &members,
      CrashableMemLog::new(),
      32 * 1024,
      mock_core.clone(),
    )
    .await;

    let srv_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 81)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    let chunk0_sent = Rc::new(Notify::new());
    let allow_finish = Rc::new(Notify::new());
    let opened = Rc::new(Cell::new(false));
    let expected_payload = vec![0x5Au8; 24 * 1024];
    let handler = StagedSnapHandler {
      meta_only_16mib: false,
      chunk_payload: expected_payload.clone(),
      chunk0_sent: Rc::clone(&chunk0_sent),
      allow_finish: Rc::clone(&allow_finish),
      opened: Rc::clone(&opened),
    };
    let srv_task = spawn_local(async move {
      let _ = RpcServer::new(srv_ep).serve(handler).await;
    });

    node.try_set_peer_addr(NodeId(2), srv_addr).unwrap();
    let cli_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 82)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli_ep.connect(node.local_addr()).await.unwrap();
    let trigger = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::CatchUpReply {
        entry_li: Vec::new(),
        snap_slot: Some(Slot(9)),
      },
    });
    let _: EnvelopeAck = RpcClient::new(conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &trigger,
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .unwrap();

    chunk0_sent.notified().await;
    // Receiver MUST hold the buffered 8 KiB chunk inside SnapBudget while waiting for remaining chunks.
    assert_eq!(node.stats().cur_snap_queue_bytes, 8 * 1024);

    allow_finish.notify_one();
    while node.last_snapshot().is_none() {
      sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(node.last_snapshot().unwrap().state_byte, expected_payload);
    assert_eq!(node.stats().peak_snap_queue_bytes, 24 * 1024);
    assert_eq!(node.stats().cur_snap_queue_bytes, 0);

    conn.close().await;
    srv_task.cancel();
    let _ = srv_task.await;
    node.shutdown().await;

    // 4-way concurrent snapshot catch-up across 4 partitioned followers in a 9-node cluster
    // capped at 32 KiB SnapBudget.
    let nine_members: Vec<NodeId> = (1..=9_u64).map(NodeId).collect();
    let mut cluster = Vec::with_capacity(9);
    for &id in &nine_members {
      cluster.push(
        start_mock_witness(
          id,
          &nine_members,
          CrashableMemLog::new(),
          32 * 1024,
          mock_core.clone(),
        )
        .await,
      );
    }
    for i in 0..9 {
      for j in 0..9 {
        if i != j {
          cluster[i]
            .try_set_peer_addr(nine_members[j], cluster[j].local_addr())
            .unwrap();
          if i >= 5 || j >= 5 {
            cluster[i].set_peer_blocked(nine_members[j], true);
          }
        }
      }
    }

    for s in 0..3_u64 {
      cluster[0]
        .propose(format!("seed-{s}").into_bytes())
        .await
        .unwrap();
    }
    while (0..5).any(|i| cluster[i].committed_slot() < Some(Slot(2))) {
      sleep(Duration::from_millis(10)).await;
    }
    let big_snap = vec![0x3Cu8; 24 * 1024];
    for node in &cluster[..5] {
      node
        .compact_through(Slot(2), big_snap.clone())
        .await
        .unwrap();
    }

    // Heal partition on all 4 lagging followers concurrently and drive one post-compaction propose.
    for (i, node) in cluster.iter().enumerate() {
      for (j, peer) in nine_members.iter().enumerate() {
        if i != j {
          node.set_peer_blocked(*peer, false);
        }
      }
    }
    cluster[0].propose(b"after-snap".to_vec()).await.unwrap();
    while (5..9).any(|i| cluster[i].last_snapshot().is_none()) {
      sleep(Duration::from_millis(10)).await;
    }
    for n in &cluster {
      assert!(n.stats().peak_snap_queue_bytes <= 32 * 1024);
      assert_eq!(n.stats().cur_snap_queue_bytes, 0);
    }
    for node in &cluster[5..9] {
      assert_eq!(node.last_snapshot().unwrap().state_byte, big_snap);
    }

    for n in cluster {
      n.shutdown().await;
    }
  });
}

fn make_rv25_tmp_dir(tag: &str) -> PathBuf {
  let ns = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_rv25_02_{tag}_{}_{ns}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}

#[derive(Clone)]
struct NoSnapErrHandler {
  open_cnt: Rc<Cell<u64>>,
}

impl RpcHandler<MockDriver> for NoSnapErrHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<MockDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_SNAP_STREAM {
      return Ok(());
    }
    self.open_cnt.set(self.open_cnt.get().saturating_add(1));
    let _req: SnapStreamReq = decode_msg(&first.payload)?;
    send_err(
      &mut stream,
      SVC_WITNESS,
      M_SNAP_STREAM,
      ERR_NO_SNAPSHOT,
      "no snapshot available",
    )
    .await
  }
}

#[test]
fn rv25_02_snap_pull_err_observability_and_peer_backoff() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let node = start_mock_witness(
      NodeId(1),
      &members,
      CrashableMemLog::new(),
      32 * 1024,
      mock_core.clone(),
    )
    .await;

    let open_cnt = Rc::new(Cell::new(0_u64));
    let srv_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 91)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    let handler = NoSnapErrHandler {
      open_cnt: Rc::clone(&open_cnt),
    };
    let srv_task = spawn_local(async move {
      let _ = RpcServer::new(srv_ep).serve(handler).await;
    });
    node.try_set_peer_addr(NodeId(2), srv_addr).unwrap();

    let cli_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 92)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli_ep.connect(node.local_addr()).await.unwrap();
    let trigger = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::CatchUpReply {
        entry_li: Vec::new(),
        snap_slot: Some(Slot(9)),
      },
    });

    // Trigger 5 failures spaced across exponential backoff windows (20, 40, 80, 160ms).
    for attempt in 0..5_u64 {
      let _: EnvelopeAck = RpcClient::new(conn.clone())
        .unary_with_opts(
          SVC_WITNESS,
          M_ENVELOPE,
          &trigger,
          CallOpts::default().with_timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
      while node.stats().snap_pull_active {
        sleep(Duration::from_millis(2)).await;
      }
      assert_eq!(node.stats().snap_pull_err, attempt + 1);
      assert_eq!(open_cnt.get(), attempt + 1);

      // Immediately sending duplicate triggers inside backoff window must NOT open new streams.
      for _ in 0..3 {
        let _: EnvelopeAck = RpcClient::new(conn.clone())
          .unary_with_opts(
            SVC_WITNESS,
            M_ENVELOPE,
            &trigger,
            CallOpts::default().with_timeout(Duration::from_secs(2)),
          )
          .await
          .unwrap();
      }
      sleep(Duration::from_millis(5)).await;
      assert_eq!(open_cnt.get(), attempt + 1);

      if attempt < 4 {
        let wait_ms = (20_u64 << attempt) + 5;
        sleep(Duration::from_millis(wait_ms)).await;
      }
    }
    assert_eq!(node.stats().snap_pull_err, 5);

    // While peer 2 is in backoff, healthy peer 3 is selected immediately and succeeds.
    let srv3_ep = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 93)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv3_addr = srv3_ep.local_addr().unwrap();
    let chunk0_sent = Rc::new(Notify::new());
    let allow_finish = Rc::new(Notify::new());
    let opened3 = Rc::new(Cell::new(false));
    let expected_payload = vec![0x77_u8; 16 * 1024];
    let handler3 = StagedSnapHandler {
      meta_only_16mib: false,
      chunk_payload: expected_payload.clone(),
      chunk0_sent: Rc::clone(&chunk0_sent),
      allow_finish: Rc::clone(&allow_finish),
      opened: Rc::clone(&opened3),
    };
    let srv3_task = spawn_local(async move {
      let _ = RpcServer::new(srv3_ep).serve(handler3).await;
    });
    node.try_set_peer_addr(NodeId(3), srv3_addr).unwrap();
    let trigger3 = envelope_to_wire(&Envelope {
      from: NodeId(3),
      to: NodeId(1),
      msg: Msg::CatchUpReply {
        entry_li: Vec::new(),
        snap_slot: Some(Slot(9)),
      },
    });
    let _: EnvelopeAck = RpcClient::new(conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &trigger3,
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .unwrap();
    chunk0_sent.notified().await;
    allow_finish.notify_one();
    while node.last_snapshot().is_none() {
      sleep(Duration::from_millis(5)).await;
    }
    assert!(opened3.get());
    assert_eq!(node.stats().snap_installed, 1);
    assert_eq!(node.last_snapshot().unwrap().state_byte, expected_payload);

    conn.close().await;
    srv_task.cancel();
    srv3_task.cancel();
    let _ = srv_task.await;
    let _ = srv3_task.await;
    node.shutdown().await;
  });
}

#[hio::test]
async fn rv25_02_async_4mib_snap_spool_nonblocking_timer_and_no_tmp() {
  let dir1 = make_rv25_tmp_dir("n1");
  let dir2 = make_rv25_tmp_dir("n2");
  let dir3 = make_rv25_tmp_dir("n3");
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(15),
    rpc_timeout: Duration::from_millis(400),
    connect_timeout: Duration::from_millis(400),
    reconnect_backoff: Duration::from_millis(20),
    snap_timeout: Duration::from_secs(15),
    snap_chunk_byte: 8 * 1024,
    max_snap_queue_bytes: 32 * 1024,
    max_snap_total_bytes: 8 * 1024 * 1024,
    ..WitnessNetCfg::default()
  };
  let make_node = |id: NodeId, dir: PathBuf| {
    let net = cfg_net.clone();
    async move {
      let log = FsDurableLog::open_current(dir).await.unwrap();
      let c_cfg = ConsensusCfg {
        self_id: id,
        member_li: members.to_vec(),
        retransmit_tick: 2,
        heartbeat_tick: 2,
        max_payload_byte: 64 * 1024,
      };
      let drv = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
      let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
      WitnessNode::<PlatDriver, FsDurableLog>::start(
        drv,
        PlainEndpoint::bind(
          current_net_core(),
          loopback(),
          PlainCfg::new(route)
            .with_mode(PlainMode::Crc32c)
            .with_handshake_timeout(net.connect_timeout),
        )
        .unwrap(),
        PlainEndpoint::bind(
          current_net_core(),
          loopback(),
          PlainCfg::new(route)
            .with_mode(PlainMode::Crc32c)
            .with_handshake_timeout(net.connect_timeout),
        )
        .unwrap(),
        net,
      )
      .unwrap()
    }
  };

  let n1 = make_node(NodeId(1), dir1.clone()).await;
  let n2 = make_node(NodeId(2), dir2.clone()).await;
  let n3 = make_node(NodeId(3), dir3.clone()).await;
  let nodes = [&n1, &n2, &n3];
  for (i, a) in nodes.iter().enumerate() {
    for (j, b) in nodes.iter().enumerate() {
      if i != j {
        a.try_set_peer_addr(b.self_id(), b.local_addr()).unwrap();
      }
    }
  }

  // Isolate node 3 before any commits, then commit slots 0..=2 on majority [1, 2].
  n1.set_peer_blocked(NodeId(3), true);
  n2.set_peer_blocked(NodeId(3), true);
  n3.set_peer_blocked(NodeId(1), true);
  n3.set_peer_blocked(NodeId(2), true);

  for s in 0..=2_u64 {
    n1.propose(format!("rv25-02-{s}").into_bytes())
      .await
      .unwrap();
  }
  while n1.committed_slot() < Some(Slot(2)) || n2.committed_slot() < Some(Slot(2)) {
    sleep(Duration::from_millis(10)).await;
  }

  let payload_4mib: Vec<u8> = (0..(4 * 1024 * 1024))
    .map(|i| ((i * 17 + (i >> 8)) & 0xFF) as u8)
    .collect();
  n1.compact_through(Slot(2), payload_4mib.clone())
    .await
    .unwrap();
  n2.compact_through(Slot(2), payload_4mib.clone())
    .await
    .unwrap();

  let tmp_before: Vec<String> = fs::read_dir(env::temp_dir())
    .unwrap()
    .filter_map(|e| e.ok())
    .filter_map(|e| e.file_name().into_string().ok())
    .filter(|name| name.starts_with("anydb_snap_"))
    .collect();

  // Monitor periodic 5ms timer ticks on core-0 while n3 pulls & installs 4 MiB via async SnapSpool.
  let timer_stop = Rc::new(Cell::new(false));
  let max_gap = Rc::new(Cell::new(Duration::ZERO));
  let tick_cnt = Rc::new(Cell::new(0_u64));
  let t_stop = Rc::clone(&timer_stop);
  let t_gap = Rc::clone(&max_gap);
  let t_cnt = Rc::clone(&tick_cnt);
  let timer_task = spawn_local(async move {
    let mut last = Instant::now();
    while !t_stop.get() {
      sleep(Duration::from_millis(5)).await;
      let now = Instant::now();
      let gap = now.saturating_duration_since(last);
      if gap > t_gap.get() {
        t_gap.set(gap);
      }
      t_cnt.set(t_cnt.get().saturating_add(1));
      last = now;
    }
  });

  n1.set_peer_blocked(NodeId(3), false);
  n2.set_peer_blocked(NodeId(3), false);
  n3.set_peer_blocked(NodeId(1), false);
  n3.set_peer_blocked(NodeId(2), false);

  let deadline = Instant::now() + Duration::from_secs(12);
  while n3.last_snapshot().is_none() {
    assert!(
      Instant::now() < deadline,
      "timed out waiting for 4 MiB snapshot install on n3"
    );
    sleep(Duration::from_millis(10)).await;
  }

  timer_stop.set(true);
  let _ = timer_task.await;

  let installed = n3.last_snapshot().unwrap();
  assert_eq!(installed.through_slot, Slot(2));
  assert_eq!(installed.state_byte.len(), payload_4mib.len());
  assert_eq!(installed.state_byte, payload_4mib);
  assert_eq!(n3.stats().snap_installed, 1);
  assert_eq!(n3.stats().snap_spool_cleanup_err, 0);
  assert_eq!(n3.stats().cur_snap_queue_bytes, 0);
  assert!(n3.stats().peak_snap_queue_bytes <= 32 * 1024);
  assert!(
    tick_cnt.get() >= 3,
    "timer ticks stalled: {}",
    tick_cnt.get()
  );
  assert!(
    max_gap.get() < Duration::from_millis(500),
    "core-0 timer blocked for {:?}",
    max_gap.get()
  );

  // Verify no anydb_snap_* orphan files were created in /tmp and snap_tmp/ under dir3 is clean.
  let tmp_after: Vec<String> = fs::read_dir(env::temp_dir())
    .unwrap()
    .filter_map(|e| e.ok())
    .filter_map(|e| e.file_name().into_string().ok())
    .filter(|name| name.starts_with("anydb_snap_"))
    .collect();
  assert_eq!(tmp_after, tmp_before);
  let snap_tmp_dir = dir3.join("snap_tmp");
  if snap_tmp_dir.exists() {
    let remaining: Vec<_> = fs::read_dir(&snap_tmp_dir)
      .unwrap()
      .filter_map(|e| e.ok())
      .collect();
    assert!(
      remaining.is_empty(),
      "leftover snap_tmp files: {remaining:?}"
    );
  }

  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
  let _ = fs::remove_dir_all(&dir3);
}

struct FaultFsDriver {
  inner: Rc<PlatDriver>,
  fail_read: Rc<Cell<bool>>,
  fail_unlink: Rc<Cell<bool>>,
}

impl IoDriver for FaultFsDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;
  const CAP: Cap = <PlatDriver as IoDriver>::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle()
  }

  fn has_dirty_reclaim(&self) -> bool {
    self.inner.has_dirty_reclaim()
  }

  fn raw_poll_handle(&self) -> Option<usize> {
    self.inner.raw_poll_handle()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl FsDriver for FaultFsDriver {
  type File = <PlatDriver as FsDriver>::File;

  async fn file_open<'a, 'b>(&'a self, path: PathView<'b>, opt: OpenOpt) -> IoResult<Self::File> {
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    if self.fail_read.get() {
      return (Err(IoError::new(ErrorKind::Other)), buf);
    }
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync<'a>(&'a self, file: &'a Self::File, mode: SyncMode) -> IoResult<()> {
    self.inner.file_sync(file, mode).await
  }

  async fn file_set_len<'a>(&'a self, file: &'a Self::File, len: u64) -> IoResult<()> {
    self.inner.file_set_len(file, len).await
  }

  async fn file_alloc<'a>(&'a self, file: &'a Self::File, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_alloc(file, off, len).await
  }

  async fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> IoResult<()> {
    self.inner.file_advise(file, off, len, mode).await
  }

  async fn file_stat<'a>(&'a self, file: &'a Self::File) -> IoResult<FileStat> {
    self.inner.file_stat(file).await
  }

  async fn file_close(&self, file: Self::File) -> IoResult<()> {
    self.inner.file_close(file).await
  }

  fn file_drop(&self, file: Self::File) {
    self.inner.file_drop(file)
  }

  async fn fs_stat<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<FileStat> {
    self.inner.fs_stat(path).await
  }

  async fn fs_mkdir<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    self.inner.fs_mkdir(path).await
  }

  async fn fs_mkdir_all<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    self.inner.fs_mkdir_all(path).await
  }

  async fn fs_unlink<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    if self.fail_unlink.get() {
      return Err(IoError::new(ErrorKind::PermissionDenied));
    }
    self.inner.fs_unlink(path).await
  }

  async fn fs_rmdir<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    self.inner.fs_rmdir(path).await
  }

  async fn fs_rename<'a, 'b, 'c>(&'a self, src: PathView<'b>, dst: PathView<'c>) -> IoResult<()> {
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir<'a, 'b>(&'a self, path: PathView<'b>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

#[hio::test]
async fn rv35_03_spool_preserves_cleanup_errs_on_read_fail_and_propagates_orphan_unlink_err() {
  let dir = make_rv25_tmp_dir("rv35_03_errs");
  let fail_read = Rc::new(Cell::new(false));
  let fail_unlink = Rc::new(Cell::new(false));
  let fault = Rc::new(FaultFsDriver {
    inner: current_driver(),
    fail_read: Rc::clone(&fail_read),
    fail_unlink: Rc::clone(&fail_unlink),
  });

  // 1. Failing read + failing unlink in finish_read must still record cleanup_errs = 1.
  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let spool = log.snap_spool();
  let mut file = spool.create_spool(64).await.unwrap();
  spool
    .write_chunk(&mut file, vec![0x5A_u8; 64])
    .await
    .unwrap();
  fail_read.set(true);
  fail_unlink.set(true);
  let errs = Cell::new(0_u64);
  let res = spool.finish_read(file, &errs).await;
  assert!(
    matches!(res, Err(DriverErr::Io(_))),
    "expected Io error from failing read, got {res:?}"
  );
  assert_eq!(errs.get(), 1, "unlink error must not be lost on read_res?");
  log.close().await.unwrap();

  // 2. Startup cleanup_snap_tmp_dir must propagate unlink failure on orphan files.
  let open_err = HioFsDurableLog::open(Rc::clone(&fault), dir.clone()).await;
  assert!(
    matches!(open_err, Err(DriverErr::Io(_))),
    "expected startup open error when orphan unlink fails"
  );

  fail_read.set(false);
  fail_unlink.set(false);
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rv35_03_spool_filenames_do_not_collide_across_threads() {
  let shared_dir = make_rv25_tmp_dir("rv35_03_threads");
  thread::scope(|s| {
    for payload in [b"t1".as_slice(), b"t2".as_slice()] {
      let dir = shared_dir.clone();
      s.spawn(move || {
        let rt = Runtime::new().unwrap();
        rt.block_on(async move {
          let log = FsDurableLog::open_current(dir).await.unwrap();
          let spool = log.snap_spool();
          let mut f = spool.create_spool(16).await.unwrap();
          spool.write_chunk(&mut f, payload.to_vec()).await.unwrap();
          let errs = Cell::new(0_u64);
          let data = spool.finish_read(f, &errs).await.unwrap();
          assert_eq!(data, payload);
          assert_eq!(errs.get(), 0);
          log.close().await.unwrap();
        });
      });
    }
  });
  let _ = fs::remove_dir_all(&shared_dir);
}
