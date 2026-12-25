//! Integration tests for `RV5_02` and `RV25_02`: strict receiver-side `SnapBudget`
//! accounting, zero-overshoot on forged metadata, and snapshot pull backoff observability.

use core::cell::Cell;
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{
  CrashableMemLog, ERR_NO_SNAPSHOT, EnvelopeAck, M_ENVELOPE, M_SNAP_STREAM, SVC_WITNESS,
  SnapChunkMsg, SnapEndMsg, SnapStreamMeta, SnapStreamReq, WitnessDriver, WitnessNetCfg,
  WitnessNode, envelope_to_wire,
};
use hio::{MockRuntime, mock::MockDriver, spawn_local, time::sleep};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, read_frame, send_err, write_frame,
};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Envelope, Msg, Slot, Snapshot};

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
      let meta = SnapStreamMeta::new(9, 16 * 1024 * 1024, 0x1234_5678, 8 * 1024);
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
    let meta = SnapStreamMeta::new(9, snap.state_byte.len() as u64, snap.crc32, 8 * 1024);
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
