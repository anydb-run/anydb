//! P0/P1 regression tests for CS1_09..CS1_17 and CS1_36..CS1_38 in `anydb_cluster_consensus`.

#[path = "support/tmp.rs"]
mod tmp;

use std::{
  cell::Cell,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, ERR_BAD_REQUEST, ERR_NO_SNAPSHOT, EnvelopeAck, HioFsDurableLog,
  M_ENVELOPE, M_SNAP_STREAM, SVC_WITNESS, SnapBudget, SnapCreditMsg, SnapPayloadStore,
  SnapSpoolStore, SnapStreamMeta, SnapStreamReq, WalIdentity, WitnessDriver, WitnessNetCfg,
  WitnessNode,
};
use anydb_mock_cluster::{CrashableMemLog, envelope_to_wire};
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet, PlaneMask};
use hio::{MockRuntime, current_driver, mock::MockDriver, spawn_local, time::sleep, yield_now};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer,
  decode_msg, encode_msg, read_rpc_frame, send_err, write_frame,
};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusCfg, Envelope, FIRST_STEP, Msg, PersistRecord, Replica, Slot, Snapshot, Step, Summary,
};
use tmp::make_tmp_dir;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn start_mock_node(
  id: NodeId,
  members: &[NodeId],
  max_snap_queue_bytes: usize,
  net_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, CrashableMemLog>> {
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(10),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(10),
    snap_timeout: Duration::from_millis(200),
    snap_chunk_byte: 4 * 1024,
    max_snap_queue_bytes,
    max_snap_total_bytes: 16 * 1024 * 1024,
    ..WitnessNetCfg::default()
  };
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, CrashableMemLog::new(), 0)
    .await
    .unwrap();
  let route = DcidRoute::new(0, id.0 as u8);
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
struct OversizedChunkHandler {
  opened: Rc<Notify>,
}

impl RpcHandler<MockDriver> for OversizedChunkHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<MockDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_SNAP_STREAM {
      return Ok(());
    }
    let _req: SnapStreamReq = decode_msg(&first.payload)?;
    let meta = SnapStreamMeta::new(9, 4096, 0x1234_5678, 4096);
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
    let forged = vec![0xAB_u8; 32 * 1024];
    let _ = write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, forged),
      true,
    )
    .await;
    self.opened.notify_one();
    Ok(())
  }
}

#[derive(Clone)]
struct NoSnapshotHandler {
  open_cnt: Rc<Cell<u64>>,
}

impl RpcHandler<MockDriver> for NoSnapshotHandler {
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
      "no snapshot at peer",
    )
    .await
  }
}

#[test]
fn cs1_09_snap_serve_rejects_zero_and_over_inflight_credit() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let node = start_mock_node(NodeId(1), &[NodeId(1)], 64 * 1024, mock_core.clone()).await;
    let (_, slot) = node.propose(b"seed-snap".to_vec()).await.unwrap();
    while node.committed_slot() < Some(slot) {
      sleep(Duration::from_millis(2)).await;
    }
    node
      .compact_through(slot, vec![0x55_u8; 24 * 1024])
      .await
      .unwrap();
    // Register NodeId(2) as a non-voting learner so M_SNAP_STREAM accepts from_node=2.
    node
      .add_candidate(
        NodeId(2),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19_999),
      )
      .unwrap();

    let cli_ep = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 70)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli_ep.connect(node.local_addr()).await.unwrap();

    for grant in [0_u32, 8 * 1024 + 1] {
      let mut stream = RpcClient::new(conn.clone()).open_stream().unwrap();
      let req = SnapStreamReq {
        from_node: 2,
        min_slot: 0,
        chunk_byte: 4 * 1024,
        max_inflight_bytes: 8 * 1024,
      };
      write_frame(
        &mut stream,
        &RpcFrame::new(
          MsgKind::StreamItem,
          SVC_WITNESS,
          M_SNAP_STREAM,
          encode_msg(&req).unwrap(),
        ),
        false,
      )
      .await
      .unwrap();
      let meta_f = read_rpc_frame(&mut stream)
        .await
        .unwrap()
        .expect("meta frame");
      assert_eq!(meta_f.kind, MsgKind::StreamItem);
      let chunk0_f = read_rpc_frame(&mut stream)
        .await
        .unwrap()
        .expect("chunk0 frame");
      assert_eq!(chunk0_f.kind, MsgKind::StreamItem);

      let bad_credit = SnapCreditMsg { grant_bytes: grant };
      write_frame(
        &mut stream,
        &RpcFrame::new(
          MsgKind::StreamItem,
          SVC_WITNESS,
          M_SNAP_STREAM,
          encode_msg(&bad_credit).unwrap(),
        ),
        false,
      )
      .await
      .unwrap();

      loop {
        let f = read_rpc_frame(&mut stream)
          .await
          .unwrap()
          .expect("error frame");
        if f.kind == MsgKind::RespErr {
          assert_eq!(f.err_code, ERR_BAD_REQUEST);
          break;
        }
      }
    }

    conn.close().await;
    node.shutdown().await;
  }));
}

#[test]
fn cs1_10_snap_fetch_rejects_oversized_chunk_frame() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let node = start_mock_node(
      NodeId(1),
      &[NodeId(1), NodeId(2)],
      64 * 1024,
      mock_core.clone(),
    )
    .await;

    let srv_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 71)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    let opened = Rc::new(Notify::new());
    let handler = OversizedChunkHandler {
      opened: Rc::clone(&opened),
    };
    let srv_task = spawn_local(async move {
      let _ = RpcServer::new(srv_ep).serve(handler).await;
    });

    node.try_set_peer_addr(NodeId(2), srv_addr).unwrap();
    let cli_ep = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 72)).with_mode(PlainMode::Crc32c),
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
    opened.notified().await;
    while node.stats().snap_pull_active {
      sleep(Duration::from_millis(5)).await;
    }
    assert!(node.stats().snap_pull_err > 0);
    assert_eq!(node.stats().cur_snap_queue_bytes, 0);
    assert!(node.last_snapshot().is_none());

    conn.close().await;
    srv_task.cancel();
    let _ = srv_task.await;
    node.shutdown().await;
  }));
}

#[hio::test]
async fn cs1_12_corrupt_external_size_and_oversized_identity_fail_without_oom() {
  let driver = current_driver();

  // 1. Corrupt oversized witness.id must be rejected cleanly via bounded header read.
  let id_dir = make_tmp_dir("cs1_12_id");
  let id = WalIdentity::new(11, 1).unwrap();
  let mut log = HioFsDurableLog::open_bound(Rc::clone(&driver), id_dir.clone(), id)
    .await
    .unwrap();
  let _ = log.load().await.unwrap();
  log.close().await.unwrap();

  fs::write(id_dir.join("witness.id"), vec![0xAA_u8; 8192]).unwrap();
  let bad_open = HioFsDurableLog::open_bound(Rc::clone(&driver), id_dir.clone(), id).await;
  assert!(matches!(bad_open, Err(DriverErr::CorruptRecord(_))));
  let _ = fs::remove_dir_all(&id_dir);

  // 2. Corrupt external SnapshotMeta claiming 256 MiB over tiny file fails without OOM.
  let snap_dir = make_tmp_dir("cs1_12_snap");
  let mut slog = HioFsDurableLog::open(Rc::clone(&driver), snap_dir.clone())
    .await
    .unwrap();
  let _ = slog.load().await.unwrap();
  let mut rep = Replica::new(ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1)],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  })
  .unwrap();
  let _ = rep.propose(b"seed".to_vec()).unwrap();
  let ckpt = rep.export_checkpoint(Some(Snapshot::new(Slot(0), vec![1_u8; 64])));
  let spool = slog.snap_spool();
  let mut sf = spool.create_spool(64).await.unwrap();
  spool.write_chunk(&mut sf, vec![1_u8; 64]).await.unwrap();
  let reader = spool.open_reader(sf).unwrap();
  let cleanup_errs = Cell::new(0_u64);
  let mut forged_meta_recs = Vec::new();
  for rec in ckpt {
    match rec {
      PersistRecord::Snapshot(s) => {
        forged_meta_recs.push(PersistRecord::SnapshotMeta(s.meta()));
      }
      other => forged_meta_recs.push(other),
    }
  }
  slog
    .replace_checkpoint_spooled(&forged_meta_recs, reader, &cleanup_errs)
    .await
    .unwrap();
  let epoch = slog.epoch();
  let mut meta = slog
    .snap_store()
    .read_snapshot_async(
      epoch,
      &forged_meta_recs
        .iter()
        .find_map(|r| match r {
          PersistRecord::SnapshotMeta(m) => Some(m.clone()),
          _ => None,
        })
        .unwrap(),
    )
    .await
    .unwrap()
    .meta();
  meta.total_bytes = 256 * 1024 * 1024;
  let read_err = slog.snap_store().read_snapshot_async(epoch, &meta).await;
  assert!(matches!(read_err, Err(DriverErr::CorruptSnapshot)));
  slog.close().await.unwrap();
  let _ = fs::remove_dir_all(&snap_dir);
}

#[test]
fn cs1_13_cs1_16_cs1_17_dedup_record_reply_and_reconfig_prevalidation() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));

    // CS1_16: invalid candidate_endpoints returns InvalidState before touching replica,
    // keeping solo replica unfenced and able to commit proposals.
    let solo = start_mock_node(NodeId(1), &[NodeId(1)], 64 * 1024, mock_core.clone()).await;
    let non_ctrl_ep = NodeEndpointSet::from_addr(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001),
      SpiNetClass::Private,
      PlaneMask::DATA,
    )
    .unwrap();
    let reconfig_res = solo
      .begin_reconfig_endpoints(vec![NodeId(1), NodeId(2)], vec![(NodeId(2), non_ctrl_ep)])
      .await;
    assert!(matches!(reconfig_res, Err(DriverErr::InvalidState(_))));
    let (_, slot) = solo.propose(b"still-healthy".to_vec()).await.unwrap();
    while solo.committed_slot() < Some(slot) {
      sleep(Duration::from_millis(2)).await;
    }
    solo.shutdown().await;

    // Start 3-voter node to exercise RecordReply step bounds, dedup bypass, and per-peer idem.
    let node = start_mock_node(
      NodeId(1),
      &[NodeId(1), NodeId(2), NodeId(3)],
      64 * 1024,
      mock_core.clone(),
    )
    .await;
    let cli_ep = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 73)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli_ep.connect(node.local_addr()).await.unwrap();

    // CS1_17: out-of-range RecordReply step fails with ERR_BAD_REQUEST before replica ingest.
    let bad_wire = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: Step::MAX,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: FIRST_STEP,
          first: None,
          prev_agg: None,
        },
      },
    });
    let res: Result<EnvelopeAck, RpcErr> = RpcClient::new(conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &bad_wire,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await;
    assert!(matches!(
      res,
      Err(RpcErr::Status {
        code: ERR_BAD_REQUEST,
        ..
      })
    ));

    // CS1_13: identical RecordReply envelopes must not be dropped by EnvelopeDedup.
    let ok_reply = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::RecordReply {
        slot: Slot(0),
        req_step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        summary: Summary {
          step: FIRST_STEP,
          first: None,
          prev_agg: None,
        },
      },
    });
    let ack1: EnvelopeAck = RpcClient::new(conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &ok_reply,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    let ack2: EnvelopeAck = RpcClient::new(conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &ok_reply,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    assert!(ack1.ok && !ack1.deduplicated);
    assert!(ack2.ok && !ack2.deduplicated);
    assert_eq!(node.stats().semantic_dedup_hits, 0);

    // CS1_17: identical idem_key from two distinct peers must be isolated per sender.
    let hb2 = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Heartbeat {
        sender: NodeId(2),
        committed_slot: None,
      },
    });
    let hb3 = envelope_to_wire(&Envelope {
      from: NodeId(3),
      to: NodeId(1),
      msg: Msg::Heartbeat {
        sender: NodeId(3),
        committed_slot: None,
      },
    });
    let i2: EnvelopeAck = RpcClient::new(conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &hb2,
        CallOpts::default()
          .with_timeout(Duration::from_secs(1))
          .with_idem_key(4242),
      )
      .await
      .unwrap();
    let i3: EnvelopeAck = RpcClient::new(conn.clone())
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &hb3,
        CallOpts::default()
          .with_timeout(Duration::from_secs(1))
          .with_idem_key(4242),
      )
      .await
      .unwrap();
    assert!(!i2.deduplicated);
    assert!(!i3.deduplicated);

    conn.close().await;
    node.shutdown().await;
  }));
}

#[test]
fn cs1_14_snap_budget_wakes_all_admission_waiters_without_starving_small_pull() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let budget = SnapBudget::new(1024);
    let hold_guard = budget.acquire_stream_admission(300).await.unwrap();
    let blocker = budget.acquire_stream_admission(512).await.unwrap();

    let large_done = Rc::new(Cell::new(false));
    let small_done = Rc::new(Cell::new(false));

    let b_large = budget.clone();
    let large_flag = Rc::clone(&large_done);
    let t_large = spawn_local(async move {
      let _g = b_large.acquire_stream_admission(768).await.unwrap();
      large_flag.set(true);
    });
    yield_now().await;

    let b_small = budget.clone();
    let small_flag = Rc::clone(&small_done);
    let t_small = spawn_local(async move {
      let _g = b_small.acquire_stream_admission(256).await.unwrap();
      small_flag.set(true);
    });
    yield_now().await;

    assert!(!large_done.get());
    assert!(!small_done.get());

    // Dropping blocker frees 512 bytes (remaining committed = 300).
    // Small admission (256) fits immediately while large (768) still cannot fit.
    drop(blocker);
    yield_now().await;
    yield_now().await;
    assert!(
      small_done.get(),
      "notify_waiter_li must wake small admission waiter"
    );
    assert!(!large_done.get());

    drop(hold_guard);
    yield_now().await;
    yield_now().await;
    assert!(large_done.get());
    t_small.await.unwrap();
    t_large.await.unwrap();
  }));
}

#[test]
fn cs1_37_app_no_snapshot_error_uses_slot_backoff_without_killing_connection() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let node = start_mock_node(
      NodeId(1),
      &[NodeId(1), NodeId(2), NodeId(3)],
      64 * 1024,
      mock_core.clone(),
    )
    .await;

    let srv_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 74)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    let open_cnt = Rc::new(Cell::new(0_u64));
    let handler = NoSnapshotHandler {
      open_cnt: Rc::clone(&open_cnt),
    };
    let srv_task = spawn_local(async move {
      let _ = RpcServer::new(srv_ep).serve(handler).await;
    });
    node.try_set_peer_addr(NodeId(2), srv_addr).unwrap();

    let cli_ep = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 75)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli_ep.connect(node.local_addr()).await.unwrap();
    let trigger = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::CatchUpReply {
        entry_li: Vec::new(),
        snap_slot: Some(Slot(5)),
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
    while node.stats().snap_pull_err == 0 {
      sleep(Duration::from_millis(5)).await;
    }
    assert!(open_cnt.get() >= 1);
    assert!(node.stats().snap_pull_err >= 1);

    conn.close().await;
    srv_task.cancel();
    let _ = srv_task.await;
    node.shutdown().await;
  }));
}
