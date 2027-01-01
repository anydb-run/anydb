//! Regression tests covering `R2L4_04`, `R2L4_05`, and `R2L4_07` in `anydb_cluster_consensus`.

use core::cell::Cell;
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DriverResult, DurableLog, ERR_BAD_REQUEST, EnvelopeAck, M_ENVELOPE, M_SNAP_STREAM,
  SVC_WITNESS, SnapBudget, SnapChunkMsg, SnapSpoolReader, SnapSpoolStore, SnapStreamMeta,
  SnapStreamReq, WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_mock_cluster::{CrashableMemLog, MemSnapStore, envelope_to_wire};
use hio::{
  MockRuntime,
  mock::MockDriver,
  spawn_local,
  time::{sleep, timeout},
  yield_now,
};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallOpts, MsgKind, RpcClient, RpcErr, RpcFrame, RpcResult, decode_msg, encode_msg, read_frame,
  write_frame,
};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusCfg, Envelope, FIRST_STEP, MAX_STEP, Msg, PersistRecord, Proposal, Slot, Snapshot,
  ValueKey,
};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn start_mock_witness_with_log<L: DurableLog + 'static>(
  id: NodeId,
  members: &[NodeId],
  log: L,
  cfg_net: WitnessNetCfg,
  net_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, L>> {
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

fn mock_net_cfg(max_snap_queue_bytes: usize, snap_timeout: Duration) -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(15),
    rpc_timeout: Duration::from_millis(300),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(20),
    snap_timeout,
    snap_chunk_byte: 8 * 1024,
    max_snap_queue_bytes,
    max_snap_total_bytes: 16 * 1024 * 1024,
    ..WitnessNetCfg::default()
  }
}

async fn seed_decided_slots(
  node: &WitnessNode<MockDriver, CrashableMemLog>,
  from: NodeId,
  to: NodeId,
  through_slot: u64,
  core: &NetCore<MockDriver>,
  dcid_tag: u8,
) {
  let cli_ep = PlainEndpoint::bind(
    core.clone(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, dcid_tag)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(node.local_addr()).await.unwrap();
  let cli = RpcClient::new(conn.clone());
  for s in 0..=through_slot {
    let decided = envelope_to_wire(&Envelope {
      from,
      to,
      msg: Msg::Decided {
        slot: Slot(s),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: from,
            incarnation: 0,
            seq: s + 1,
          },
          payload: format!("seed-{s}").into_bytes(),
        },
      },
    });
    let ack: EnvelopeAck = cli
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &decided,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    assert!(ack.ok);
  }
  conn.close().await;
  while node.committed_slot() < Some(Slot(through_slot)) {
    sleep(Duration::from_millis(2)).await;
  }
}

#[test]
fn r2l4_04_waiting_admission_cancel_wakes_blocked_chunk_within_10ms() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let budget = SnapBudget::new(100);
    // Hold 30 bytes via stream A admission so a 80-byte admission B must queue.
    let _admission_a = budget.acquire_stream_admission(30).await.unwrap();

    let b = budget.clone();
    let stream_b = spawn_local(async move { b.acquire_stream_admission(80).await });
    yield_now().await;

    // Chunk C (50B) fits under 100B (in_use=0), so it blocks strictly on `waiting_admissions > 0`.
    let c = budget.clone();
    let chunk_c = spawn_local(async move { c.acquire(50).await });
    yield_now().await;

    // Cancel stream B without releasing admission A; chunk C must wake promptly on waiting=0.
    let started = Instant::now();
    stream_b.cancel();
    let _ = stream_b.await;

    let guard_c = chunk_c.await.unwrap().unwrap();
    assert!(
      started.elapsed() < Duration::from_millis(10),
      "chunk acquire took {:?} after waiting admission cancel",
      started.elapsed()
    );
    assert_eq!(budget.in_use(), 50);
    drop(guard_c);
    assert_eq!(budget.in_use(), 0);
  }));
}

#[test]
fn r2l4_04_bidirectional_full_window_snapshots_complete_without_deadlock() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let max_bytes = 32 * 1024;
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let cfg = mock_net_cfg(max_bytes, Duration::from_millis(600));

    let n1 = start_mock_witness_with_log(
      NodeId(1),
      &members,
      CrashableMemLog::new(),
      cfg.clone(),
      core.clone(),
    )
    .await;
    let n2 = start_mock_witness_with_log(
      NodeId(2),
      &members,
      CrashableMemLog::new(),
      cfg,
      core.clone(),
    )
    .await;

    seed_decided_slots(&n1, NodeId(2), NodeId(1), 0, &core, 41).await;
    seed_decided_slots(&n2, NodeId(1), NodeId(2), 5, &core, 42).await;

    // Pin 16 KiB in node 1's outbound send budget via a slow credit-stalled peer 3.
    let snap1_bytes = vec![0xA1_u8; 24 * 1024];
    n1.compact_through(Slot(0), snap1_bytes).await.unwrap();
    let snap2_v5 = vec![0xC3_u8; 24 * 1024];
    n2.compact_through(Slot(5), snap2_v5.clone()).await.unwrap();

    let slow_ep = PlainEndpoint::bind(
      core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 43)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let slow_conn = slow_ep.connect(n1.local_addr()).await.unwrap();
    let mut slow_stream = RpcClient::new(slow_conn.clone()).open_stream().unwrap();
    let slow_req = SnapStreamReq {
      from_node: 3,
      min_slot: 0,
      chunk_byte: 8 * 1024,
      max_inflight_bytes: 16 * 1024,
    };
    write_frame(
      &mut slow_stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&slow_req).unwrap(),
      )
      .with_timeout_ms(Some(2_000)),
      false,
    )
    .await
    .unwrap();
    let _meta = read_frame(&mut slow_stream).await.unwrap();
    let _chunk0 = read_frame(&mut slow_stream).await.unwrap();
    let _chunk1 = read_frame(&mut slow_stream).await.unwrap();
    while n1.stats().cur_snap_queue_bytes < 16 * 1024 {
      sleep(Duration::from_millis(2)).await;
    }

    // Pin 16 KiB in node 2's outbound send budget as well so both nodes actively exceed
    // single-direction max_bytes across concurrent outbound send and inbound receive.
    let n2_pull_ep = PlainEndpoint::bind(
      core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 45)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let n2_pull_conn = n2_pull_ep.connect(n2.local_addr()).await.unwrap();
    let mut n2_out_stream = RpcClient::new(n2_pull_conn.clone()).open_stream().unwrap();
    let n2_out_req = SnapStreamReq {
      from_node: 3,
      min_slot: 5,
      chunk_byte: 8 * 1024,
      max_inflight_bytes: 16 * 1024,
    };
    write_frame(
      &mut n2_out_stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&n2_out_req).unwrap(),
      )
      .with_timeout_ms(Some(2_000)),
      false,
    )
    .await
    .unwrap();
    let _m2 = read_frame(&mut n2_out_stream).await.unwrap();
    let _c2_0 = read_frame(&mut n2_out_stream).await.unwrap();
    let _c2_1 = read_frame(&mut n2_out_stream).await.unwrap();
    while n2.stats().cur_snap_queue_bytes < 16 * 1024 {
      sleep(Duration::from_millis(2)).await;
    }

    // Wire n1 <-> n2 and trigger n1 pulling Slot(5) (24 KiB) from n2 while both outbound
    // send budgets actively hold 16 KiB each (16 + 24 = 40 KiB > 32 KiB max_bytes).
    n1.try_set_peer_addr(NodeId(2), n2.local_addr()).unwrap();
    n2.try_set_peer_addr(NodeId(1), n1.local_addr()).unwrap();
    let trig_ep = PlainEndpoint::bind(
      core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 44)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let trig_conn = trig_ep.connect(n1.local_addr()).await.unwrap();
    let pull_trigger = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::CatchUpReply {
        entry_li: Vec::new(),
        snap_slot: Some(Slot(5)),
      },
    });
    let n2_cli = RpcClient::new(trig_conn.clone());
    let started = Instant::now();
    let _: EnvelopeAck = n2_cli
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &pull_trigger,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    let dl = Instant::now() + Duration::from_millis(400);
    while n1.stats().snap_installed == 0 {
      assert!(
        Instant::now() < dl,
        "inbound pull stalled behind outbound send budget: stats={:?}",
        n1.stats()
      );
      sleep(Duration::from_millis(5)).await;
    }
    assert!(started.elapsed() < Duration::from_millis(400));
    assert_eq!(n1.last_snapshot().unwrap().through_slot, Slot(5));
    assert_eq!(n1.last_snapshot().unwrap().state_byte, snap2_v5);

    drop(n2_out_stream);
    drop(slow_stream);
    n2_pull_conn.close().await;
    slow_conn.close().await;
    trig_conn.close().await;
    sleep(Duration::from_millis(20)).await;
    assert_eq!(n1.stats().cur_snap_queue_bytes, 0);
    assert!(n1.stats().peak_snap_queue_bytes <= max_bytes);
    assert_eq!(n2.stats().cur_snap_queue_bytes, 0);
    assert!(n2.stats().peak_snap_queue_bytes <= max_bytes);

    n1.shutdown().await;
    n2.shutdown().await;
  }));
}

#[derive(Clone, Default)]
struct FailCreateSpoolStore;

struct EmptySpoolReader;

impl SnapSpoolReader for EmptySpoolReader {
  async fn next_chunk(&mut self) -> DriverResult<&[u8]> {
    Ok(&[])
  }

  async fn finish(self, _errs: &Cell<u64>) -> DriverResult<()> {
    Ok(())
  }
}

impl SnapSpoolStore for FailCreateSpoolStore {
  type File = ();
  type Reader = EmptySpoolReader;

  async fn create_spool(&self, _total_hint: usize) -> DriverResult<Self::File> {
    Err(DriverErr::Io("injected spool create failure".into()))
  }

  async fn write_chunk(&self, _file: &mut Self::File, _chunk: Vec<u8>) -> DriverResult<()> {
    Ok(())
  }

  fn open_reader(&self, _file: Self::File) -> DriverResult<Self::Reader> {
    Ok(EmptySpoolReader)
  }

  async fn cleanup_file(&self, _file: Self::File, _errs: &Cell<u64>) {}

  async fn drain_pending_unlinks(&self, _errs: &Cell<u64>) {}
}

#[derive(Clone)]
struct FailCreateSpoolLog(CrashableMemLog);

impl DurableLog for FailCreateSpoolLog {
  type Spool = FailCreateSpoolStore;
  type SnapStore = MemSnapStore;

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    self.0.load().await
  }

  async fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    self.0.append_batch(records).await
  }

  async fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    self.0.replace_checkpoint(records).await
  }

  async fn replace_checkpoint_spooled(
    &mut self,
    _records: &[PersistRecord],
    _reader: <Self::Spool as SnapSpoolStore>::Reader,
    _cleanup_errs: &Cell<u64>,
  ) -> DriverResult<()> {
    Ok(())
  }

  fn snap_spool(&self) -> Self::Spool {
    FailCreateSpoolStore
  }

  fn snap_store(&self) -> Self::SnapStore {
    self.0.snap_store()
  }

  fn epoch(&self) -> u64 {
    self.0.epoch()
  }

  fn identity(&self) -> anydb_cluster_consensus::WalIdentity {
    self.0.identity()
  }
}

#[derive(Clone)]
struct CancelWatchSnapHandler {
  stall_body: bool,
  saw_cancel: Rc<Notify>,
  canceled_flag: Rc<Cell<bool>>,
}

impl CancelWatchSnapHandler {
  async fn handle_bidi(
    &self,
    first: RpcFrame,
    mut stream: PlainStream<MockDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_SNAP_STREAM {
      return Ok(());
    }
    let _req: SnapStreamReq = decode_msg(&first.payload)?;
    let total = if self.stall_body {
      16 * 1024
    } else {
      48 * 1024
    };
    let payload = vec![0x5Au8; total];
    let snap = Snapshot::new(Slot(9), payload.clone());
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

    if !self.stall_body {
      let chunk0 = encode_msg(&SnapChunkMsg {
        seq: 0,
        offset: 0,
        data: payload[..8 * 1024].to_vec(),
      })?;
      write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, chunk0),
        false,
      )
      .await?;
    }

    if let Ok(Some(f)) = read_frame(&mut stream).await
      && matches!(f.kind, MsgKind::Cancel)
    {
      self.canceled_flag.set(true);
      self.saw_cancel.notify_one();
    }
    Ok(())
  }
}

#[test]
fn r2l4_04_fetch_snap_stream_sends_cancel_on_read_timeout_and_create_spool_failure() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let cfg = mock_net_cfg(32 * 1024, Duration::from_millis(80));
    let log = FailCreateSpoolLog(CrashableMemLog::new());
    let node = start_mock_witness_with_log(NodeId(1), &members, log, cfg, core.clone()).await;

    for (peer_id, tag, stall_body) in [(NodeId(2), 51_u8, false), (NodeId(3), 52_u8, true)] {
      let saw_cancel = Rc::new(Notify::new());
      let canceled_flag = Rc::new(Cell::new(false));
      let srv_ep = PlainEndpoint::bind(
        core.clone(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, tag)).with_mode(PlainMode::Crc32c),
      )
      .unwrap();
      let srv_addr = srv_ep.local_addr().unwrap();
      let handler = CancelWatchSnapHandler {
        stall_body,
        saw_cancel: Rc::clone(&saw_cancel),
        canceled_flag: Rc::clone(&canceled_flag),
      };
      let srv_task = spawn_local(async move {
        while let Ok(conn) = srv_ep.accept().await {
          let h = handler.clone();
          spawn_local(async move {
            while let Ok(mut stream) = conn.accept_bidi().await {
              let hs = h.clone();
              spawn_local(async move {
                if let Ok(Some(first)) = read_frame(&mut stream).await {
                  let _ = hs.handle_bidi(first, stream).await;
                }
              });
            }
          });
        }
      });
      node.try_set_peer_addr(peer_id, srv_addr).unwrap();

      let cli_ep = PlainEndpoint::bind(
        core.clone(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, tag + 10)).with_mode(PlainMode::Crc32c),
      )
      .unwrap();
      let conn = cli_ep.connect(node.local_addr()).await.unwrap();
      let trigger = envelope_to_wire(&Envelope {
        from: peer_id,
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
          CallOpts::default().with_timeout(Duration::from_secs(1)),
        )
        .await
        .unwrap();

      timeout(Duration::from_secs(1), saw_cancel.notified())
        .await
        .expect("server must receive Cancel frame on failure");
      assert!(canceled_flag.get());
      while node.stats().snap_pull_active {
        sleep(Duration::from_millis(2)).await;
      }
      assert_eq!(node.stats().cur_snap_queue_bytes, 0);
      conn.close().await;
      srv_task.cancel();
      let _ = srv_task.await;
    }

    node.shutdown().await;
  }));
}

#[test]
fn r2l4_05_validate_envelope_rejects_step_below_first_step() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let node = start_mock_witness_with_log(
      NodeId(1),
      &members,
      CrashableMemLog::new(),
      mock_net_cfg(32 * 1024, Duration::from_secs(1)),
      core.clone(),
    )
    .await;

    let ep = PlainEndpoint::bind(
      core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 61)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = ep.connect(node.local_addr()).await.unwrap();
    let cli = RpcClient::new(conn.clone());

    for bad_step in [0_u32, FIRST_STEP - 1, MAX_STEP + 1] {
      let wire = envelope_to_wire(&Envelope {
        from: NodeId(2),
        to: NodeId(1),
        msg: Msg::RecordReq {
          slot: Slot(0),
          step: bad_step,
          cfg_epoch: 1,
          req_incarnation: 1,
          proposal: Proposal {
            priority: 1,
            key: ValueKey {
              origin: NodeId(2),
              incarnation: 0,
              seq: 1,
            },
            payload: b"bad-step".to_vec(),
          },
        },
      });
      let res: Result<EnvelopeAck, RpcErr> = cli
        .unary_with_opts(
          SVC_WITNESS,
          M_ENVELOPE,
          &wire,
          CallOpts::default().with_timeout(Duration::from_secs(1)),
        )
        .await;
      assert!(
        matches!(
          res,
          Err(RpcErr::Status {
            code: ERR_BAD_REQUEST,
            ..
          })
        ),
        "bad_step={bad_step} must fail with ERR_BAD_REQUEST, got {res:?}"
      );
    }
    assert_eq!(node.stats().recv_envelopes, 0);

    conn.close().await;
    node.shutdown().await;
  }));
}

#[test]
fn r2l4_07_non_fencing_deliver_failure_does_not_poison_semantic_dedup() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let log = CrashableMemLog::new();
    let mut cfg = mock_net_cfg(32 * 1024, Duration::from_secs(1));
    cfg.max_pending_persist_batches = 1;
    let node =
      start_mock_witness_with_log(NodeId(1), &members, log.clone(), cfg, core.clone()).await;
    node.set_peer_blocked(NodeId(3), true);

    let ep = PlainEndpoint::bind(
      core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 71)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = ep.connect(node.local_addr()).await.unwrap();
    let cli = RpcClient::new(conn.clone());

    log.pause_persist();
    let slot0_wire = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: NodeId(2),
            incarnation: 0,
            seq: 1,
          },
          payload: b"hold".to_vec(),
        },
      },
    });
    let cli_hold = cli.clone();
    let hold_task = spawn_local(async move {
      cli_hold
        .unary_with_opts::<_, EnvelopeAck>(
          SVC_WITNESS,
          M_ENVELOPE,
          &slot0_wire,
          CallOpts::default().with_timeout(Duration::from_secs(2)),
        )
        .await
    });
    log.wait_persist_paused().await;

    // Second request times out waiting on saturated persist_sem (non-fencing failure).
    let slot1_wire = envelope_to_wire(&Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: NodeId(2),
            incarnation: 0,
            seq: 2,
          },
          payload: b"retry-after-cancel".to_vec(),
        },
      },
    });
    let fail_res: Result<EnvelopeAck, RpcErr> = cli
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &slot1_wire,
        CallOpts::default().with_timeout(Duration::from_millis(20)),
      )
      .await;
    assert!(matches!(fail_res, Err(RpcErr::Timeout)));
    assert!(!node.is_fenced());
    assert_eq!(node.stats().semantic_dedup_hits, 0);

    // Allow the server's per-call 20ms deadline timer to expire before releasing `slot0`.
    sleep(Duration::from_millis(10)).await;
    log.resume_persist();
    assert!(hold_task.await.unwrap().unwrap().ok);

    // Retry identical Msg::Decided; must execute freshly rather than hitting poisoned dedup.
    let retry_ack: EnvelopeAck = cli
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &slot1_wire,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    assert!(retry_ack.ok && !retry_ack.deduplicated);
    assert_eq!(node.stats().semantic_dedup_hits, 0);

    // Subsequent duplicate after confirmed persistence DOES hit semantic dedup cleanly.
    let dup_ack: EnvelopeAck = cli
      .unary_with_opts(
        SVC_WITNESS,
        M_ENVELOPE,
        &slot1_wire,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    assert!(dup_ack.ok && dup_ack.deduplicated);
    assert_eq!(node.stats().semantic_dedup_hits, 1);

    conn.close().await;
    node.shutdown().await;
  }));
}
