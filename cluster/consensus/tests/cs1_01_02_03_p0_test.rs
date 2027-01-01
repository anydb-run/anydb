//! P0 regression tests for CS1_01, CS1_02, and CS1_03 in `anydb_cluster_consensus`.

use std::{
  cell::Cell,
  env, fs,
  iter::repeat_n,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  DriverErr, DriverResult, DurableLog, ERR_WITNESS_INTERNAL, EnvelopeAck, FrameSpec, FsDurableLog,
  M_ENVELOPE, SVC_WITNESS, SnapSpoolStore, WalIdentity, WitnessDriver, WitnessNetCfg, WitnessNode,
  decode_wal_stream_with, encode_wal_frame,
};
use anydb_mock_cluster::{CrashableMemLog, MemSnapSpoolStore, envelope_to_wire};
use anydb_spi_cluster::{ConsensusEvent, DropReason as SpiDropReason};
use hio::{
  MockRuntime,
  mock::MockDriver,
  spawn_local,
  time::{Deadline, sleep, timeout},
  yield_now,
};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallOpts, RpcClient, RpcErr};
use hio_sync::AbortSource;
use memento_hash::NodeId;
use quepaxa_io::{
  ConfigCmd, ConsensusCfg, ConsensusErr, Envelope, LEADER_PRIORITY, Msg, PersistRecord, Proposal,
  Slot, ValueKey,
};

#[derive(Clone)]
struct CountingLog {
  inner: CrashableMemLog,
  append_calls: Rc<Cell<usize>>,
}

impl CountingLog {
  fn new() -> Self {
    Self {
      inner: CrashableMemLog::new(),
      append_calls: Rc::new(Cell::new(0)),
    }
  }
}

impl DurableLog for CountingLog {
  type Spool = MemSnapSpoolStore;
  type SnapStore = <CrashableMemLog as DurableLog>::SnapStore;

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    self.inner.load().await
  }

  async fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    self
      .append_calls
      .set(self.append_calls.get().saturating_add(1));
    self.inner.append_batch(records).await
  }

  async fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    self.inner.replace_checkpoint(records).await
  }

  async fn replace_checkpoint_spooled(
    &mut self,
    records: &[PersistRecord],
    reader: <Self::Spool as SnapSpoolStore>::Reader,
    cleanup_errs: &Cell<u64>,
  ) -> DriverResult<()> {
    self
      .inner
      .replace_checkpoint_spooled(records, reader, cleanup_errs)
      .await
  }

  fn snap_spool(&self) -> Self::Spool {
    self.inner.snap_spool()
  }

  fn snap_store(&self) -> Self::SnapStore {
    self.inner.snap_store()
  }

  fn epoch(&self) -> u64 {
    self.inner.epoch()
  }

  fn identity(&self) -> WalIdentity {
    self.inner.identity()
  }
}

fn make_tmp_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u128, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("cs1_p0_{tag}_{}_{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}

fn encode_frame(
  id: WalIdentity,
  frame_seq: u64,
  parent_crc: u32,
  records: &[PersistRecord],
) -> (Vec<u8>, u32) {
  encode_wal_frame(
    FrameSpec {
      epoch: 0,
      frame_seq,
      parent_crc,
      identity: id,
      is_checkpoint: false,
    },
    records,
  )
  .unwrap()
}

fn write_wal(dir: &Path, bytes: &[u8]) {
  fs::write(dir.join("wal.log"), bytes).unwrap();
}

fn wal_len(dir: &Path) -> u64 {
  fs::metadata(dir.join("wal.log")).unwrap().len()
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(15),
    rpc_timeout: Duration::from_millis(500),
    connect_timeout: Duration::from_millis(500),
    reconnect_backoff: Duration::from_millis(15),
    max_pending_persist_batches: 256,
    ..WitnessNetCfg::default()
  }
}

async fn start_node<L: DurableLog + 'static>(
  id: NodeId,
  members: &[NodeId],
  log: L,
  net_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, L>> {
  let cfg_net = net_cfg();
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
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

async fn send_envelope(
  net_core: NetCore<MockDriver>,
  addr: SocketAddr,
  env: &Envelope,
) -> EnvelopeAck {
  let ep = PlainEndpoint::bind(
    net_core,
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 99))
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(Duration::from_millis(500)),
  )
  .unwrap();
  let conn = ep.connect(addr).await.unwrap();
  let client = RpcClient::new(conn.clone());
  let ack: EnvelopeAck = client
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &envelope_to_wire(env),
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
  conn.close().await;
  ack
}

#[hio::test]
async fn cs1_01_zero_tail_rejects_high_seq_and_nonzero_dirty_tail_without_truncating() {
  let dir = make_tmp_dir("cs1_01");
  let id = WalIdentity::new(101, 1).unwrap();
  let (f0, crc0) = encode_frame(id, 0, 0, &[PersistRecord::Seq { next_seq: 1 }]);
  let (f1, crc1) = encode_frame(id, 1, crc0, &[PersistRecord::Seq { next_seq: 2 }]);
  let (f2, _) = encode_frame(id, 2, crc1, &[PersistRecord::Seq { next_seq: 3 }]);

  // Case 1: 128-byte zero gap followed by higher-seq valid frame f2 (seq=2 > next_seq=1).
  let mut high_seq_bytes = f0.clone();
  high_seq_bytes.extend_from_slice(&[0_u8; 128]);
  high_seq_bytes.extend_from_slice(&f2);
  assert!(matches!(
    decode_wal_stream_with(&high_seq_bytes, 0, id),
    Err(DriverErr::CorruptRecord(_))
  ));
  write_wal(&dir, &high_seq_bytes);
  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
  log.close().await.unwrap();
  assert_eq!(wal_len(&dir), high_seq_bytes.len() as u64);

  // Case 2: 128-byte zero gap followed by seq=1 with mismatched parent_crc.
  let (f1_bad_parent, _) = encode_frame(
    id,
    1,
    crc0 ^ 0x1111_2222,
    &[PersistRecord::Seq { next_seq: 2 }],
  );
  let mut bad_parent_bytes = f0.clone();
  bad_parent_bytes.extend_from_slice(&[0_u8; 128]);
  bad_parent_bytes.extend_from_slice(&f1_bad_parent);
  assert!(matches!(
    decode_wal_stream_with(&bad_parent_bytes, 0, id),
    Err(DriverErr::CorruptRecord(_))
  ));
  write_wal(&dir, &bad_parent_bytes);
  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
  log.close().await.unwrap();
  assert_eq!(wal_len(&dir), bad_parent_bytes.len() as u64);

  // Case 3: zero tail followed by non-zero dirty bytes (<64KiB in-memory and >64KiB on-disk).
  for pad_len in [128_usize, 72 * 1024] {
    let mut dirty = f0.clone();
    dirty.extend(repeat_n(0_u8, pad_len));
    dirty.extend_from_slice(&[0x5A; 32]);
    assert!(matches!(
      decode_wal_stream_with(&dirty, 0, id),
      Err(DriverErr::CorruptRecord(_))
    ));
    write_wal(&dir, &dirty);
    let mut log = FsDurableLog::open_current(dir.clone())
      .await
      .unwrap()
      .with_identity(id);
    assert!(matches!(log.load().await, Err(DriverErr::CorruptRecord(_))));
    log.close().await.unwrap();
    assert_eq!(wal_len(&dir), dirty.len() as u64);
  }

  // Case 4: valid f0 + f1 followed by pure zero tail (>64KiB) truncates cleanly.
  let mut pure_zero = f0.clone();
  pure_zero.extend_from_slice(&f1);
  let valid_len = pure_zero.len() as u64;
  pure_zero.resize(pure_zero.len() + 72 * 1024, 0);
  write_wal(&dir, &pure_zero);
  let mut log = FsDurableLog::open_current(dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  let recs = log.load().await.unwrap();
  assert_eq!(
    recs,
    vec![
      PersistRecord::Seq { next_seq: 1 },
      PersistRecord::Seq { next_seq: 2 }
    ]
  );
  assert_eq!(wal_len(&dir), valid_len);
  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn cs1_02_internal_self_fence_delivers_proposal_dropped_wakes_read_barrier_and_stops_persist() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let clog = CountingLog::new();
    let mem = clog.inner.clone();
    let append_calls = Rc::clone(&clog.append_calls);
    let w1 = start_node(NodeId(1), &members, clog, mock_core.clone()).await;
    let addr1 = w1.local_addr();

    // Decide slot 1 (leaving slot 0 as a gap so next_commit_slot stays 0 and Slot(1)
    // remains eligible for EnvelopeDedup checks) with k_win.
    let k_win = ValueKey {
      origin: NodeId(2),
      incarnation: 1,
      seq: 1,
    };
    let win_env = Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: k_win,
          payload: b"slot-1-win".to_vec(),
        },
      },
    };
    assert!(send_envelope(mock_core.clone(), addr1, &win_env).await.ok);
    let _ = w1.drain_events();

    // Start a live proposal at slot 2 without quorum so it stays in live_proposals.
    let (live_key, slot2) = w1.propose(b"slot-2-live".to_vec()).await.unwrap();
    assert_eq!(slot2, Slot(2));

    // Pause persistence on slot 3 so slot 4 remains queued in persist_queue.
    mem.pause_persist();
    let w1_p2 = Rc::clone(&w1);
    let p2_task = spawn_local(async move { w1_p2.propose(b"slot-3-inflight".to_vec()).await });
    mem.wait_persist_paused().await;

    let w1_p3 = Rc::clone(&w1);
    let p3_task = spawn_local(async move { w1_p3.propose(b"slot-4-queued".to_vec()).await });
    while w1.stats().persist_queue_len < 1 {
      yield_now().await;
    }

    // Register a pending read barrier while isolated.
    let abort = AbortSource::new();
    let tok = abort.token();
    let deadline = Deadline::Instant(Instant::now() + Duration::from_secs(5));
    let w1_rb = Rc::clone(&w1);
    let rb_task = spawn_local(async move { w1_rb.read_barrier(deadline, &tok).await });
    while w1.pending_read_barrier_count() == 0 {
      yield_now().await;
    }

    let appends_before_fence = append_calls.get();

    // Deliver conflicting Decided on slot 1 -> triggers Replica::fence() internally!
    let conflict_env = Envelope {
      from: NodeId(3),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: NodeId(3),
            incarnation: 1,
            seq: 1,
          },
          payload: b"slot-1-conflict".to_vec(),
        },
      },
    };
    let ack = send_envelope(mock_core, addr1, &conflict_env).await;
    assert!(ack.ok);
    assert!(w1.is_fenced());

    // ProposalDropped must NOT be swallowed by push_event's is_fenced() guard.
    let events = w1.drain_events();
    assert!(
      events.iter().any(|ev| matches!(
        ev,
        ConsensusEvent::ProposalDropped {
          key,
          reason: SpiDropReason::Fenced,
          ..
        } if key.origin.0 == live_key.origin.0
          && key.incarnation == live_key.incarnation
          && key.seq == live_key.seq
      )),
      "expected ProposalDropped(Fenced) for live_key, got {events:?}"
    );

    // Read barrier must wake immediately with Fenced without polling until deadline.
    let rb_res = timeout(Duration::from_secs(1), rb_task)
      .await
      .expect("read barrier must wake on internal self-fence")
      .unwrap();
    assert!(matches!(
      rb_res,
      Err(DriverErr::Consensus(ConsensusErr::Fenced))
    ));

    // Queued persist job p3 must fail with Fenced and never reach append_batch.
    mem.resume_persist();
    let _ = p2_task.await.unwrap();
    let p3_res = timeout(Duration::from_secs(1), p3_task)
      .await
      .expect("queued persist job must fail promptly on fence")
      .unwrap();
    assert!(matches!(
      p3_res,
      Err(DriverErr::Consensus(ConsensusErr::Fenced))
    ));
    assert_eq!(
      append_calls.get(),
      appends_before_fence,
      "fenced replica must not pop or append queued persist jobs"
    );

    Rc::try_unwrap(w1).ok().unwrap().shutdown().await;
  }));
}

#[test]
fn cs1_02_batch_step_persisted_self_fence_exits_persist_loop_without_running_later_batch() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let clog = CountingLog::new();
    let mem = clog.inner.clone();
    let append_calls = Rc::clone(&clog.append_calls);
    let w1 = start_node(NodeId(1), &members, clog, mock_core.clone()).await;
    let addr1 = w1.local_addr();

    // Keep two peer RPC connections open before pausing persistence so concurrent
    // Decided deliveries do not block on handshakes or per-connection stream caps.
    let ep_a = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 97))
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(Duration::from_millis(500)),
    )
    .unwrap();
    let ep_b = PlainEndpoint::bind(
      mock_core,
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 98))
        .with_mode(PlainMode::Crc32c)
        .with_handshake_timeout(Duration::from_millis(500)),
    )
    .unwrap();
    let conn_a = ep_a.connect(addr1).await.unwrap();
    let conn_b = ep_b.connect(addr1).await.unwrap();

    // Pause first Append in flight.
    mem.pause_persist();
    let w1_p0 = Rc::clone(&w1);
    let p0_task = spawn_local(async move { w1_p0.propose(b"slot-0-p0".to_vec()).await });
    mem.wait_persist_paused().await;

    // Queue a corrupt ConfigCmd Decided at slot 0 (idx=0 of Batch 2; fails
    // validate_incoming_config_cmd during step_persisted_with) followed by 64 Decided
    // jobs so job #65 stays in Batch 3 inside persist_queue.
    let corrupt_cfg = ConfigCmd::Joint {
      cfg_epoch: 9,
      old_li: vec![NodeId(1), NodeId(2), NodeId(3)],
      new_li: vec![NodeId(1), NodeId(2)],
    };
    let bad_env = Envelope {
      from: NodeId(2),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(0),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: NodeId(2),
            incarnation: 1,
            seq: 1,
          },
          payload: corrupt_cfg.encode(),
        },
      },
    };
    let bad_client = RpcClient::new(conn_a.clone());
    let bad_wire = envelope_to_wire(&bad_env);
    let bad_task = spawn_local(async move {
      bad_client
        .unary_with_opts::<_, EnvelopeAck>(
          SVC_WITNESS,
          M_ENVELOPE,
          &bad_wire,
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
    });
    while w1.stats().persist_queue_len < 1 {
      yield_now().await;
    }

    let mut rpc_tasks = Vec::with_capacity(64);
    for idx in 1..=64_u64 {
      let client = RpcClient::new(if idx <= 32 {
        conn_a.clone()
      } else {
        conn_b.clone()
      });
      let env = Envelope {
        from: NodeId(2),
        to: NodeId(1),
        msg: Msg::Decided {
          slot: Slot(idx),
          proposal: Proposal {
            priority: LEADER_PRIORITY,
            key: ValueKey {
              origin: NodeId(2),
              incarnation: 1,
              seq: idx + 1,
            },
            payload: format!("decided-{idx}").into_bytes(),
          },
        },
      };
      let wire = envelope_to_wire(&env);
      rpc_tasks.push(spawn_local(async move {
        client
          .unary_with_opts::<_, EnvelopeAck>(
            SVC_WITNESS,
            M_ENVELOPE,
            &wire,
            CallOpts::default().with_timeout(Duration::from_secs(5)),
          )
          .await
      }));
    }
    while w1.stats().persist_queue_len < 65 {
      yield_now().await;
    }

    let appends_before_resume = append_calls.get();
    mem.resume_persist();

    // Batch 2 runs append_batch once (appends_before_resume + 1), idx=0 self-fences inside
    // step_persisted_with, and persist_loop must break 'persist without popping job #65.
    let bad_res = timeout(Duration::from_secs(2), bad_task)
      .await
      .expect("bad_task must fail promptly after self-fence")
      .unwrap();
    assert!(
      matches!(
        bad_res,
        Err(RpcErr::Status {
          code: ERR_WITNESS_INTERNAL,
          ..
        })
      ),
      "expected remote fenced error for bad_task, got {bad_res:?}"
    );
    let last_task = rpc_tasks.pop().unwrap();
    let last_res = timeout(Duration::from_secs(2), last_task)
      .await
      .expect("job #65 must fail promptly after batch self-fence")
      .unwrap();
    assert!(
      matches!(
        last_res,
        Err(RpcErr::Status {
          code: ERR_WITNESS_INTERNAL,
          ..
        })
      ),
      "expected remote fenced error for job #65, got {last_res:?}"
    );
    for t in rpc_tasks {
      let res = t.await.unwrap();
      assert!(
        matches!(
          res,
          Err(RpcErr::Status {
            code: ERR_WITNESS_INTERNAL,
            ..
          })
        ),
        "expected remote fenced error for batched job, got {res:?}"
      );
    }
    let _ = p0_task.await;
    assert!(w1.is_fenced());
    assert_eq!(
      append_calls.get(),
      appends_before_resume + 1,
      "persist_loop must exit after batch self-fence instead of popping subsequent batch"
    );

    conn_a.close().await;
    conn_b.close().await;
    Rc::try_unwrap(w1).ok().unwrap().shutdown().await;
  }));
}

#[test]
fn cs1_03_snap_pull_drains_paused_append_before_installing_snapshot() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let log1 = CrashableMemLog::new();
    let w1 = start_node(NodeId(1), &members, log1.clone(), mock_core.clone()).await;
    let w2 = start_node(
      NodeId(2),
      &members,
      CrashableMemLog::new(),
      mock_core.clone(),
    )
    .await;
    let w3 = start_node(NodeId(3), &members, CrashableMemLog::new(), mock_core).await;

    let (a1, a2, a3) = (w1.local_addr(), w2.local_addr(), w3.local_addr());
    w1.try_set_peer_addr(NodeId(2), a2).unwrap();
    w1.try_set_peer_addr(NodeId(3), a3).unwrap();
    w2.try_set_peer_addr(NodeId(1), a1).unwrap();
    w2.try_set_peer_addr(NodeId(3), a3).unwrap();
    w3.try_set_peer_addr(NodeId(1), a1).unwrap();
    w3.try_set_peer_addr(NodeId(2), a2).unwrap();

    // Isolate node 1 while nodes 2 and 3 commit 5 slots and compact through slot 3.
    w1.set_peer_blocked(NodeId(2), true);
    w1.set_peer_blocked(NodeId(3), true);
    w2.set_peer_blocked(NodeId(1), true);
    w3.set_peer_blocked(NodeId(1), true);

    for i in 0..5_u64 {
      w2.propose(format!("item-{i}").into_bytes()).await.unwrap();
    }
    while w2.committed_slot() < Some(Slot(4)) || w3.committed_slot() < Some(Slot(4)) {
      sleep(Duration::from_millis(5)).await;
    }
    let snap = w2
      .compact_through(Slot(3), b"snap-through-3".to_vec())
      .await
      .unwrap();
    assert_eq!(snap.through_slot, Slot(3));

    // Pause an Append on node 1 before unblocking peer 2 and triggering snapshot pull.
    log1.pause_persist();
    let w1_prop = Rc::clone(&w1);
    let prop_task = spawn_local(async move { w1_prop.propose(b"local-inflight".to_vec()).await });
    log1.wait_persist_paused().await;

    w1.set_peer_blocked(NodeId(2), false);
    w2.set_peer_blocked(NodeId(1), false);
    w1.trigger_snap_need(NodeId(2), Slot(3));

    for _ in 0..6 {
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      w1.last_snapshot().is_none(),
      "snap_pull must wait for paused Append to drain before installing snapshot"
    );

    log1.resume_persist();
    let _ = prop_task.await.unwrap();
    let dl = Instant::now() + Duration::from_secs(3);
    while w1.last_snapshot().is_none() {
      assert!(
        Instant::now() < dl,
        "snapshot installation did not complete"
      );
      sleep(Duration::from_millis(10)).await;
    }
    assert!(!w1.is_fenced());
    assert_eq!(w1.last_snapshot().unwrap().through_slot, Slot(3));
    assert!(w1.committed_slot() >= Some(Slot(3)));

    // Unblock node 3 and verify healthy node 1 continues committing new proposals.
    w1.set_peer_blocked(NodeId(3), false);
    w3.set_peer_blocked(NodeId(1), false);
    w2.propose(b"post-snap".to_vec()).await.unwrap();
    let dl2 = Instant::now() + Duration::from_secs(3);
    while w1.committed_slot() < Some(Slot(5)) {
      assert!(Instant::now() < dl2, "post-snapshot commit stalled");
      sleep(Duration::from_millis(10)).await;
    }

    Rc::try_unwrap(w1).ok().unwrap().shutdown().await;
    Rc::try_unwrap(w2).ok().unwrap().shutdown().await;
    Rc::try_unwrap(w3).ok().unwrap().shutdown().await;
  }));
}
