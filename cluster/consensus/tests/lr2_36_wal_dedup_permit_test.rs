//! LR2_36 regression tests covering C8 (all-obsolete WAL truncation), C9a (`Decided` dedup gating),
//! and C9b (startup incarnation persist permit-before-track leak prevention).

#[path = "support/tmp.rs"]
mod tmp;

use std::{
  cell::RefCell,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  slice,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, EnvelopeAck, EnvelopeMsg, FrameSpec, HioFsDurableLog, M_ENVELOPE,
  SVC_WITNESS, WAL_FRAME_HEADER_LEN, WalIdentity, WitnessDriver, WitnessNetCfg, WitnessNode,
  decode_wal_stream_with, encode_wal_frame, envelope_from_wire, envelope_to_wire,
};
use anydb_mock_cluster::CrashableMemLog;
use hio::{
  PlatDriver, current_driver, current_net_core, spawn_local,
  time::{Deadline, sleep},
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, write_rpc_frame,
};
use hio_sync::{AbortSource, Notify};
use memento_hash::NodeId;
use quepaxa_io::{
  ConsensusCfg, ConsensusErr, Envelope, FIRST_STEP, Msg, PersistRecord, Proposal, Slot, ValueKey,
};
use tmp::make_tmp_dir;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn net_cfg(max_pending_persist_batches: usize) -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(20),
    rpc_timeout: Duration::from_millis(300),
    connect_timeout: Duration::from_millis(300),
    reconnect_backoff: Duration::from_millis(25),
    max_pending_persist_batches,
    ..WitnessNetCfg::default()
  }
}

fn bind_ep(route_tag: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, route_tag)).with_mode(PlainMode::Crc32c),
  )
  .unwrap()
}

async fn start_mem_witness(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  cfg: WitnessNetCfg,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  let cons_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(cons_cfg, log, 0).await.unwrap();
  let tag = (id.0 & 0xFF) as u8;
  WitnessNode::start(driver, bind_ep(tag), bind_ep(tag), cfg).unwrap()
}

#[derive(Clone)]
struct CatchUpCaptureHandler {
  msgs: Rc<RefCell<Vec<Msg>>>,
  notify: Rc<Notify>,
}

impl RpcHandler<PlatDriver> for CatchUpCaptureHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_ENVELOPE {
      return Ok(());
    }
    let wire: EnvelopeMsg = decode_msg(&first.payload)?;
    let env = envelope_from_wire(wire);
    self.msgs.borrow_mut().push(env.msg);
    self.notify.notify_one();
    let ack = encode_msg(&EnvelopeAck {
      ok: true,
      deduplicated: false,
    })?;
    write_rpc_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, ack),
      true,
    )
    .await
  }
}

async fn send_env(cli: &RpcClient<PlatDriver>, env: &Envelope) -> EnvelopeAck {
  let wire = envelope_to_wire(env);
  cli
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &wire,
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap()
}

#[hio::test]
async fn lr2_36_c8_all_obsolete_wal_truncates_and_resets_chain() {
  let dir = make_tmp_dir("lr2_36_c8");
  let id = WalIdentity::new(36, 1).unwrap();
  let ckpt_rec = PersistRecord::Seq { next_seq: 100 };
  let (ckpt_bytes, _) = encode_wal_frame(
    FrameSpec {
      epoch: 1,
      frame_seq: 0,
      parent_crc: 0,
      identity: id,
      is_checkpoint: true,
    },
    slice::from_ref(&ckpt_rec),
  )
  .unwrap();
  fs::write(dir.join("checkpoint.bin"), ckpt_bytes).unwrap();

  let (f0, crc0) = encode_wal_frame(
    FrameSpec {
      epoch: 0,
      frame_seq: 0,
      parent_crc: 0,
      identity: id,
      is_checkpoint: false,
    },
    &[PersistRecord::Seq { next_seq: 1 }],
  )
  .unwrap();
  let (f1, _) = encode_wal_frame(
    FrameSpec {
      epoch: 0,
      frame_seq: 1,
      parent_crc: crc0,
      identity: id,
      is_checkpoint: false,
    },
    &[PersistRecord::Seq { next_seq: 2 }],
  )
  .unwrap();
  let mut wal_bytes = f0;
  wal_bytes.extend_from_slice(&f1);
  fs::write(dir.join("wal.log"), wal_bytes).unwrap();

  let mut log = HioFsDurableLog::open(current_driver(), dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  let loaded = log.load().await.unwrap();
  assert_eq!(loaded, vec![ckpt_rec.clone()]);
  assert_eq!(fs::metadata(dir.join("wal.log")).unwrap().len(), 0);
  assert_eq!(log.wal_next_seq(), 0);

  let new_rec = PersistRecord::Seq { next_seq: 101 };
  log.append_batch(slice::from_ref(&new_rec)).await.unwrap();
  let raw_wal = fs::read(dir.join("wal.log")).unwrap();
  assert!(raw_wal.len() >= WAL_FRAME_HEADER_LEN);
  let frame_seq = u64::from_le_bytes(raw_wal[32..40].try_into().unwrap());
  let parent_crc = u32::from_le_bytes(raw_wal[56..60].try_into().unwrap());
  assert_eq!(frame_seq, 0);
  assert_eq!(parent_crc, 0);
  let decoded = decode_wal_stream_with(&raw_wal, 1, id).unwrap();
  assert_eq!(decoded.next_seq, 1);
  assert_eq!(decoded.records, slice::from_ref(&new_rec));
  log.close().await.unwrap();

  let mut reopened = HioFsDurableLog::open(current_driver(), dir.clone())
    .await
    .unwrap()
    .with_identity(id);
  let recovered = reopened.load().await.unwrap();
  assert_eq!(recovered, vec![ckpt_rec, new_rec]);
  assert_eq!(reopened.wal_next_seq(), 1);
  reopened.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn lr2_36_c9a_key_only_miss_and_non_voter_decided_do_not_poison_dedup() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let n1 = start_mem_witness(NodeId(1), &members, CrashableMemLog::new(), net_cfg(64)).await;

  let peer_ep = bind_ep(92);
  let peer_addr = peer_ep.local_addr().unwrap();
  let captured = Rc::new(RefCell::new(Vec::new()));
  let captured_notify = Rc::new(Notify::new());
  let peer_handler = CatchUpCaptureHandler {
    msgs: Rc::clone(&captured),
    notify: Rc::clone(&captured_notify),
  };
  let peer_srv = spawn_local(async move {
    let _ = RpcServer::new(peer_ep).serve(peer_handler).await;
  });
  n1.try_set_peer_addr(NodeId(2), peer_addr).unwrap();

  let cli_ep = bind_ep(93);
  let conn = cli_ep.connect(n1.local_addr()).await.unwrap();
  let cli = RpcClient::new(conn.clone());

  // 1. Key-only Decided(10, K) misses cache, emits CatchUpReq, and must not occupy dedup.
  let key_10 = ValueKey {
    origin: NodeId(2),
    incarnation: 1,
    seq: 100,
  };
  let decided_10 = Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(10),
      proposal: Proposal::key_only(42, key_10),
    },
  };
  let ack1 = send_env(&cli, &decided_10).await;
  assert!(ack1.ok && !ack1.deduplicated);
  assert_eq!(n1.stats().semantic_dedup_hits, 0);

  let dl = Instant::now() + Duration::from_secs(2);
  while !captured.borrow().iter().any(|m| {
    matches!(
      m,
      Msg::CatchUpReq {
        from_slot: Slot(10)
      }
    )
  }) {
    assert!(
      Instant::now() < dl,
      "expected CatchUpReq(slot=10), got {:?}",
      captured.borrow()
    );
    sleep(Duration::from_millis(5)).await;
  }

  // Populate payload_cache for key_10 via RecordReq without deciding slot 10.
  let rec_req = Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::RecordReq {
      slot: Slot(10),
      step: FIRST_STEP,
      cfg_epoch: 0,
      req_incarnation: 1,
      proposal: Proposal {
        priority: 42,
        key: key_10,
        payload: b"lr2-36-slot10-payload".to_vec(),
      },
    },
  };
  let rec_ack = send_env(&cli, &rec_req).await;
  assert!(rec_ack.ok);

  // Retry key-only Decided(10, K): must execute fresh (not deduped), persist, then dedup next retry.
  let ack2 = send_env(&cli, &decided_10).await;
  assert!(ack2.ok && !ack2.deduplicated);
  assert_eq!(n1.stats().semantic_dedup_hits, 0);

  let ack3 = send_env(&cli, &decided_10).await;
  assert!(ack3.ok && ack3.deduplicated);
  assert_eq!(n1.stats().semantic_dedup_hits, 1);

  // 2. Non-active voter (tracked learner NodeId(4)) Decided must not occupy dedup.
  let learner_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);
  n1.add_candidate(NodeId(4), learner_addr).unwrap();
  let key_0 = ValueKey {
    origin: NodeId(2),
    incarnation: 1,
    seq: 1,
  };
  let prop_0 = Proposal {
    priority: 7,
    key: key_0,
    payload: b"lr2-36-slot0".to_vec(),
  };
  let from_learner = Envelope {
    from: NodeId(4),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: prop_0.clone(),
    },
  };
  let learner_ack = send_env(&cli, &from_learner).await;
  assert!(learner_ack.ok && !learner_ack.deduplicated);
  assert_eq!(n1.stats().semantic_dedup_hits, 1);
  assert_eq!(n1.committed_slot(), None);

  let from_voter = Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::Decided {
      slot: Slot(0),
      proposal: prop_0,
    },
  };
  let voter_ack = send_env(&cli, &from_voter).await;
  assert!(voter_ack.ok && !voter_ack.deduplicated);
  assert_eq!(n1.stats().semantic_dedup_hits, 1);

  let commit_dl = Instant::now() + Duration::from_secs(2);
  while n1.committed_slot() != Some(Slot(0)) {
    assert!(Instant::now() < commit_dl, "slot 0 did not commit");
    sleep(Duration::from_millis(5)).await;
  }

  conn.close().await;
  peer_srv.cancel();
  let _ = peer_srv.await;
  n1.shutdown().await;
}

#[hio::test]
async fn lr2_36_c9b_saturated_persist_permits_do_not_leak_pending_persist() {
  let members = [NodeId(1)];
  let log = CrashableMemLog::new();
  let n1 = Rc::new(start_mem_witness(NodeId(1), &members, log.clone(), net_cfg(1)).await);

  log.pause_persist();
  let n1_prop = Rc::clone(&n1);
  let prop_task = spawn_local(async move { n1_prop.propose(b"lr2-36-saturate".to_vec()).await });
  log.wait_persist_paused().await;

  let st_paused = n1.stats();
  assert_eq!(st_paused.leased_persist_permits, 1);
  assert_eq!(st_paused.pending_persist_jobs, 1);
  assert_eq!(st_paused.pending_persist_waiters, 1);

  // Repeated timeouts while incarnation is still unpersisted must not track orphan PendingPersist.
  let abort_ok = AbortSource::new();
  let stop_ok = abort_ok.token();
  for _ in 0..3 {
    let dl = Deadline::Instant(Instant::now() + Duration::from_millis(20));
    let res = n1.read_barrier(dl, &stop_ok).await;
    assert!(matches!(res, Err(DriverErr::NoQuorum)), "got {res:?}");
  }

  // Canceling via AbortToken while waiting for a persist permit must also leave no leak.
  let abort_cancel = AbortSource::new();
  let stop_cancel = abort_cancel.token();
  let n1_read = Rc::clone(&n1);
  let read_task = spawn_local(async move {
    let dl = Deadline::Instant(Instant::now() + Duration::from_secs(2));
    n1_read.read_barrier(dl, &stop_cancel).await
  });
  sleep(Duration::from_millis(10)).await;
  abort_cancel.abort();
  let cancel_res = read_task.await.unwrap();
  assert!(
    matches!(cancel_res, Err(DriverErr::Consensus(ConsensusErr::Fenced))),
    "got {cancel_res:?}"
  );

  let st_after = n1.stats();
  assert!(!n1.is_fenced());
  assert_eq!(st_after.leased_persist_permits, 1);
  assert_eq!(st_after.pending_persist_jobs, 1);
  assert_eq!(st_after.pending_persist_waiters, 1);

  log.resume_persist();
  let _ = prop_task.await.unwrap().unwrap();

  let drain_dl = Instant::now() + Duration::from_secs(2);
  while n1.committed_slot() != Some(Slot(0))
    || n1.stats().pending_persist_jobs != 0
    || n1.stats().pending_persist_waiters != 0
    || n1.stats().leased_persist_permits != 0
  {
    assert!(
      Instant::now() < drain_dl,
      "node did not drain cleanly: committed={:?}, stats={:?}",
      n1.committed_slot(),
      n1.stats()
    );
    sleep(Duration::from_millis(5)).await;
  }

  // compact_through refuses to proceed if Replica::has_pending_persist() is stuck true.
  let snap_dl = Deadline::Instant(Instant::now() + Duration::from_secs(2));
  let snap = n1
    .compact_through_with_deadline(Slot(0), b"lr2-36-snap".to_vec(), snap_dl)
    .await
    .unwrap();
  assert!(
    snap.is_some(),
    "compact_through timed out due to leaked Replica::pending_persist"
  );

  let read_dl = Deadline::Instant(Instant::now() + Duration::from_secs(2));
  let read_slot = n1.read_barrier(read_dl, &stop_ok).await.unwrap();
  // `high_water()` is exclusive `next_open_slot()` after committing Slot(0).
  assert_eq!(read_slot, Slot(1));

  Rc::try_unwrap(n1).ok().unwrap().shutdown().await;
}
