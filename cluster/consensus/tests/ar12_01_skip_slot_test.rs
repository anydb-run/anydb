//! AR12_01 end-to-end regression tests for internal noop `Action::Skip` / `ConsensusEvent::Skip`:
//! `WitnessDriver` action/recovery replay and `WitnessLeaseHost` gap-skip + writes + restart.

#[path = "common/lease_fixture.rs"]
mod fixture;
#[path = "common/noop_sink.rs"]
mod noop_sink;
#[path = "support/sim_net.rs"]
mod sim_net;

use core::cell::RefCell;
use std::{
  collections::VecDeque,
  net::SocketAddr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, EnvelopeAck, EnvelopeMsg, M_ENVELOPE, SVC_WITNESS, WitnessDriver, WitnessNetCfg,
  WitnessNode,
  lease_sm::{
    LeaseCmd, encode_cmd,
    host::{TAG_LEASE, WitnessLeaseHost, WitnessLeaseOp},
    rpc::{LeaseRpcResp, WireLeaseView},
  },
};
use anydb_mock_cluster::{CrashableMemLog, envelope_from_wire, envelope_to_wire};
use anydb_spi_cluster::{ConsensusEvent, Slot as SpiSlot};
use anydb_spi_type::ShardId;
use fixture::{loopback, new_mock_runtime, start_single_witness};
use hio::{Either, JoinHandle, mock::MockDriver, select, spawn_local, time::sleep};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, write_frame,
};
use hio_sync::{AbortSource, Notify};
use memento_hash::NodeId;
use noop_sink::NoopTopoSink;
use quepaxa_io::{
  ConfigCmd, ConsensusErr, Envelope, LEADER_PRIORITY, Msg, Proposal, Slot, ValueKey,
};
use sim_net::{SimNet, cfg_for};

#[derive(Clone)]
struct PeerInboxHandler {
  inbox: Rc<RefCell<VecDeque<Envelope>>>,
  notify: Rc<Notify>,
}

impl RpcHandler<MockDriver> for PeerInboxHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<MockDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_ENVELOPE {
      return Ok(());
    }
    let wire: EnvelopeMsg = decode_msg(&first.payload)?;
    let env = envelope_from_wire(wire);
    self.inbox.borrow_mut().push_back(env);
    self.notify.notify_one();
    let ack = encode_msg(&EnvelopeAck {
      ok: true,
      deduplicated: false,
    })?;
    write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, ack),
      true,
    )
    .await
  }
}

async fn send_env(ep: &PlainEndpoint<MockDriver>, target: SocketAddr, env: &Envelope) {
  let wire = envelope_to_wire(env);
  if let Ok(conn) = ep.connect(target).await {
    let _ = RpcClient::new(conn.clone())
      .unary_with_opts::<_, EnvelopeAck>(
        SVC_WITNESS,
        M_ENVELOPE,
        &wire,
        CallOpts::default().with_timeout(Duration::from_millis(500)),
      )
      .await;
    conn.close().await;
  }
}

struct PeerStub {
  inbox: Rc<RefCell<VecDeque<Envelope>>>,
  notify: Rc<Notify>,
  srv_addr: SocketAddr,
  cli_ep: Rc<PlainEndpoint<MockDriver>>,
  srv_task: JoinHandle<()>,
  worker_task: JoinHandle<()>,
}

impl PeerStub {
  async fn start(
    id: NodeId,
    members: &[NodeId],
    log: CrashableMemLog,
    peer: (NodeId, SocketAddr),
    mock_core: NetCore<MockDriver>,
  ) -> Self {
    let (peer_id, peer_addr) = peer;
    let mut driver = WitnessDriver::open(cfg_for(id, members), log, 0)
      .await
      .unwrap();
    let srv_ep = PlainEndpoint::bind(
      mock_core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id.0 as u8)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    let cli_ep = Rc::new(
      PlainEndpoint::bind(
        mock_core,
        loopback(),
        PlainCfg::new(DcidRoute::new(0, (id.0 + 10) as u8)).with_mode(PlainMode::Crc32c),
      )
      .unwrap(),
    );
    let inbox = Rc::new(RefCell::new(VecDeque::new()));
    let notify = Rc::new(Notify::new());
    let handler = PeerInboxHandler {
      inbox: Rc::clone(&inbox),
      notify: Rc::clone(&notify),
    };
    let srv_task = spawn_local(async move {
      let _ = RpcServer::new(srv_ep).serve(handler).await;
    });

    let w_inbox = Rc::clone(&inbox);
    let w_notify = Rc::clone(&notify);
    let w_cli = Rc::clone(&cli_ep);
    let worker_task = spawn_local(async move {
      loop {
        let next = w_inbox.borrow_mut().pop_front();
        if let Some(env) = next {
          if let Ok(out) = driver.deliver(env).await {
            for reply in out.outbound {
              if reply.to == peer_id {
                send_env(&w_cli, peer_addr, &reply).await;
              }
            }
          }
          continue;
        }
        w_notify.notified().await;
      }
    });

    Self {
      inbox,
      notify,
      srv_addr,
      cli_ep,
      srv_task,
      worker_task,
    }
  }

  fn push_local(&self, env: Envelope) {
    self.inbox.borrow_mut().push_back(env);
    self.notify.notify_one();
  }

  async fn shutdown(self) {
    self.srv_task.cancel();
    let _ = self.srv_task.await;
    self.worker_task.cancel();
    let _ = self.worker_task.await;
  }
}

async fn start_cluster_node(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  mock_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, CrashableMemLog>> {
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(10),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(10),
    max_pending_persist_batches: 1024,
    ..WitnessNetCfg::default()
  };
  let driver = WitnessDriver::open(cfg_for(id, members), log, 0)
    .await
    .unwrap();
  let route = DcidRoute::new(0, id.0 as u8);
  Rc::new(
    WitnessNode::start(
      driver,
      PlainEndpoint::bind(
        mock_core.clone(),
        loopback(),
        PlainCfg::new(route)
          .with_mode(PlainMode::Crc32c)
          .with_handshake_timeout(cfg_net.connect_timeout),
      )
      .unwrap(),
      PlainEndpoint::bind(
        mock_core,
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

fn barrier_proposal(origin: NodeId, seq: u64) -> Proposal {
  let mut payload = vec![TAG_LEASE];
  payload.extend_from_slice(&encode_cmd(LeaseCmd::Barrier));
  Proposal {
    priority: LEADER_PRIORITY,
    key: ValueKey {
      origin,
      incarnation: 0,
      seq,
    },
    payload,
  }
}

#[hio::test]
async fn ar12_01_witness_driver_emits_skip_for_noop_and_preserves_order_on_replay() {
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let mut logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];
  let mut drivers = Vec::with_capacity(members.len());
  for (&id, log) in members.iter().zip(logs.iter().cloned()) {
    drivers.push(
      WitnessDriver::open(cfg_for(id, &members), log, 0)
        .await
        .unwrap(),
    );
  }
  let mut net = SimNet::new(members.to_vec(), drivers);

  // Application-layer propose of reserved internal noop frame must be rejected.
  assert!(matches!(
    net.nodes[0].propose(ConfigCmd::encode_noop()).await,
    Err(DriverErr::Consensus(ConsensusErr::InvalidConfig))
  ));

  let (_, out0) = net.nodes[0].propose(b"biz-0".to_vec()).await.unwrap();
  net.record_out(0, out0).await;
  assert!(net.drive_until(1, 40).await);
  let init_commits = net.take_node0_commits();
  assert_eq!(init_commits.len(), 1);

  // Propose Slot(1) ("lost-1") and drop its RecordReq so nodes 1 & 2 leave Slot(1) empty,
  // then decide Slot(2) ("biz-2") so surviving majority {1, 2} fills the Slot(1) gap with NOOP Skip.
  let (_, out1) = net.nodes[0].propose(b"lost-1".to_vec()).await.unwrap();
  net.record_out(0, out1).await;
  net
    .queue
    .retain(|env| !matches!(&env.msg, Msg::RecordReq { slot: Slot(1), .. }));

  let (_, out2) = net.nodes[0].propose(b"biz-2".to_vec()).await.unwrap();
  net.record_out(0, out2).await;
  while let Some(env) = net.queue.pop_front() {
    if matches!(&env.msg, Msg::RecordReq { slot: Slot(1), .. }) {
      continue;
    }
    let idx = net.node_idx(env.to);
    if let Ok(out) = net.nodes[idx].deliver(env).await {
      net.record_out(idx, out).await;
    }
  }
  assert_eq!(net.nodes[1].committed_slot(), Some(Slot(0)));

  // Isolate NodeId(1) while {NodeId(2), NodeId(3)} tick and gap-fill Slot(1) -> Skip(1) + Commit(2).
  let mut observed_skip_on_node1 = false;
  for _ in 0..16 {
    for idx in [1_usize, 2] {
      let out = net.nodes[idx].tick().await.unwrap();
      if idx == 1 && out.skipped_slots == vec![Slot(1)] {
        observed_skip_on_node1 = true;
      }
      net.record_out(idx, out).await;
    }
    while let Some(env) = net.queue.pop_front() {
      if env.from == NodeId(1) || env.to == NodeId(1) {
        continue;
      }
      let idx = net.node_idx(env.to);
      if let Ok(out) = net.nodes[idx].deliver(env).await {
        if idx == 1 && out.skipped_slots == vec![Slot(1)] {
          observed_skip_on_node1 = true;
        }
        net.record_out(idx, out).await;
      }
    }
    if net.nodes[1].committed_slot() == Some(Slot(2))
      && net.nodes[2].committed_slot() == Some(Slot(2))
    {
      break;
    }
  }
  assert!(observed_skip_on_node1);
  assert_eq!(net.nodes[1].committed_slot(), Some(Slot(2)));
  assert!(!net.decided.contains_key(&Slot(1)));

  // Heal NodeId(1) and verify it catches up on Skip(1) + Commit(2) without placing Slot(1) in commits.
  assert!(net.drive_until(3, 40).await);
  assert_eq!(net.nodes[0].committed_slot(), Some(Slot(2)));
  let tail_commits = net.take_node0_commits();
  assert_eq!(tail_commits.len(), 1);
  assert!(matches!(
    &tail_commits[0],
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(2) && c.payload == b"biz-2"
  ));

  let mut reopened = WitnessDriver::open(cfg_for(NodeId(2), &members), logs[1].reboot(), 1)
    .await
    .unwrap();
  let ev = reopened.drain_events();
  assert_eq!(ev.len(), 3);
  assert!(matches!(
    &ev[0],
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(0) && c.payload == b"biz-0"
  ));
  assert_eq!(ev[1], ConsensusEvent::Skip { slot: SpiSlot(1) });
  assert!(matches!(
    &ev[2],
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(2) && c.payload == b"biz-2"
  ));

  reopened
    .compact_through(Slot(0), b"snap-0".to_vec())
    .await
    .unwrap();
  let mut reopened_snap = WitnessDriver::open(cfg_for(NodeId(2), &members), logs[1].reboot(), 2)
    .await
    .unwrap();
  let ev_snap = reopened_snap.drain_events();
  assert_eq!(ev_snap.len(), 3);
  assert!(matches!(
    &ev_snap[0],
    ConsensusEvent::Snapshot { through: SpiSlot(0), state_byte } if state_byte == b"snap-0"
  ));
  assert_eq!(ev_snap[1], ConsensusEvent::Skip { slot: SpiSlot(1) });
  assert!(matches!(
    &ev_snap[2],
    ConsensusEvent::Commit(c) if c.slot == SpiSlot(2) && c.payload == b"biz-2"
  ));
  logs[1] = logs[1].reboot();
}

#[test]
fn ar12_01_witness_lease_host_skips_gap_slot_continues_writes_and_replays_after_restart() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));

    // Verify single-node WitnessNode rejects direct propose of internal noop control frame.
    let single = start_single_witness(CrashableMemLog::new(), mock_core.clone()).await;
    assert!(matches!(
      single.propose(ConfigCmd::encode_noop()).await,
      Err(DriverErr::Consensus(ConsensusErr::InvalidConfig))
    ));
    single.shutdown().await;

    let members = [NodeId(1), NodeId(2), NodeId(3)];
    let log1 = CrashableMemLog::new();
    let log2 = CrashableMemLog::new();
    let w1 = start_cluster_node(NodeId(2), &members, log2.clone(), mock_core.clone()).await;
    let peer1 = PeerStub::start(
      NodeId(1),
      &members,
      log1.clone(),
      (NodeId(2), w1.local_addr()),
      mock_core.clone(),
    )
    .await;
    w1.try_set_peer_addr(NodeId(1), peer1.srv_addr).unwrap();
    w1.set_peer_blocked(NodeId(3), true);

    let host1 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w1),
      NoopTopoSink,
    )));
    let abort1 = AbortSource::new();
    let tok1 = abort1.token();
    let notify1 = w1.event_notify();
    let pump_host1 = Rc::clone(&host1);
    let pump_tok1 = tok1.clone();
    let pump1 = spawn_local(async move {
      loop {
        match select(pump_tok1.aborted(), notify1.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => pump_host1.borrow_mut().drain_events(),
        }
      }
    });

    // Slot(0): genuine gap-fill Skip before any lease command via Decided(Slot(1), Barrier).
    let barrier1 = barrier_proposal(NodeId(3), 1);
    peer1.push_local(Envelope {
      from: NodeId(3),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(1),
        proposal: barrier1.clone(),
      },
    });
    send_env(
      &peer1.cli_ep,
      w1.local_addr(),
      &Envelope {
        from: NodeId(1),
        to: NodeId(2),
        msg: Msg::Decided {
          slot: Slot(1),
          proposal: barrier1,
        },
      },
    )
    .await;
    let dl = Instant::now() + Duration::from_secs(3);
    while w1.committed_slot() < Some(Slot(1)) {
      assert!(
        Instant::now() < dl,
        "timed out waiting for Slot(0) gap-fill"
      );
      sleep(Duration::from_millis(10)).await;
    }
    host1.borrow_mut().drain_events();
    assert_eq!(w1.committed_slot(), Some(Slot(1)));
    assert_eq!(
      host1.borrow().view_resp(ShardId(7)),
      LeaseRpcResp::View(None)
    );

    // Slot(2): BeginHandoff.
    let h = WitnessLeaseHost::execute_op(
      &host1,
      WitnessLeaseOp::BeginHandoff {
        shard: 7,
        owner: 11,
      },
      &tok1,
    )
    .await;
    assert!(matches!(
      h,
      LeaseRpcResp::Grant {
        owner: 11,
        epoch: 1,
        seq: 0,
        ttl_ms: 0
      }
    ));

    // Slot(3): mid-stream genuine gap-fill Skip via Decided(Slot(4), Barrier), then Slot(5) Publish.
    let barrier2 = barrier_proposal(NodeId(3), 2);
    peer1.push_local(Envelope {
      from: NodeId(3),
      to: NodeId(1),
      msg: Msg::Decided {
        slot: Slot(4),
        proposal: barrier2.clone(),
      },
    });
    send_env(
      &peer1.cli_ep,
      w1.local_addr(),
      &Envelope {
        from: NodeId(1),
        to: NodeId(2),
        msg: Msg::Decided {
          slot: Slot(4),
          proposal: barrier2,
        },
      },
    )
    .await;
    let dl2 = Instant::now() + Duration::from_secs(3);
    while w1.committed_slot() < Some(Slot(4)) {
      assert!(
        Instant::now() < dl2,
        "timed out waiting for Slot(3) gap-fill"
      );
      sleep(Duration::from_millis(10)).await;
    }

    let p = WitnessLeaseHost::execute_op(
      &host1,
      WitnessLeaseOp::Publish {
        shard: 7,
        owner: 11,
        epoch: 1,
        ttl_ms: 5_000,
      },
      &tok1,
    )
    .await;
    assert!(matches!(
      p,
      LeaseRpcResp::Grant {
        owner: 11,
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000
      }
    ));
    assert_eq!(w1.committed_slot(), Some(Slot(5)));

    abort1.abort();
    let _ = pump1.await;
    peer1.shutdown().await;
    w1.shutdown().await;
    drop(host1);

    // Cold-restart replay must apply Skip(0), Commit(1), Commit(2), Skip(3), Commit(4), Commit(5) without TornLog.
    let w2 = start_cluster_node(NodeId(2), &members, log2.reboot(), mock_core.clone()).await;
    let peer2 = PeerStub::start(
      NodeId(1),
      &members,
      log1.reboot(),
      (NodeId(2), w2.local_addr()),
      mock_core,
    )
    .await;
    w2.try_set_peer_addr(NodeId(1), peer2.srv_addr).unwrap();
    w2.set_peer_blocked(NodeId(3), true);

    let host2 = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&w2),
      NoopTopoSink,
    )));
    host2.borrow_mut().drain_events();
    assert_eq!(w2.committed_slot(), Some(Slot(5)));
    assert_eq!(
      host2.borrow().view_resp(ShardId(7)),
      LeaseRpcResp::View(Some(WireLeaseView {
        fenced_epoch: 1,
        owner: Some(11),
        epoch: 1,
        seq: 1,
        ttl_ms: 5_000,
      }))
    );

    let abort2 = AbortSource::new();
    let tok2 = abort2.token();
    let notify2 = w2.event_notify();
    let pump_host2 = Rc::clone(&host2);
    let pump_tok2 = tok2.clone();
    let pump2 = spawn_local(async move {
      loop {
        match select(pump_tok2.aborted(), notify2.notified()).await {
          Either::Left(()) => break,
          Either::Right(()) => pump_host2.borrow_mut().drain_events(),
        }
      }
    });

    let verified = WitnessLeaseHost::execute_op(
      &host2,
      WitnessLeaseOp::Verify {
        shard: 7,
        owner: 11,
        epoch: 1,
        expected_gen: 1,
      },
      &tok2,
    )
    .await;
    assert_eq!(verified, LeaseRpcResp::Unit);
    assert_eq!(w2.committed_slot(), Some(Slot(5)));

    // Post-restart lease renewal at Slot(6) after slotless Verify continues smoothly.
    let r = WitnessLeaseHost::execute_op(
      &host2,
      WitnessLeaseOp::Renew {
        shard: 7,
        owner: 11,
        epoch: 1,
        prev_gen: 1,
        ttl_ms: 5_000,
      },
      &tok2,
    )
    .await;
    assert!(matches!(
      r,
      LeaseRpcResp::Grant {
        owner: 11,
        epoch: 1,
        seq: 2,
        ttl_ms: 5_000
      }
    ));
    assert_eq!(w2.committed_slot(), Some(Slot(6)));

    abort2.abort();
    let _ = pump2.await;
    peer2.shutdown().await;
    w2.shutdown().await;
  }));
}
