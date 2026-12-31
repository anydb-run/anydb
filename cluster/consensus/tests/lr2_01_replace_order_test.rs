//! Integration tests for LR2_01: serialize `compact_through` `Replace` behind queued/in-flight `Append` batches.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DurableLog, EnvelopeAck, M_ENVELOPE, SVC_WITNESS, WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_mock_cluster::{CrashableMemLog, envelope_to_wire};
use hio::{
  MockRuntime,
  mock::MockDriver,
  spawn_local,
  time::{Deadline, sleep},
  yield_now,
};
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallOpts, RpcClient};
use hio_sync::AbortSource;
use memento_hash::NodeId;
use quepaxa_io::{
  Action, CFG_LAG, ConfigCmd, ConsensusCfg, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg,
  PersistRecord, Proposal, Replica, Slot, ValueKey,
};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn net_cfg() -> WitnessNetCfg {
  WitnessNetCfg {
    tick_interval: Duration::from_millis(20),
    rpc_timeout: Duration::from_millis(500),
    connect_timeout: Duration::from_millis(500),
    reconnect_backoff: Duration::from_millis(20),
    ..WitnessNetCfg::default()
  }
}

async fn start_node(
  id: NodeId,
  members: &[NodeId],
  log: CrashableMemLog,
  net_core: NetCore<MockDriver>,
) -> Rc<WitnessNode<MockDriver, CrashableMemLog>> {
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

async fn seed_committed_prefix(log: &mut CrashableMemLog, members: &[NodeId], count: u64) {
  let mut records = Vec::with_capacity(count as usize + 2);
  records.push(PersistRecord::Meta {
    member_li: members.to_vec(),
    tick_now: 0,
    next_seq: count + 1,
    next_commit_slot: count,
    snap_through: None,
    voter_cfg: None,
  });
  for s in 0..count {
    records.push(PersistRecord::Decided {
      slot: Slot(s),
      proposal: Proposal {
        priority: LEADER_PRIORITY,
        key: ValueKey {
          origin: members[0],
          incarnation: 1,
          seq: s + 1,
        },
        payload: format!("seed-{s}").into_bytes(),
      },
    });
  }
  log.append_batch(&records).await.unwrap();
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

#[test]
fn lr2_01_single_node_append_paused_compact_waits_and_recovers_slot_and_read_barrier() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1)];
    let mut log = CrashableMemLog::new();
    seed_committed_prefix(&mut log, &members, 64).await;
    let node = start_node(NodeId(1), &members, log.clone(), mock_core.clone()).await;
    assert_eq!(node.next_commit_slot(), Slot(64));

    // Pause Append #1 (`Decided(64)` + `CommitFrontier(65)`) in flight, then launch compaction.
    log.pause_persist();
    let n_prop = Rc::clone(&node);
    let prop_task = spawn_local(async move { n_prop.propose(b"slot-64".to_vec()).await });
    log.wait_persist_paused().await;

    let n_comp = Rc::clone(&node);
    let comp_task =
      spawn_local(async move { n_comp.compact_through(Slot(63), b"snap-63".to_vec()).await });
    for _ in 0..4 {
      yield_now().await;
    }
    assert!(
      node.last_snapshot().is_none(),
      "compact_through must wait for in-flight Append before issuing Replace"
    );

    log.resume_persist();
    prop_task.await.unwrap().unwrap();
    let snap = comp_task.await.unwrap().unwrap();
    assert_eq!(snap.through_slot, Slot(63));
    assert!(node.next_commit_slot() >= Slot(65));
    assert_eq!(node.committed_slot(), Some(Slot(64)));
    Rc::try_unwrap(node).ok().unwrap().shutdown().await;

    // Reboot and verify slot 64 and linearizable read barrier survive.
    let re = start_node(NodeId(1), &members, log.reboot(), mock_core).await;
    assert!(re.next_commit_slot() >= Slot(65));
    assert!(re.committed_slot() >= Some(Slot(64)));
    let abort = AbortSource::new();
    let tok = abort.token();
    let deadline = Deadline::Instant(Instant::now() + Duration::from_secs(2));
    let bar_slot = re.read_barrier(deadline, &tok).await.unwrap();
    assert!(bar_slot >= Slot(64));
    Rc::try_unwrap(re).ok().unwrap().shutdown().await;
  }));
}

#[test]
fn lr2_01_joint_config_append_plus_compact_preserves_epoch_and_vote_memory() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let (a, b, c, d) = (NodeId(1), NodeId(2), NodeId(3), NodeId(4));
    let members = [a, b, c];
    let mut log = CrashableMemLog::new();
    seed_committed_prefix(&mut log, &members, 64).await;
    let node = start_node(a, &members, log.clone(), mock_core.clone()).await;
    let addr = node.local_addr();

    // Deliver `Decided(64, Joint(epoch=1, eff=128))` and pause its Append in flight.
    let joint_cmd = ConfigCmd::Joint {
      cfg_epoch: 1,
      old_li: vec![a, b, c],
      new_li: vec![a, b, d],
    };
    let decided_env = Envelope {
      from: b,
      to: a,
      msg: Msg::Decided {
        slot: Slot(64),
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: b,
            incarnation: 1,
            seq: 65,
          },
          payload: joint_cmd.encode(),
        },
      },
    };
    log.pause_persist();
    let core_dec = mock_core.clone();
    let dec_task = spawn_local(async move { send_envelope(core_dec, addr, &decided_env).await });
    log.wait_persist_paused().await;

    let n_comp = Rc::clone(&node);
    let comp_task = spawn_local(async move {
      n_comp
        .compact_through(Slot(63), b"snap-63-joint".to_vec())
        .await
    });
    for _ in 0..4 {
      yield_now().await;
    }
    assert!(
      node.last_snapshot().is_none(),
      "compact_through must wait for Joint Append before issuing Replace"
    );

    log.resume_persist();
    let ack = dec_task.await.unwrap();
    assert!(ack.ok);
    let snap = comp_task.await.unwrap().unwrap();
    assert_eq!(snap.through_slot, Slot(63));
    assert_eq!(node.next_commit_slot(), Slot(65));

    // Persist `Register(128, cfg_epoch=1, V1)` after Replace completed.
    let eff_slot = Slot(64 + CFG_LAG);
    let v1_key = ValueKey {
      origin: b,
      incarnation: 1,
      seq: 300,
    };
    let reg_env = Envelope {
      from: b,
      to: a,
      msg: Msg::RecordReq {
        slot: eff_slot,
        step: FIRST_STEP,
        cfg_epoch: 1,
        req_incarnation: 1,
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: v1_key,
          payload: b"v1-voted".to_vec(),
        },
      },
    };
    let reg_ack = send_envelope(mock_core, addr, &reg_env).await;
    assert!(reg_ack.ok);
    Rc::try_unwrap(node).ok().unwrap().shutdown().await;

    // Reboot from durable log and confirm cfg_history epoch 1 and Register(128, V1) survive.
    let mut reboot_log = log.reboot();
    let recs = reboot_log.load().await.unwrap();
    let cfg = ConsensusCfg {
      self_id: a,
      member_li: members.to_vec(),
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    };
    let mut recovered = Replica::recover(cfg, &recs, 20).unwrap();
    assert_eq!(recovered.next_commit_slot(), Slot(65));
    assert_eq!(recovered.config_at(eff_slot).cfg_epoch, 1);

    let v2_env = Envelope {
      from: c,
      to: a,
      msg: Msg::RecordReq {
        slot: eff_slot,
        step: FIRST_STEP,
        cfg_epoch: 1,
        req_incarnation: 1,
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: c,
            incarnation: 1,
            seq: 301,
          },
          payload: b"v2-conflict".to_vec(),
        },
      },
    };
    let acts = recovered.step(Input::Msg(v2_env)).unwrap();
    let first_voted = acts.iter().find_map(|act| match act {
      Action::Persist { then, .. } => then.iter().find_map(|env| match &env.msg {
        Msg::RecordReply { summary, .. } => summary.first.as_ref().map(|p| p.key),
        _ => None,
      }),
      Action::Send(Envelope {
        msg: Msg::RecordReply { summary, .. },
        ..
      }) => summary.first.as_ref().map(|p| p.key),
      _ => None,
    });
    assert_eq!(
      first_voted,
      Some(v1_key),
      "recovered node must retain V1 vote memory and reject conflicting V2"
    );
  }));
}

#[test]
fn lr2_01_stress_100_rounds_alternating_write_and_compact() {
  let rt = MockRuntime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let members = [NodeId(1)];
    let log = CrashableMemLog::new();
    let node = start_node(NodeId(1), &members, log.clone(), mock_core.clone()).await;

    let mut max_next = Slot(0);
    for round in 0_u64..100 {
      let n_write = Rc::clone(&node);
      let write_task =
        spawn_local(async move { n_write.propose(format!("round-{round}").into_bytes()).await });
      let comp_task = if round > 0 {
        let target = Slot(round - 1);
        let n_comp = Rc::clone(&node);
        Some(spawn_local(async move {
          n_comp
            .compact_through(target, format!("snap-{round}").into_bytes())
            .await
        }))
      } else {
        None
      };
      write_task.await.unwrap().unwrap();
      if let Some(ct) = comp_task {
        let _ = ct.await.unwrap();
      }
      while node.next_commit_slot() <= Slot(round) {
        sleep(Duration::from_millis(1)).await;
      }
      let cur_next = node.next_commit_slot();
      assert!(
        cur_next >= max_next,
        "commit frontier regressed from {max_next:?} to {cur_next:?} at round {round}"
      );
      max_next = cur_next;
    }
    assert_eq!(max_next, Slot(100));
    Rc::try_unwrap(node).ok().unwrap().shutdown().await;

    let re = start_node(NodeId(1), &members, log.reboot(), mock_core).await;
    assert_eq!(re.next_commit_slot(), Slot(100));
    assert_eq!(re.committed_slot(), Some(Slot(99)));
    Rc::try_unwrap(re).ok().unwrap().shutdown().await;
  }));
}
