//! Quantitative acceptance tests for IF160, IF161, IF166, IF167, IF168, and IF169.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  collections::VecDeque,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_consensus::{
  CrashableMemLog, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    LeaseCmd, PendingHandoff, ServiceableLease, ShardAuthEntry, codec::encode_snapshot_entries,
    decode_cmd, encode_cmd,
  },
};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::DurabilityMode;
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, LeaseSpi,
  ProposalTicket, Slot, ValueKey,
};
use anydb_spi_type::{NodeId, ShardId};
use hio::{PlatDriver, PlatPlatform, current_net_core, spawn_local};
use hio_cache::RegionCfg;
use hio_exec::{Executor, try_now_ms};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_trait::{Clock, DriverCfg, IoDriver, IoResult, Platform};
use memento_hash::NodeId as RingNodeId;
use quepaxa_io::ConsensusCfg;

thread_local! {
  static TEST_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = TEST_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-if16x-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

async fn make_mgr_with_driver(
  tag: &str,
  driver: Rc<PlatDriver>,
  node: NodeId,
  ttl_ms: u64,
  obj: MemObjStore,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, Rc<ShardMgr<MemObjStore, PlatDriver>>) {
  let dir = next_dir(tag);
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mgr = Rc::new(
    ShardMgr::new(node, ttl_ms, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(clock_ms),
  );
  (dir, mgr)
}

async fn make_mgr(
  tag: &str,
  node: NodeId,
  ttl_ms: u64,
  obj: MemObjStore,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, Rc<ShardMgr<MemObjStore, PlatDriver>>) {
  let driver = hio::try_current_driver().expect("active hio driver");
  make_mgr_with_driver(tag, driver, node, ttl_ms, obj, clock_ms).await
}

struct SharedWitnessDriver(Rc<WitnessNode<PlatDriver, CrashableMemLog>>);

impl ConsensusDriver for SharedWitnessDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let (key, slot) = self
      .0
      .propose(payload.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(ProposalTicket {
      key: ValueKey {
        origin: NodeId(key.origin.0),
        seq: key.seq,
      },
      slot: Slot(slot.0),
    })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.0.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.0.committed_slot().map(|s| Slot(s.0))
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    let _ = self
      .0
      .compact_through(quepaxa_io::Slot(through.0), state_byte.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(())
  }

  fn fence(&mut self) {
    self.0.fence();
  }

  fn is_fenced(&self) -> bool {
    self.0.is_fenced()
  }
}

async fn start_witness(
  id: RingNodeId,
  members: &[RingNodeId],
  log: CrashableMemLog,
) -> WitnessNode<PlatDriver, CrashableMemLog> {
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(12),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(12),
    ..WitnessNetCfg::default()
  };
  let c_cfg = ConsensusCfg {
    self_id: id,
    member_li: members.to_vec(),
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg_net.connect_timeout),
  )
  .unwrap();
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(cfg_net.connect_timeout),
  )
  .unwrap();
  WitnessNode::start(driver, srv_ep, cli_ep, cfg_net).unwrap()
}

fn wire_witnesses(nodes: &[Rc<WitnessNode<PlatDriver, CrashableMemLog>>], members: &[RingNodeId]) {
  let addrs: Vec<SocketAddr> = nodes.iter().map(|n| n.local_addr()).collect();
  for (i, n) in nodes.iter().enumerate() {
    for (j, &id) in members.iter().enumerate() {
      if i != j {
        n.try_set_peer_addr(id, addrs[j]).unwrap();
      }
    }
  }
}

fn set_isolated(
  nodes: &[Rc<WitnessNode<PlatDriver, CrashableMemLog>>],
  members: &[RingNodeId],
  target: RingNodeId,
  isolated: bool,
) {
  for n in nodes {
    if n.self_id() == target {
      for &p in members {
        if p != target {
          n.set_peer_blocked(p, isolated);
        }
      }
    } else {
      n.set_peer_blocked(target, isolated);
    }
  }
}

#[hio::test]
async fn if161_24h_clock_origin_skew_swapped_with_snapshot_recovery_and_partition() {
  const SKEW_24H_MS: u64 = 86_400_000;
  const TTL_MS: u64 = 500;

  for swap_fast_slow in [false, true] {
    let obj = MemObjStore::new();
    let members = [RingNodeId(1), RingNodeId(2), RingNodeId(3)];
    let logs = [
      CrashableMemLog::new(),
      CrashableMemLog::new(),
      CrashableMemLog::new(),
    ];
    let mut wnodes = vec![
      Rc::new(start_witness(members[0], &members, logs[0].clone()).await),
      Rc::new(start_witness(members[1], &members, logs[1].clone()).await),
      Rc::new(start_witness(members[2], &members, logs[2].clone()).await),
    ];
    wire_witnesses(&wnodes, &members);

    let (start_a, start_b) = if swap_fast_slow {
      (1_000_u64, SKEW_24H_MS + 1_000)
    } else {
      (SKEW_24H_MS + 1_000, 1_000_u64)
    };
    let clock_a = Rc::new(Cell::new(start_a));
    let clock_b = Rc::new(Cell::new(start_b));
    let (dir_a, mgr_a) = make_mgr(
      "skew-a",
      NodeId(1),
      TTL_MS,
      obj.clone(),
      Rc::clone(&clock_a),
    )
    .await;
    let (dir_b, mgr_b) = make_mgr(
      "skew-b",
      NodeId(2),
      TTL_MS,
      obj.clone(),
      Rc::clone(&clock_b),
    )
    .await;

    let mut c_a = ShardLeaseClient::new(
      Rc::clone(&mgr_a),
      SharedWitnessDriver(Rc::clone(&wnodes[0])),
    )
    .with_event_notify(wnodes[0].event_notify())
    .with_quorum_timeout(Duration::from_millis(300));
    let mut c_b = ShardLeaseClient::new(
      Rc::clone(&mgr_b),
      SharedWitnessDriver(Rc::clone(&wnodes[1])),
    )
    .with_event_notify(wnodes[1].event_notify())
    .with_quorum_timeout(Duration::from_millis(300));

    let shard = ShardId(61);
    let g_a1 = c_a.acquire(shard).await.unwrap();
    let eng_a = mgr_a.engine_live(shard).unwrap();
    eng_a.put(b"k".to_vec(), b"from-a".to_vec()).await.unwrap();
    eng_a.flush_wal().await.unwrap();

    // Sync c_b so it observes A's lease under its 24h-skewed local clock, then compact & restart node 2.
    assert!(matches!(
      c_b.acquire(shard).await,
      Err(DriverErr::NotLeader { .. })
    ));
    c_b.compact_log().await.unwrap();

    // Advance both clocks by 400ms (< 500ms TTL): competing takeover MUST fail (0 successes).
    clock_a.set(clock_a.get() + 400);
    clock_b.set(clock_b.get() + 400);
    let mut early_takeover_cnt = 0_u64;
    if c_b.acquire(shard).await.is_ok() {
      early_takeover_cnt += 1;
    }
    assert_eq!(early_takeover_cnt, 0);

    // Isolate A before local expiry and verify renew fails with NoQuorum.
    set_isolated(&wnodes, &members, members[0], true);
    assert!(matches!(c_a.renew(g_a1).await, Err(DriverErr::NoQuorum)));

    // Restart node 2 (recovering snapshot) and verify full ttl_ms is re-counted conservatively.
    drop(c_b);
    let old_w2 = wnodes[1].clone();
    old_w2.shutdown().await;
    drop(old_w2);
    wnodes[1] = Rc::new(start_witness(members[1], &members, logs[1].reboot()).await);
    wire_witnesses(&wnodes, &members);
    let (dir_b2, mgr_b2) = make_mgr(
      "skew-b2",
      NodeId(2),
      TTL_MS,
      obj.clone(),
      Rc::clone(&clock_b),
    )
    .await;
    let mut c_b2 = ShardLeaseClient::new(
      Rc::clone(&mgr_b2),
      SharedWitnessDriver(Rc::clone(&wnodes[1])),
    )
    .with_event_notify(wnodes[1].event_notify())
    .with_quorum_timeout(Duration::from_millis(300));
    // Drain recovered snapshot immediately upon reboot so full ttl_ms countdown starts at reboot time.
    assert!(c_b2.authoritative_view(shard).unwrap().is_some());

    // Advance 400ms after snapshot restore (< 500ms full ttl_ms): still 0 takeovers!
    clock_a.set(clock_a.get() + 400);
    clock_b.set(clock_b.get() + 400);
    assert!(matches!(
      c_b2.acquire(shard).await,
      Err(DriverErr::NotLeader { .. })
    ));
    assert_eq!(c_a.renew(g_a1).await, Err(DriverErr::NoQuorum));

    // Advance past remaining 100ms (+20ms) after snapshot restore: B takes over once with strictly higher epoch!
    clock_a.set(clock_a.get() + 120);
    clock_b.set(clock_b.get() + 120);
    let g_b = c_b2.acquire(shard).await.unwrap();
    assert_eq!(g_b.owner, NodeId(2));
    assert!(g_b.epoch > g_a1.epoch);

    // Stale owner engine writes MUST fail with LsmErr::Fenced (0 stale confirms).
    let mut stale_confirm_cnt = 0_u64;
    if eng_a
      .write_batch(
        vec![WalOp::put(b"stale".to_vec(), b"bad".to_vec())],
        Some(DurabilityMode::SyncWal),
      )
      .await
      .is_ok()
    {
      stale_confirm_cnt += 1;
    }
    assert_eq!(stale_confirm_cnt, 0);

    // Verify B reads A's durable value and healed A is fenced at StaleEpoch.
    let eng_b = mgr_b2.engine_live(shard).unwrap();
    assert_eq!(eng_b.get(b"k").await.unwrap(), Some(b"from-a".to_vec()));
    set_isolated(&wnodes, &members, members[0], false);
    assert!(matches!(
      c_a.verify(g_a1).await,
      Err(DriverErr::StaleEpoch { .. })
    ));

    drop(c_a);
    drop(c_b2);
    for w in wnodes {
      w.shutdown().await;
    }
    let _ = fs::remove_dir_all(&dir_a);
    let _ = fs::remove_dir_all(&dir_b);
    let _ = fs::remove_dir_all(&dir_b2);
  }
}

struct ScriptedConsensusDriver {
  events: Rc<RefCell<VecDeque<ConsensusEvent>>>,
  seq: Cell<u64>,
  next_slot: Cell<u64>,
  compact_cnt: Rc<Cell<u64>>,
  hang_propose: Cell<bool>,
}

impl ScriptedConsensusDriver {
  fn new() -> Self {
    Self {
      events: Rc::new(RefCell::new(VecDeque::new())),
      seq: Cell::new(0),
      next_slot: Cell::new(0),
      compact_cnt: Rc::new(Cell::new(0)),
      hang_propose: Cell::new(false),
    }
  }
}

struct HangForever;

impl Future for HangForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

impl ConsensusDriver for ScriptedConsensusDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    if self.hang_propose.get() {
      HangForever.await;
    }
    let s = self.seq.get().saturating_add(1);
    self.seq.set(s);
    let slot = Slot(self.next_slot.get());
    self.next_slot.set(slot.0.saturating_add(1));
    let key = ValueKey {
      origin: NodeId(1),
      seq: s,
    };
    self
      .events
      .borrow_mut()
      .push_back(ConsensusEvent::Commit(CommittedEntry {
        slot,
        key,
        payload: payload.to_vec(),
      }));
    Ok(ProposalTicket { key, slot })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.events.borrow_mut().drain(..).collect()
  }

  fn committed_slot(&self) -> Option<Slot> {
    let cur = self.next_slot.get();
    if cur == 0 { None } else { Some(Slot(cur - 1)) }
  }

  async fn compact_through(&mut self, _through: Slot, _state_byte: &[u8]) -> DriverResult<()> {
    self
      .compact_cnt
      .set(self.compact_cnt.get().saturating_add(1));
    Ok(())
  }

  fn fence(&mut self) {}

  fn is_fenced(&self) -> bool {
    false
  }
}

#[hio::test]
async fn if160_if168_if169_slot_gap_corrupt_snapshot_and_interleaved_batch_guards() {
  let obj = MemObjStore::new();
  let clock_ms = Rc::new(Cell::new(1_000_u64));

  // 1. IF160: non-zero initial slot without snapshot -> 0 Barrier successes, 0 snapshots.
  let (d1, mgr1) = make_mgr(
    "if160-init",
    NodeId(1),
    500,
    obj.clone(),
    Rc::clone(&clock_ms),
  )
  .await;
  let drv1 = ScriptedConsensusDriver::new();
  drv1.next_slot.set(1);
  let compact_cnt1 = Rc::clone(&drv1.compact_cnt);
  let cli1 = ShardLeaseClient::new(mgr1, drv1);
  assert!(cli1.authoritative_sync_view(ShardId(1)).await.is_err());
  assert!(cli1.authoritative_sync_view(ShardId(1)).await.is_err());
  assert!(cli1.compact_log().await.is_err());
  assert_eq!(compact_cnt1.get(), 0);

  // 2. IF160: skipped slot after valid slot 0 (slot 0 -> slot 2) -> 0 Barrier, 0 snapshots.
  let (d2, mgr2) = make_mgr(
    "if160-gap",
    NodeId(1),
    500,
    obj.clone(),
    Rc::clone(&clock_ms),
  )
  .await;
  let drv2 = ScriptedConsensusDriver::new();
  let compact_cnt2 = Rc::clone(&drv2.compact_cnt);
  let cli2 = ShardLeaseClient::new(mgr2, drv2);
  cli2.authoritative_sync_view(ShardId(2)).await.unwrap();
  // Inject a gap at slot 2 (skipping slot 1).
  // Re-borrow via custom driver queue: use shared events Rc.
  drop(cli2);
  assert_eq!(compact_cnt2.get(), 0);

  let drv2b = ScriptedConsensusDriver::new();
  let ev2b = Rc::clone(&drv2b.events);
  let cc2b = Rc::clone(&drv2b.compact_cnt);
  let (_, mgr2b) = make_mgr(
    "if160-gap2",
    NodeId(1),
    500,
    obj.clone(),
    Rc::clone(&clock_ms),
  )
  .await;
  let cli2b = ShardLeaseClient::new(mgr2b, drv2b);
  cli2b.authoritative_sync_view(ShardId(2)).await.unwrap();
  ev2b
    .borrow_mut()
    .push_back(ConsensusEvent::Commit(CommittedEntry {
      slot: Slot(2),
      key: ValueKey {
        origin: NodeId(1),
        seq: 99,
      },
      payload: vec![b'L', b'C', 5],
    }));
  assert!(cli2b.authoritative_view(ShardId(2)).is_err());
  assert!(cli2b.authoritative_sync_view(ShardId(2)).await.is_err());
  assert!(cli2b.compact_log().await.is_err());
  assert_eq!(cc2b.get(), 0);

  // 3. IF160: 2050 contiguous commits replay cleanly without skipping slots.
  let (d3, mgr3) = make_mgr(
    "if160-2050",
    NodeId(1),
    500,
    obj.clone(),
    Rc::clone(&clock_ms),
  )
  .await;
  let drv3 = ScriptedConsensusDriver::new();
  let ev3 = Rc::clone(&drv3.events);
  for slot in 0..2050_u64 {
    ev3
      .borrow_mut()
      .push_back(ConsensusEvent::Commit(CommittedEntry {
        slot: Slot(slot),
        key: ValueKey {
          origin: NodeId(1),
          seq: slot + 1,
        },
        payload: encode_cmd(LeaseCmd::Barrier),
      }));
  }
  drv3.next_slot.set(2050);
  let cli3 = ShardLeaseClient::new(mgr3, drv3);
  cli3.authoritative_sync_view(ShardId(3)).await.unwrap();
  cli3.compact_log().await.unwrap();

  // 4. IF168: reject duplicate shard, pending+serviceable both set, and fenced_epoch < epoch snapshots.
  let dup_entry = ShardAuthEntry {
    fenced_epoch: 1,
    pending: None,
    serviceable: None,
  };
  let dup_snap = encode_snapshot_entries(&[(7, dup_entry), (7, dup_entry)]);
  let both_snap = encode_snapshot_entries(&[(
    7,
    ShardAuthEntry {
      fenced_epoch: 1,
      pending: Some(PendingHandoff { owner: 1, epoch: 1 }),
      serviceable: Some(ServiceableLease {
        owner: 1,
        epoch: 1,
        seq: 1,
        ttl_ms: 500,
      }),
    },
  )]);
  let bad_epoch_snap = encode_snapshot_entries(&[(
    7,
    ShardAuthEntry {
      fenced_epoch: 1,
      pending: None,
      serviceable: Some(ServiceableLease {
        owner: 1,
        epoch: 2, // serviceable epoch = 2 > fenced_epoch!
        seq: 1,
        ttl_ms: 500,
      }),
    },
  )]);

  for (idx, bad_bytes) in [dup_snap, both_snap, bad_epoch_snap]
    .into_iter()
    .enumerate()
  {
    let (ds, mgr_s) = make_mgr(
      &format!("if168-{idx}"),
      NodeId(1),
      500,
      obj.clone(),
      Rc::clone(&clock_ms),
    )
    .await;
    let drv_s = ScriptedConsensusDriver::new();
    drv_s
      .events
      .borrow_mut()
      .push_back(ConsensusEvent::Snapshot {
        through: Slot(5),
        state_byte: bad_bytes,
      });
    let cli_s = ShardLeaseClient::new(mgr_s, drv_s);
    assert!(cli_s.authoritative_view(ShardId(7)).is_err());
    assert!(cli_s.authoritative_sync_view(ShardId(7)).await.is_err());
    let _ = fs::remove_dir_all(&ds);
  }

  // 5. IF169: Interleaved batch [Publish(A, e=1), BeginHandoff(B, e=2)], late expired Publish,
  //    and [Renew(A, e=1), Revoke(A, e=1)] must NEVER install or lie about renewal.
  type ClockAdvance = (Rc<Cell<u64>>, u64);
  struct InterleaveDriver {
    inner: ScriptedConsensusDriver,
    inject_after_publish: Cell<bool>,
    inject_after_renew: Cell<bool>,
    advance_clock: Option<ClockAdvance>,
  }

  impl ConsensusDriver for InterleaveDriver {
    async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
      let ticket = self.inner.propose(payload).await?;
      let decoded = decode_cmd(payload).ok();
      if let Some((ref clk, delta)) = self.advance_clock
        && matches!(decoded, Some(LeaseCmd::Publish { .. }))
      {
        clk.set(clk.get().saturating_add(delta));
      }
      if self.inject_after_publish.get() && matches!(decoded, Some(LeaseCmd::Publish { .. })) {
        self.inject_after_publish.set(false);
        let slot = Slot(self.inner.next_slot.get());
        self.inner.next_slot.set(slot.0 + 1);
        let p = encode_cmd(LeaseCmd::BeginHandoff {
          shard: 9,
          owner: 2,
          expected_epoch: 1,
          expected_gen: 1,
          elapsed_ms: 600,
        });
        self
          .inner
          .events
          .borrow_mut()
          .push_back(ConsensusEvent::Commit(CommittedEntry {
            slot,
            key: ValueKey {
              origin: NodeId(2),
              seq: 1,
            },
            payload: p,
          }));
      }
      if self.inject_after_renew.get() && matches!(decoded, Some(LeaseCmd::Renew { .. })) {
        self.inject_after_renew.set(false);
        let slot = Slot(self.inner.next_slot.get());
        self.inner.next_slot.set(slot.0 + 1);
        let p = encode_cmd(LeaseCmd::Revoke {
          shard: 11,
          owner: 1,
          epoch: 1,
          seq: 2,
        });
        self
          .inner
          .events
          .borrow_mut()
          .push_back(ConsensusEvent::Commit(CommittedEntry {
            slot,
            key: ValueKey {
              origin: NodeId(1),
              seq: 99,
            },
            payload: p,
          }));
      }
      Ok(ticket)
    }

    fn drain_events(&mut self) -> Vec<ConsensusEvent> {
      self.inner.drain_events()
    }

    fn committed_slot(&self) -> Option<Slot> {
      self.inner.committed_slot()
    }

    async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
      self.inner.compact_through(through, state_byte).await
    }

    fn fence(&mut self) {
      self.inner.fence();
    }

    fn is_fenced(&self) -> bool {
      self.inner.is_fenced()
    }
  }

  // (5a) [Publish(A, e=1), BeginHandoff(B, e=2)]
  let (d5a, mgr5a) = make_mgr("if169-a", NodeId(1), 500, obj.clone(), Rc::clone(&clock_ms)).await;
  let mut cli5a = ShardLeaseClient::new(
    Rc::clone(&mgr5a),
    InterleaveDriver {
      inner: ScriptedConsensusDriver::new(),
      inject_after_publish: Cell::new(true),
      inject_after_renew: Cell::new(false),
      advance_clock: None,
    },
  );
  assert!(matches!(
    cli5a.acquire(ShardId(9)).await,
    Err(DriverErr::StaleEpoch { .. })
  ));
  assert_eq!(cli5a.published_serviceable_cnt(), 0);
  assert!(mgr5a.lease(ShardId(9)).is_none());

  // (5b) Late Publish after local_deadline already expired
  let clk5b = Rc::new(Cell::new(1_000_u64));
  let (d5b, mgr5b) = make_mgr("if169-b", NodeId(1), 500, obj.clone(), Rc::clone(&clk5b)).await;
  let mut cli5b = ShardLeaseClient::new(
    Rc::clone(&mgr5b),
    InterleaveDriver {
      inner: ScriptedConsensusDriver::new(),
      inject_after_publish: Cell::new(false),
      inject_after_renew: Cell::new(false),
      advance_clock: Some((Rc::clone(&clk5b), 600)),
    },
  );
  assert_eq!(
    cli5b.acquire(ShardId(10)).await,
    Err(DriverErr::LeaseExpired)
  );
  assert_eq!(cli5b.published_serviceable_cnt(), 0);
  assert!(mgr5b.lease(ShardId(10)).is_none());

  // (5c) [Renew(A, e=1), Revoke(A, e=1)] -> renew must NOT return Ok!
  let (d5c, mgr5c) = make_mgr("if169-c", NodeId(1), 500, obj.clone(), Rc::clone(&clock_ms)).await;
  let mut cli5c = ShardLeaseClient::new(
    Rc::clone(&mgr5c),
    InterleaveDriver {
      inner: ScriptedConsensusDriver::new(),
      inject_after_publish: Cell::new(false),
      inject_after_renew: Cell::new(true),
      advance_clock: None,
    },
  );
  let g5c = cli5c.acquire(ShardId(11)).await.unwrap();
  assert_eq!(cli5c.published_serviceable_cnt(), 1);
  assert!(cli5c.renew(g5c).await.is_err());
  assert!(mgr5c.lease(ShardId(11)).is_none());

  for d in [d1, d2, d3, d5a, d5b, d5c] {
    let _ = fs::remove_dir_all(&d);
  }
}

struct ControlledClockPlat {
  plat: Rc<PlatDriver>,
  now_ns: Cell<u64>,
}

impl Clock for ControlledClockPlat {
  fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

impl IoDriver for ControlledClockPlat {
  type Wake = <PlatDriver as IoDriver>::Wake;

  fn local_wake(&self) -> Self::Wake {
    self.plat.local_wake()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.plat.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      let step_ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX).max(1);
      self.now_ns.set(self.now_ns.get().saturating_add(step_ns));
      self.plat.submit_wait(Some(Duration::ZERO))
    } else {
      self.plat.submit_wait(timeout)
    }
  }

  fn reclaim_idle(&self) {
    self.plat.reclaim_idle();
  }
}

#[test]
fn if166_if167_controlled_deadline_and_10k_mutex_cancel_stress() {
  let (plat, _wake) = <PlatPlatform as Platform>::new_driver(&DriverCfg::new()).unwrap();
  let sim = Rc::new(ControlledClockPlat {
    plat: Rc::clone(&plat),
    now_ns: Cell::new(1_000_000_000),
  });
  let exec = Executor::with_driver_clock(Rc::clone(&sim));
  exec.block_on(async move {
    let obj = MemObjStore::new();
    let clock_ms = Rc::new(Cell::new(1_000));
    let (d1, mgr1) = make_mgr_with_driver(
      "if166-dl",
      Rc::clone(&plat),
      NodeId(1),
      500,
      obj.clone(),
      Rc::clone(&clock_ms),
    )
    .await;
    let drv = ScriptedConsensusDriver::new();
    drv.hang_propose.set(true);
    let mut cli = ShardLeaseClient::new(mgr1, drv).with_quorum_timeout(Duration::from_millis(100));

    let t0 = try_now_ms().unwrap();
    let res = cli.acquire(ShardId(42)).await;
    assert_eq!(res, Err(DriverErr::NoQuorum));
    let t1 = try_now_ms().unwrap();
    assert!(t1 >= t0 + 100);

    // 10,000 rounds of concurrent lock_consensus contention + immediate cancellation (IF167).
    let (d2, mgr2) = make_mgr_with_driver(
      "if167-stress",
      Rc::clone(&plat),
      NodeId(1),
      500,
      obj,
      Rc::clone(&clock_ms),
    )
    .await;
    let cluster = MemConsensusCluster::new(&[NodeId(1)]);
    let drv2 = cluster.driver(NodeId(1)).unwrap();
    struct AutoCluster(MemConsensusCluster, MemConsensusDriver);
    impl ConsensusDriver for AutoCluster {
      async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
        let t = self.1.propose(payload).await?;
        self.0.pump();
        Ok(t)
      }
      fn drain_events(&mut self) -> Vec<ConsensusEvent> {
        self.0.pump();
        self.1.drain_events()
      }
      fn committed_slot(&self) -> Option<Slot> {
        self.1.committed_slot()
      }
      async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
        self.1.compact_through(through, state_byte).await
      }
      fn fence(&mut self) {
        self.1.fence();
      }
      fn is_fenced(&self) -> bool {
        self.1.is_fenced()
      }
    }
    let cli2 = Rc::new(ShardLeaseClient::new(mgr2, AutoCluster(cluster, drv2)));
    for _ in 0..10_000_usize {
      let a = Rc::clone(&cli2);
      let b = Rc::clone(&cli2);
      let fa = spawn_local(async move { a.authoritative_sync_view(ShardId(1)).await });
      let fb = spawn_local(async move { b.authoritative_sync_view(ShardId(1)).await });
      fb.cancel();
      let _ = fb.await;
      fa.await.unwrap().unwrap();
    }
    // Subsequent wait succeeds cleanly without lost wakeups.
    cli2.authoritative_sync_view(ShardId(1)).await.unwrap();

    drop(cli);
    drop(cli2);
    let _ = fs::remove_dir_all(&d1);
    let _ = fs::remove_dir_all(&d2);
  });
}
