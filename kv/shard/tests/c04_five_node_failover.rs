use core::cell::Cell;
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_consensus::{CrashableMemLog, WitnessDriver, WitnessNetCfg, WitnessNode};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmErr};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, LeaseSpi, ProposalTicket, Slot,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{PlatDriver, current_net_core};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use memento_hash::NodeId as RingNodeId;
use quepaxa_io::ConsensusCfg;

const FAILOVER_ROUNDS: usize = 100;
const TTL_MS: u64 = 500;

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-c04-5node-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

struct SharedWitness(Rc<WitnessNode<PlatDriver, CrashableMemLog>>);

impl ConsensusDriver for SharedWitness {
  async fn propose(&mut self, payload: &[u8]) -> anydb_spi_cluster::DriverResult<ProposalTicket> {
    let (key, slot) = self
      .0
      .propose(payload.to_vec())
      .await
      .map_err(DriverErr::from)?;
    Ok(ProposalTicket {
      key: anydb_spi_cluster::ValueKey {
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

  async fn compact_through(
    &mut self,
    through: Slot,
    state_byte: &[u8],
  ) -> anydb_spi_cluster::DriverResult<()> {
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

fn set_partition(
  nodes: &[Rc<WitnessNode<PlatDriver, CrashableMemLog>>],
  minority: &[RingNodeId],
  isolated: bool,
) {
  for n in nodes {
    let n_in_min = minority.contains(&n.self_id());
    for peer in nodes {
      let peer_id = peer.self_id();
      if peer_id == n.self_id() {
        continue;
      }
      let peer_in_min = minority.contains(&peer_id);
      if n_in_min != peer_in_min {
        n.set_peer_blocked(peer_id, isolated);
      }
    }
  }
}

#[hio::test]
async fn c04_five_node_100_round_failover_p99_under_3s_zero_stale_commits() {
  let obj = MemObjStore::new();
  let clock_ms = Rc::new(Cell::new(1_000_u64));
  let members: Vec<NodeId> = (1..=5).map(NodeId).collect();
  let ring_members: Vec<RingNodeId> = (1..=5).map(RingNodeId).collect();
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(12),
    rpc_timeout: Duration::from_millis(200),
    connect_timeout: Duration::from_millis(200),
    reconnect_backoff: Duration::from_millis(12),
    ..WitnessNetCfg::default()
  };

  let mut wnodes = Vec::with_capacity(5);
  for &id in &ring_members {
    let c_cfg = ConsensusCfg {
      self_id: id,
      member_li: ring_members.clone(),
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    };
    let driver = WitnessDriver::open(c_cfg, CrashableMemLog::new(), 0)
      .await
      .unwrap();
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
    wnodes.push(Rc::new(
      WitnessNode::start(driver, srv_ep, cli_ep, cfg_net.clone()).unwrap(),
    ));
  }
  let addrs: Vec<SocketAddr> = wnodes.iter().map(|n| n.local_addr()).collect();
  for (i, n) in wnodes.iter().enumerate() {
    for (j, &id) in ring_members.iter().enumerate() {
      if i != j {
        n.try_set_peer_addr(id, addrs[j]).unwrap();
      }
    }
  }

  let driver = hio::try_current_driver().expect("active hio driver");
  let mut dirs = Vec::with_capacity(5);
  let mut clients = Vec::with_capacity(5);
  for i in 0..5_usize {
    let dir = next_dir(&format!("n{}", i + 1));
    dirs.push(dir.clone());
    let disk = open_region_cache(driver.clone(), RegionCfg::new(&dir, 2, 16 * 1024))
      .await
      .unwrap();
    let cache = HybridCache::new(512 * 1024, disk, obj.clone());
    let mgr = Rc::new(
      ShardMgr::new(members[i], TTL_MS, obj.clone(), cache, HotCfg::default())
        .unwrap()
        .with_clock_ms(Rc::clone(&clock_ms)),
    );
    let client = ShardLeaseClient::new(mgr, SharedWitness(Rc::clone(&wnodes[i])))
      .with_event_notify(wnodes[i].event_notify())
      .with_quorum_timeout(Duration::from_millis(120));
    clients.push(client);
  }

  let shard = ShardId(77);
  let mut cur_idx = 0_usize;
  let mut cur_grant = clients[cur_idx].acquire(shard).await.unwrap();
  let mut stale_confirm_cnt = 0_u64;
  let mut latency_li = Vec::with_capacity(FAILOVER_ROUNDS);

  for round in 0..FAILOVER_ROUNDS {
    let eng_old = clients[cur_idx]
      .shard_mgr()
      .engine(shard, clock_ms.get())
      .unwrap();
    let rkey = format!("r:{round:03}").into_bytes();
    let rval = format!("v:{round:03}").into_bytes();
    eng_old.put(rkey.clone(), rval.clone()).await.unwrap();
    eng_old.flush_wal().await.unwrap();

    // Ensure next owner observes the active grant before partitioning and advancing clock.
    let next_idx = (cur_idx + 1) % 5;
    let _ = clients[next_idx]
      .authoritative_sync_view(shard)
      .await
      .unwrap();

    // Partition current owner (2-node minority every 10th round, 1-node minority otherwise).
    let partner_idx = (cur_idx + 2) % 5;
    let minority: Vec<RingNodeId> = if round % 10 == 0 {
      vec![ring_members[cur_idx], ring_members[partner_idx]]
    } else {
      vec![ring_members[cur_idx]]
    };
    set_partition(&wnodes, &minority, true);

    if round % 10 == 0 {
      assert_eq!(
        clients[cur_idx].renew(cur_grant).await,
        Err(DriverErr::NoQuorum)
      );
    }

    // Advance past lease TTL and run quorum takeover on a majority member.
    clock_ms.set(clock_ms.get().saturating_add(TTL_MS).saturating_add(10));
    let t0 = Instant::now();
    let new_grant = clients[next_idx].acquire(shard).await.unwrap();
    latency_li.push(t0.elapsed());

    assert_eq!(new_grant.owner, members[next_idx]);
    assert!(new_grant.epoch > cur_grant.epoch);

    let eng_new = clients[next_idx]
      .shard_mgr()
      .engine(shard, clock_ms.get())
      .unwrap();
    assert_eq!(eng_new.get(&rkey).await.unwrap(), Some(rval));

    // Stale owner attempt must be fenced by ObjectStore EpochFence (0 stale commits).
    let stale_res = eng_old
      .write_batch(
        vec![WalOp::put(b"stale".to_vec(), b"bad".to_vec())],
        Some(DurabilityMode::SyncWal),
      )
      .await;
    match stale_res {
      Err(LsmErr::Fenced { .. }) => {}
      _ => stale_confirm_cnt += 1,
    }

    // Heal partition and verify old grant is rejected with StaleEpoch.
    set_partition(&wnodes, &minority, false);
    assert_eq!(
      clients[cur_idx].verify(cur_grant).await,
      Err(DriverErr::StaleEpoch {
        expected: Epoch(new_grant.epoch.0),
        actual: cur_grant.epoch,
      })
    );

    cur_idx = next_idx;
    cur_grant = new_grant;

    if round % 20 == 19 {
      for c in &clients {
        let _ = c.compact_log().await;
      }
    }
  }

  assert_eq!(stale_confirm_cnt, 0);
  latency_li.sort();
  let p99_idx = ((latency_li.len() * 99) / 100).min(latency_li.len() - 1);
  let p99 = latency_li[p99_idx];
  assert!(
    p99 <= Duration::from_secs(3),
    "5-node failover p99 {:?} exceeded 3s",
    p99
  );

  for w in wnodes {
    w.shutdown().await;
  }
  for d in dirs {
    let _ = fs::remove_dir_all(&d);
  }
}
