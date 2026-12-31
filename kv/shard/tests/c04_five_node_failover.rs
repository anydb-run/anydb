pub mod common;

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::WitnessNode;
use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmErr};
use anydb_mock_cluster::CrashableMemLog;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, LeaseSpi};
use anydb_spi_type::{Epoch, ShardId};
use common::ClusterLeaseHarness;
use hio::PlatDriver;
use memento_hash::NodeId as RingNodeId;

const FAILOVER_ROUNDS: usize = 100;
const TTL_MS: u64 = 500;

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
  let mut h = ClusterLeaseHarness::start(5).await;
  let mut clients = Vec::with_capacity(5);
  for i in 0..5_usize {
    let client = h
      .make_client(
        &format!("c04-5node-n{}", i + 1),
        i,
        obj.clone(),
        TTL_MS,
        // Must exceed WitnessNetCfg::rpc_timeout/connect_timeout (200ms) so reconnects
        // after partition healing and 2-node minority retransmission can reach quorum.
        Duration::from_millis(500),
      )
      .await;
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
      .engine(shard, h.clock_ms.get())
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
      vec![h.ring_members[cur_idx], h.ring_members[partner_idx]]
    } else {
      vec![h.ring_members[cur_idx]]
    };
    set_partition(&h.nodes, &minority, true);

    if round % 10 == 0 {
      assert_eq!(
        clients[cur_idx].renew(cur_grant).await,
        Err(DriverErr::NoQuorum)
      );
    }

    // Advance past lease TTL and run quorum takeover on a majority member.
    h.clock_ms
      .set(h.clock_ms.get().saturating_add(TTL_MS).saturating_add(10));
    let t0 = Instant::now();
    let new_grant = clients[next_idx].acquire(shard).await.unwrap();
    latency_li.push(t0.elapsed());

    assert_eq!(new_grant.owner, h.members[next_idx]);
    assert!(new_grant.epoch > cur_grant.epoch);

    let eng_new = clients[next_idx]
      .shard_mgr()
      .engine(shard, h.clock_ms.get())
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
    set_partition(&h.nodes, &minority, false);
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

  drop(clients);
  h.shutdown().await;
}
