//! Replay historical topology envelopes from the witness WAL and its joint checkpoint.

use std::{fs, net::SocketAddr, path::Path, time::Duration};

use anydb_cluster_consensus::{
  FsDurableLog, HioFsDurableLog, WalIdentity, WitnessDriver,
  lease_sm::{
    LeaseCmd, encode_cmd,
    host::{TAG_LEASE, TAG_TOPO, WireJointSnapshot},
    rpc::{LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE},
  },
};
use anydb_cluster_topo::{TopoSnapshot, WireEndpoint, WireLocality};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::NodeId;
use anydb_srv::server::{
  node_topo::{
    M_TOPO_ALLOC_INC, SVC_TOPO, WireAllocIncReq, WireAllocIncResp, WireIncarnationHwm,
    WireShardGrant, WireTopoSnapshotBlob, fetch_snapshot_from_seeds,
  },
  node_witness::{
    WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh,
    boot_node_witness_with_relay_and_cluster_identity,
  },
};
use hio::{
  Runtime,
  time::{sleep, timeout},
};
use hio_chan::mpmc;
use hio_rpc::{CallOpts, RpcClient};
use memento_hash::NodeId as Voter;
use quepaxa_io::{ConsensusCfg, Slot};

use super::support::{
  ep_wire, free_peer_block_3, loc_w, loopback_ep, mk_witness_cfg, witness_test_dir,
};

type Driver = WitnessDriver<FsDurableLog>;
const TIMEOUT: Duration = Duration::from_secs(5);
// WitnessLeaseHost compacts after 64 commits. Keep the tested command last.
const CHECKPOINT_SLOT: Slot = Slot(63);
const ENDPOINT: &str = "127.0.0.1:19511";

// Preserve historical tag positions independently of the private production enum.
// Unused tags reserve their index only and are never written.
#[derive(Default, icode::Encode, icode::Decode)]
enum Cmd {
  #[default]
  SetShardCount,
  AllocInc {
    id: u64,
    locality: WireLocality,
    endpoint_li: Vec<WireEndpoint>,
    roles: u16,
    ready_roles: u16,
    active: bool,
    now_ms: u64,
  },
  Announce {
    id: u64,
    incarnation: u64,
    locality: WireLocality,
    endpoint_li: Vec<WireEndpoint>,
    roles: u16,
    ready_roles: u16,
    active: bool,
    now_ms: u64,
    grant_li: Vec<WireShardGrant>,
  },
  UpdateEndpoints,
  UpsertGrant {
    shard: u64,
    owner: u64,
    epoch: u64,
  },
  BeginDrain {
    id: u64,
    incarnation: u64,
    now_ms: u64,
  },
}

#[derive(icode::Encode, icode::Decode)]
struct LegacyTwoFieldLog {
  req_id: u64,
  cmd: Cmd,
}

#[derive(icode::Encode, icode::Decode)]
struct CurrentLog {
  req_id: u64,
  cmd: Cmd,
  req_incarnation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
  Current,
}

impl Layout {
  async fn commit(self, driver: &mut Driver, cmd: Cmd) {
    let req_id = driver.next_commit_slot().0 + 1;
    let payload = icode::encode(&CurrentLog {
      req_id,
      cmd,
      req_incarnation: 0,
    });
    let log: CurrentLog = icode::decode(&payload).unwrap();
    assert_eq!(log.req_id, req_id);
    commit(driver, TAG_TOPO, payload).await;
  }
}

async fn open(dir: &Path) -> Driver {
  let id = WalIdentity::new(1, 1).unwrap();
  let log = HioFsDurableLog::open_bound(
    hio::current_driver().clone(),
    dir.join("witness-node-1"),
    id,
  )
  .await
  .unwrap();
  WitnessDriver::open_bound(
    ConsensusCfg {
      self_id: Voter(1),
      member_li: vec![Voter(1)],
      retransmit_tick: 4,
      heartbeat_tick: 2,
      max_payload_byte: 64 * 1024,
    },
    log,
    0,
  )
  .await
  .unwrap()
}

async fn commit(driver: &mut Driver, tag: u8, payload: Vec<u8>) {
  let slot = driver.next_commit_slot();
  let mut tagged = Vec::with_capacity(1 + payload.len());
  tagged.push(tag);
  tagged.extend_from_slice(&payload);
  let (key, out) = driver.propose(tagged).await.unwrap();
  assert_eq!(out.commits.len(), 1);
  assert_eq!((out.commits[0].slot, out.commits[0].key), (slot, key));
  assert_eq!(driver.committed_slot(), Some(slot));
  assert!(!driver.is_fenced());
}

async fn seed(dir: &Path, layout: Layout, draining: bool, published: bool) -> Slot {
  let mut driver = open(dir).await;
  if published {
    let begin = LeaseCmd::BeginHandoff {
      shard: 0,
      owner: 11,
      expected_epoch: 0,
      expected_gen: 0,
      elapsed_ms: 0,
    };
    let publish = LeaseCmd::Publish {
      shard: 0,
      owner: 11,
      epoch: 1,
      ttl_ms: 10_000,
    };
    for cmd in [begin, publish] {
      commit(&mut driver, TAG_LEASE, encode_cmd(cmd)).await;
    }
  }
  layout
    .commit(
      &mut driver,
      Cmd::AllocInc {
        id: 11,
        locality: loc_w(),
        endpoint_li: ep_wire(ENDPOINT),
        roles: NodeRoleMask::DATA.raw(),
        ready_roles: if draining {
          NodeRoleMask::DATA
        } else {
          NodeRoleMask::EMPTY
        }
        .raw(),
        active: draining,
        now_ms: 2,
      },
    )
    .await;
  if draining {
    layout
      .commit(
        &mut driver,
        Cmd::BeginDrain {
          id: 11,
          incarnation: 1,
          now_ms: 3,
        },
      )
      .await;
  }
  driver.committed_slot().unwrap()
}

enum Stage<'a> {
  Prefix,
  Compact(&'a Path),
  Restored,
}

async fn read_witness(dir: &Path, slot: Slot, published: bool, stage: Stage<'_>) -> TopoSnapshot {
  let peer = free_peer_block_3();
  let addr = SocketAddr::new(peer.ip(), peer.port() + 2);
  let (cfg, roles) = mk_witness_cfg(dir, peer);
  let stop = Shutdown::new();
  let relay = WitnessRelayMesh::new(1);
  let handle = boot_node_witness_with_relay_and_cluster_identity(
    &cfg,
    roles,
    WitnessBootOpts {
      node_id: 1,
      core_idx: 0,
      relay: Some(relay.clone()),
      cluster_identity: None,
    },
    &stop,
  )
  .await
  .unwrap()
  .unwrap();
  let (reply, rx) = mpmc::one_async();
  relay
    .ctrl_tx()
    .send(WitnessCtrlCmd::Status { reply })
    .await
    .unwrap();
  let status = timeout(TIMEOUT, rx.recv()).await.unwrap().unwrap().unwrap();
  assert_eq!(status.committed_slot, Some(slot.0));
  assert!(!status.fenced);
  let (count, snap) = fetch_snapshot_from_seeds(&[addr], 0).await.unwrap();
  assert_eq!(count, 8);
  assert_eq!(snap.member_li.len(), 1);
  assert_eq!(snap.member_li[0].id, NodeId(11));
  assert_eq!(snap.member_li[0].incarnation, 1);

  // An unsynchronized view also checks that the lease host accepted the whole log.
  // It triggers the regular compaction check without appending another command.
  let ep = loopback_ep(8);
  let conn = ep.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn.clone());
  let reply: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq {
        shard: 0,
        sync: false,
      },
      CallOpts::default().with_timeout(TIMEOUT),
    )
    .await
    .unwrap();
  if published {
    assert!(
      matches!(reply, LeaseRpcResp::View(Some(v)) if v.owner == Some(11) && v.epoch == 1),
      "{reply:?}"
    );
  } else {
    assert_eq!(reply, LeaseRpcResp::View(None));
  }
  match stage {
    Stage::Prefix => {}
    Stage::Compact(wal) => {
      timeout(TIMEOUT, async {
        while fs::metadata(wal).unwrap().len() != 0 {
          sleep(Duration::from_millis(5)).await;
        }
      })
      .await
      .expect("witness did not compact the committed prefix");
    }
    Stage::Restored => {
      let req = WireAllocIncReq {
        id: 11,
        locality: loc_w(),
        endpoint_li: ep_wire(ENDPOINT),
        roles: NodeRoleMask::DATA.raw(),
        ready_roles: NodeRoleMask::EMPTY.raw(),
        active: false,
        now_ms: 4,
      };
      let alloc: WireAllocIncResp = rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_ALLOC_INC,
          &req,
          CallOpts::default().with_timeout(TIMEOUT),
        )
        .await
        .unwrap();
      assert!(alloc.ok, "{}", alloc.err);
      assert_eq!(alloc.incarnation, 2);
    }
  }
  conn.close().await;
  stop.trigger();
  let _ = timeout(TIMEOUT, handle).await.expect("witness shutdown");
  snap
}

async fn replay(layout: Layout, published: bool, cmd: Cmd) -> (TopoSnapshot, TopoSnapshot) {
  let dir = witness_test_dir("legacy-log");
  let draining = matches!(cmd, Cmd::UpsertGrant { .. });
  let prefix = seed(&dir, layout, draining, published).await;
  let before = read_witness(&dir, prefix, published, Stage::Prefix).await;

  let mut driver = open(&dir).await;
  assert_eq!(driver.committed_slot(), Some(prefix));
  // Barriers advance consensus without changing either the lease or the topology.
  while driver.next_commit_slot() < CHECKPOINT_SLOT {
    commit(&mut driver, TAG_LEASE, encode_cmd(LeaseCmd::Barrier)).await;
  }
  layout.commit(&mut driver, cmd).await;
  assert_eq!(driver.committed_slot(), Some(CHECKPOINT_SLOT));
  let wal = driver.log().wal_path();
  assert!(fs::metadata(&wal).unwrap().len() > 0);
  drop(driver);
  let after = read_witness(&dir, CHECKPOINT_SLOT, published, Stage::Compact(&wal)).await;

  let driver = open(&dir).await;
  let checkpoint = driver.last_snapshot().expect("missing joint snapshot");
  assert_eq!(checkpoint.through_slot, CHECKPOINT_SLOT);
  let joint: WireJointSnapshot = icode::decode(&checkpoint.state_byte).unwrap();
  let blob: WireTopoSnapshotBlob = icode::decode(&joint.topo_bytes).unwrap();
  assert_eq!(blob.shard_count, 8);
  assert_eq!(blob.snap, after.to_wire());
  assert_eq!(
    blob.hwm_li,
    [WireIncarnationHwm {
      node_id: 11,
      hwm: 1
    }]
  );
  drop(driver);

  let restored = read_witness(&dir, CHECKPOINT_SLOT, published, Stage::Restored).await;
  assert_eq!(restored, after);
  fs::remove_dir_all(dir).unwrap();
  (before, after)
}

#[test]
fn if232_old_grant_replay_preserves_lease_and_membership_rules() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    for published in [false, true] {
      let cmd = Cmd::UpsertGrant {
        shard: 0,
        owner: 11,
        epoch: 1,
      };
      let (before, after) = replay(Layout::Current, published, cmd).await;
      assert_eq!(before.member_li[0].state, MemberState::Draining);
      assert!(before.shard_override_li.is_empty());
      assert_eq!(after, before, "published={published}");
    }
  }));
}

#[test]
fn if149_duplicate_announcement_replays_rejected_state_only() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let grant = WireShardGrant {
      shard_id: 0,
      owner: 11,
      epoch: 1,
    };
    let cmd = Cmd::Announce {
      id: 11,
      incarnation: 1,
      locality: loc_w(),
      endpoint_li: ep_wire(ENDPOINT),
      roles: NodeRoleMask::DATA.raw(),
      ready_roles: NodeRoleMask::DATA.raw(),
      active: true,
      now_ms: 3,
      grant_li: vec![grant, grant],
    };
    let (before, after) = replay(Layout::Current, true, cmd).await;
    assert_eq!(before.member_li[0].state, MemberState::Joining);
    assert_eq!(after, before);
  }));
}

#[test]
fn cs1_44_legacy_two_field_topo_wal_fails_closed_without_default_zero_fill() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let dir = witness_test_dir("legacy-wal-strict");
    let mut driver = open(&dir).await;
    let payload = icode::encode(&LegacyTwoFieldLog {
      req_id: 1,
      cmd: Cmd::AllocInc {
        id: 11,
        locality: loc_w(),
        endpoint_li: ep_wire(ENDPOINT),
        roles: NodeRoleMask::DATA.raw(),
        ready_roles: NodeRoleMask::DATA.raw(),
        active: true,
        now_ms: 2,
      },
    });
    commit(&mut driver, TAG_TOPO, payload).await;
    drop(driver);

    let peer = free_peer_block_3();
    let (cfg, roles) = mk_witness_cfg(&dir, peer);
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay.clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .unwrap()
    .unwrap();
    let (reply, rx) = mpmc::one_async();
    relay
      .ctrl_tx()
      .send(WitnessCtrlCmd::Status { reply })
      .await
      .unwrap();
    let status = timeout(TIMEOUT, rx.recv()).await.unwrap().unwrap().unwrap();
    assert!(
      status.fenced,
      "legacy 2-field topo WAL entry must fail closed"
    );
    stop.trigger();
    let _ = timeout(TIMEOUT, handle).await.expect("witness shutdown");
    fs::remove_dir_all(dir).unwrap();
  }));
}
