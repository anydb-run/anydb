use core::{error::Error, time::Duration};
use std::{fs, net::SocketAddr};

use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_shard::lease_rpc::{
  LeaseBeginHandoffReq, LeasePublishReq, LeaseRevokeReq, LeaseRpcResp, M_LEASE_BEGIN_HANDOFF,
  M_LEASE_PUBLISH, M_LEASE_REVOKE, SVC_LEASE,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::{
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::NodeShardCtrlCmd,
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{PlatDriver, Runtime, current_net_core, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

use super::common::{StorageCfgOpts, free_peer_block, storage_cfg, unique_dir};

const LEASE_TTL_MS: u64 = 3_000;

#[test]
fn queued_local_miss_respects_drain_until_explicit_takeover() -> Result<(), Box<dyn Error>> {
  let dir = unique_dir("drain_gate");
  let peer_base = free_peer_block();
  let mut cfg = storage_cfg(StorageCfgOpts {
    node_id: 1,
    dir: &dir,
    peer_base,
    peers: vec![],
    learner: false,
    init_shards: Some(Vec::new()),
    kv_seeds: vec![],
    obj_peers: vec![],
    uds_path: None,
  });
  cfg.node.shard_count = Some(32);
  cfg.dir_services.lease_ttl_ms = Some(LEASE_TTL_MS);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let mesh = KvNodeMesh::new(1, 32);
    if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let stop = Shutdown::new();
    let (obj, mut handles) = boot_node_obj(&cfg, roles, 0, &stop).await.expect("object");
    if let Some(witness) = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(mesh.witness().clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .expect("witness")
    {
      handles.push(witness);
    }
    let (kv, kv_handles) = boot_node_kv_with_mesh(
      &cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj,
        mesh: Some(mesh.clone()),
      },
      &stop,
    )
    .await
    .expect("boot kv");
    handles.extend(kv_handles);
    let _kv = kv.expect("kv");
    let ctrl = mesh.shard_ctrl_tx();
    let (reply, first) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::AcquireOnDemand { shard_id: 0, reply })
      .await
      .expect("send first miss");
    let epoch = first.recv().await.expect("first reply").expect("acquire");
    assert_eq!(mesh.lookup_shard_owner(0).await, Some(0));

    let (reply, repeated) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::AcquireOnDemand { shard_id: 0, reply })
      .await
      .expect("repeat miss");
    assert_eq!(
      repeated.recv().await.expect("repeat reply").expect("reuse"),
      epoch
    );

    // Queue both commands before reading either reply, as a miss during revoke would do.
    let (reply, drained) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Drain {
        shard_id: 0,
        expected_owner: 1,
        expected_epoch: epoch,
        reply,
      })
      .await
      .expect("send drain");
    let (reply, stale) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::AcquireOnDemand { shard_id: 0, reply })
      .await
      .expect("send stale miss");
    assert_eq!(
      drained.recv().await.expect("drain reply").expect("drain"),
      epoch
    );
    let err = stale
      .recv()
      .await
      .expect("miss reply")
      .expect_err("must stay drained");
    let err_msg = err.to_string();
    assert!(
      err_msg.contains("shard `0` acquire fenced")
        && (err_msg.contains("shard drain in progress") || err_msg.contains("drained")),
      "{err}"
    );
    assert_eq!(mesh.lookup_shard_owner(0).await, None);

    let (reply, explicit) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire { shard_id: 0, reply })
      .await
      .expect("send explicit acquire");
    let next = explicit
      .recv()
      .await
      .expect("explicit reply")
      .expect("acquire");
    assert!(next > epoch, "{next} must advance beyond {epoch}");
    assert_eq!(mesh.lookup_shard_owner(0).await, Some(0));
    let fallback_res = check_ring_fallback(&mesh, peer_base).await;
    stop.trigger();
    for handle in handles {
      let _ = handle.await;
    }
    fallback_res
  }))?;
  fs::remove_dir_all(&dir)?;
  Ok(())
}

async fn publish_and_release(
  rpc: &RpcClient<PlatDriver>,
  shard: u64,
  owner: u64,
) -> Result<u64, Box<dyn Error>> {
  let opts = || CallOpts::default().with_timeout(Duration::from_secs(3));
  let grant: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_BEGIN_HANDOFF,
      &LeaseBeginHandoffReq { shard, owner },
      opts(),
    )
    .await
    .expect("reserve witness epoch");
  let LeaseRpcResp::Grant { epoch, .. } = grant else {
    return Err(format!("reserve: {grant:?}").into());
  };
  let active: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_PUBLISH,
      &LeasePublishReq {
        shard,
        owner,
        epoch,
        ttl_ms: LEASE_TTL_MS,
      },
      opts(),
    )
    .await
    .expect("publish");
  let LeaseRpcResp::Grant { seq, .. } = active else {
    return Err(format!("publish: {active:?}").into());
  };
  let revoked: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_REVOKE,
      &LeaseRevokeReq {
        shard,
        owner,
        epoch,
        seq,
      },
      opts(),
    )
    .await
    .expect("revoke");
  assert_eq!(revoked, LeaseRpcResp::Unit);
  Ok(epoch)
}

async fn check_ring_fallback(
  mesh: &KvNodeMesh,
  peer_base: SocketAddr,
) -> Result<(), Box<dyn Error>> {
  let witness = SocketAddr::new(peer_base.ip(), peer_base.port() + 2);
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(peer_base.ip(), 0),
    PlainCfg::new(DcidRoute::new(0, 12)),
  )
  .expect("endpoint");
  let rpc = RpcClient::new(ep.connect(witness).await.expect("witness connection"));
  let topo = mesh.topo();
  let (sc, initial) = topo.snapshot().await.expect("snapshot");
  let mut source = TopoView::default();
  source.install_snapshot(&initial).expect("seed topology");
  source
    .join_member(
      NodeId(2),
      1,
      single_endpoint_set(free_peer_block(), NetClass::Private, PlaneMask::ALL).expect("address"),
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .expect("join peer");
  source
    .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .expect("activate peer");
  topo.merge_snapshot(sc, source.snapshot()).await;
  let mut local = Vec::new();
  for sid in 1..u64::from(sc) {
    if topo.shard_owner(ShardId(sid)).await.expect("ring") == Some((NodeId(1), None)) {
      local.push(sid);
    }
  }
  // A fresh peer release, a historical tombstone and a local loss are distinct.
  for (old_owner, saw_grant, wait_for_expiry) in [
    (2, true, false),
    (2, false, false),
    (1, true, false),
    (2, true, true),
  ] {
    let shard_id = local.pop().expect("local unassigned shard");
    let shard = ShardId(shard_id);
    let old = publish_and_release(&rpc, shard_id, old_owner).await?;
    source
      .set_shard_override_at_ver(
        shard,
        OwnerOverride {
          owner: NodeId(old_owner),
          epoch: Epoch::new(old),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        source.ver(),
      )
      .expect("grant");
    if saw_grant {
      topo.merge_snapshot(sc, source.snapshot()).await;
      // A mismatched removal cannot release the current grant or start a transfer.
      topo.remove_shard_grant(shard, NodeId(99)).await;
      assert_eq!(
        topo.shard_owner(shard).await.expect("grant"),
        Some((NodeId(old_owner), Some(Epoch::new(old))))
      );
    }
    source
      .clear_shard_override(shard, source.ver())
      .expect("release");
    topo.merge_snapshot(sc, source.snapshot()).await;
    assert_eq!(
      topo.shard_owner(shard).await.expect("fallback"),
      Some((NodeId(1), None))
    );
    let (reply, rx) = mpmc::one_async();
    mesh
      .shard_ctrl_tx()
      .send(NodeShardCtrlCmd::AcquireOnDemand { shard_id, reply })
      .await
      .expect("send miss");
    let result = rx.recv().await.expect("miss reply");
    let next = if old_owner != 1 && saw_grant {
      let err = result.expect_err("must reserve the peer handoff");
      assert!(err.to_string().contains("transferring"), "{err}");
      assert_eq!(mesh.lookup_shard_owner(shard_id).await, None);
      let (reply, rx) = mpmc::one_async();
      let cmd = if wait_for_expiry {
        // No explicit takeover arrived. The ring owner must recover without a restart.
        sleep(Duration::from_millis(LEASE_TTL_MS / 3 + 50)).await;
        NodeShardCtrlCmd::AcquireOnDemand { shard_id, reply }
      } else {
        NodeShardCtrlCmd::Acquire { shard_id, reply }
      };
      mesh.shard_ctrl_tx().send(cmd).await.expect("send takeover");
      rx.recv().await.expect("takeover reply").expect("takeover")
    } else {
      result.expect("recover an idle shard")
    };
    assert!(next > old);
    assert_eq!(mesh.lookup_shard_owner(shard_id).await, Some(0));
    let (_, snap) = topo.snapshot().await.expect("updated snapshot");
    source.install_snapshot(&snap).expect("sync next epoch");
  }
  Ok(())
}
