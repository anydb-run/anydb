use std::{env, fs, path::PathBuf, process};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_topo::TopoDelta;
use anydb_cron_sched::KvCronStore;
use anydb_kv_rpc::KvLocalStore;
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_server::{ObjRpcServer, POOL_DRIVE_ID};
use anydb_rel_sys::{CronJobRowKey, CronRunRowKey};
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronEngineKind, CronErr, CronJobMeta, CronRunStatus, CronStore,
  cron_shard_key,
};
use anydb_spi_rel::{RelKey, row_key};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{JobId, TableId, TenantId};
use anydb_srv::server::{
  bootstrap::ListenerHandle,
  node_kv::{CoreKvCmd, KvNodeMesh},
  obj_adapter::NodeObjStore,
};
use hio::{JoinHandle, current_driver, current_net_core};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};

use super::*;
use crate::support::bulk_peer;

// The fixture's storage core already serves this exact ShardKvStore over RPC.
// Forward local transactions to the same lease holder through the node mesh.
struct MixedNode {
  mesh: KvNodeMesh,
  stop: Shutdown,
  actor: ListenerHandle,
  holder: JoinHandle<()>,
  objects: JoinHandle<()>,
  commits: Rc<Cell<usize>>,
  dir: PathBuf,
}

impl MixedNode {
  async fn start(cluster: &RemoteCluster, node: NodeId) -> (NodeLocalKv, Self) {
    let local = cluster.nodes.iter().find(|n| n.id == node).unwrap();
    let store = local.store.clone();
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(2, SHARD_CNT);
    let actor = mesh.spawn_mesh_actor(&stop).unwrap();
    let rx = mesh.core_kv_rx(1).unwrap();
    let commits = Rc::new(Cell::new(0));
    let count = Rc::clone(&commits);
    let holder = spawn_local(async move {
      while let Ok(cmd) = rx.recv().await {
        match cmd {
          CoreKvCmd::TxnGet {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.txn_get(shard, epoch, req).await);
          }
          CoreKvCmd::TxnBatchGet {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.txn_batch_get(shard, epoch, req).await);
          }
          CoreKvCmd::TxnScan {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.txn_scan(shard, epoch, req).await);
          }
          CoreKvCmd::ReaderRegister {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.reader_register(shard, epoch, req).await);
          }
          CoreKvCmd::ReaderRenew {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.reader_renew(shard, epoch, req).await);
          }
          CoreKvCmd::ReaderRelease {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.reader_release(shard, epoch, req).await);
          }
          CoreKvCmd::TxnGetLeased {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.txn_get_leased(shard, epoch, req).await);
          }
          CoreKvCmd::TxnBatchGetLeased {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.txn_batch_get_leased(shard, epoch, req).await);
          }
          CoreKvCmd::TxnScanLeased {
            shard,
            epoch,
            req,
            reply,
          } => {
            let _ = reply.try_send(store.txn_scan_leased(shard, epoch, req).await);
          }
          CoreKvCmd::TxnSingleCommit {
            shard,
            epoch,
            req,
            commit_ts,
            reply,
          } => {
            let res = store.txn_single_commit(shard, epoch, req, commit_ts).await;
            if res.is_ok() {
              count.set(count.get() + 1);
            }
            let _ = reply.try_send(res);
          }
          _ => panic!("unexpected operation for a single-shard cron transaction"),
        }
      }
    });

    // Core zero needs a normal dispatcher, but never acquires a lease itself.
    let cfg = PlainCfg::new(DcidRoute::new(0, 7)).with_mode(PlainMode::Crc32c);
    let ep = PlainEndpoint::bind(current_net_core(), loopback(), cfg).unwrap();
    let addr = ep.local_addr().unwrap();
    let server = ObjRpcServer::new(ep, MemObjStore::new());
    let objects = spawn_local(async move {
      let _ = server.serve().await;
    });
    let conn = cluster.cli_ep.connect(addr).await.unwrap();
    let obj = NodeObjStore::Remote(Rc::new(bulk_peer(
      RpcClient::new(conn),
      POOL_DRIVE_ID,
      Duration::from_secs(3),
    )));
    let dir = env::temp_dir().join(format!("if245-local-{}-{}", process::id(), addr.port()));
    fs::create_dir(&dir).unwrap();
    let region = open_region_cache(
      current_driver(),
      RegionCfg::new(dir.join("cache"), 2, 4 * hio_buf::io_align() as u64),
    )
    .await
    .unwrap();
    let cache = HybridCache::new(512 * 1024, region);
    let mgr = Rc::new(ShardMgr::new(node, 60_000, obj, cache, HotCfg::default()).unwrap());
    let dispatch = mesh.dispatch_for_core(0, node, mgr).unwrap();
    (
      NodeLocalKv::Sharded(Box::new(dispatch)),
      Self {
        mesh,
        stop,
        actor,
        holder,
        objects,
        commits,
        dir,
      },
    )
  }

  async fn close(self) {
    self.stop.trigger();
    self.actor.await.unwrap().unwrap();
    self.holder.cancel();
    self.objects.cancel();
    let _ = self.holder.await;
    let _ = self.objects.await;
    fs::remove_dir_all(self.dir).unwrap();
  }
}

fn physical_key(table: TableId, key: impl RelKey) -> Vec<u8> {
  row_key(
    true,
    key.shard_key().as_slice(),
    table,
    key.to_handle().as_slice(),
  )
  .unwrap()
  .into_vec()
}

async fn move_lease(cluster: &RemoteCluster, shard: ShardId) -> OwnerOverride {
  let grant = cluster
    .grants
    .borrow()
    .iter()
    .copied()
    .find(|g| g.shard == shard)
    .unwrap();
  let src = cluster.nodes.iter().find(|n| n.id == grant.owner).unwrap();
  let dst = cluster.nodes.iter().find(|n| n.id != grant.owner).unwrap();
  src.mgr.drain_shard(shard).await.unwrap();
  src.revoke_shard(grant).await;
  let next = dst.acquire_shard(shard).await;
  assert!(next.epoch > grant.epoch);
  *cluster
    .grants
    .borrow_mut()
    .iter_mut()
    .find(|g| g.shard == shard)
    .unwrap() = next;
  OwnerOverride {
    owner: next.owner,
    epoch: next.epoch,
    expire_ms: None,
    reason: OverrideReason::Failover,
  }
}

async fn handoff(cluster: &RemoteCluster, shard: ShardId) -> TopoDelta {
  let entry = move_lease(cluster, shard).await;
  let mut topo = cluster.topo.borrow_mut();
  let ver = topo.ver();
  topo.set_shard_override_at_ver(shard, entry, ver).unwrap()
}

#[hio::test]
async fn if245_cron_follows_only_its_storage_grant() {
  for (node, mixed) in [(NodeId(1), false), (NodeId(2), true)] {
    let cluster = RemoteCluster::start(if mixed { "if245_mixed" } else { "if245_remote" }).await;
    let router = ClusterRouter::new(node, SHARD_CNT, cluster.topo.borrow().clone()).unwrap();
    let tenant_id = (1..=256)
      .filter_map(TenantId::new)
      .find(|&tid| router.shard_for_key(&cron_shard_key(tid)).unwrap() == ShardId(1))
      .unwrap();
    let (local, mixed_node) = if mixed {
      let (local, holder) = MixedNode::start(&cluster, node).await;
      (local, Some(holder))
    } else {
      (NodeLocalKv::default(), None)
    };
    let client = Rc::new(KvRpcClient::new(router, local, Duration::from_secs(3), 3));
    for peer in &cluster.nodes {
      if peer.id != node {
        let conn = cluster.cli_ep.connect(peer.addr).await.unwrap();
        client.add_peer(peer.id, RpcClient::new(conn));
      }
    }
    let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());
    let store = KvCronStore::with_tenants(backend.clone(), vec![tenant_id]);
    if mixed {
      // Return the sibling to this compute node at a higher epoch before inserting A.
      for _ in 0..2 {
        assert!(
          client
            .apply_delta(&handoff(&cluster, ShardId(0)).await)
            .unwrap()
        );
      }
    }
    let high = backend.epoch();
    let tenant_key = cron_shard_key(tenant_id);
    let fence = backend.shard_fence(&tenant_key).unwrap();
    assert_ne!(fence.owner, node);
    if mixed {
      assert!(high > fence.epoch);
    }
    let job_id = JobId::new(401).unwrap();
    store
      .upsert_job(CronJobMeta {
        job_id,
        tenant_id,
        username: Box::from(""),
        name: "routed".into(),
        expr: "* * * * *".into(),
        tz_offset_sec: 0,
        action: CronAction::EngineCmd {
          engine: CronEngineKind::Pg,
          db_name: "test".into(),
          cmd: "SELECT 1".into(),
        },
        enabled: true,
        next_fire_sec: 100,
      })
      .await
      .unwrap();
    let req = CronClaimReq {
      job_id,
      tenant_id,
      fire_sec: 100,
      next_fire_sec: 160,
      now_ms: 100_000,
      lease_ms: 5_000,
      owner_node: node,
      owner_epoch: fence.epoch,
    };
    let claim = store.claim_due(req).await.unwrap().unwrap();
    assert_eq!((claim.shard, claim.shard_owner), (fence.shard, fence.owner));
    assert!(
      client
        .apply_delta(&handoff(&cluster, ShardId(0)).await)
        .unwrap()
    );
    assert_eq!(backend.shard_fence(&tenant_key).unwrap(), fence);
    if mixed {
      assert!(backend.epoch() < high);
    } else {
      assert!(backend.epoch() > high);
    }
    store
      .complete_run(&claim, 101, CronRunStatus::Succeeded, None)
      .await
      .unwrap();
    let second = CronClaimReq {
      fire_sec: 160,
      next_fire_sec: 220,
      now_ms: 160_000,
      ..req
    };
    let old = store.claim_due(second).await.unwrap().unwrap();
    let (before_move, old) = if mixed {
      store
        .complete_run(&old, 161, CronRunStatus::Succeeded, None)
        .await
        .unwrap();
      let next = CronClaimReq {
        fire_sec: 220,
        next_fire_sec: 280,
        now_ms: 220_000,
        ..second
      };
      (next, store.claim_due(next).await.unwrap().unwrap())
    } else {
      (second, old)
    };
    let aggregate = backend.epoch();
    assert!(
      client
        .apply_delta(&handoff(&cluster, fence.shard).await)
        .unwrap()
    );
    let new_fence = backend.shard_fence(&tenant_key).unwrap();
    assert!(new_fence.epoch > fence.epoch);
    if let Some(local) = &mixed_node {
      assert_eq!(new_fence.owner, node);
      assert!(backend.epoch() > aggregate);
      // The history scan fans out to every held shard, not just the job's.
      let mgr = &cluster.nodes.iter().find(|n| n.id == node).unwrap().mgr;
      for lease in mgr.held_shard_li() {
        assert_eq!(lease.owner, node);
        local.mesh.register_shard_owner(lease.shard_id.0, 1).await;
      }
      assert_eq!(
        local.mesh.lookup_shard_owner(new_fence.shard.0).await,
        Some(1)
      );
    } else {
      assert_eq!(backend.epoch(), aggregate);
    }
    assert_eq!(
      store
        .complete_run(
          &old,
          before_move.fire_sec + 1,
          CronRunStatus::Succeeded,
          None
        )
        .await,
      Err(CronErr::EpochFenced)
    );
    let local_hits = client.local_hit_cnt();
    let retry = CronClaimReq {
      now_ms: before_move.now_ms + 6_000,
      owner_epoch: new_fence.epoch,
      ..before_move
    };
    let current = store.claim_due(retry).await.unwrap().unwrap();
    assert!(current.claim_gen > old.claim_gen);
    assert_eq!(current.shard_owner, new_fence.owner);
    store
      .complete_run(
        &current,
        before_move.fire_sec + 7,
        CronRunStatus::Succeeded,
        None,
      )
      .await
      .unwrap();
    assert_eq!(
      store
        .complete_run(
          &current,
          before_move.fire_sec + 8,
          CronRunStatus::Failed,
          None
        )
        .await,
      Err(CronErr::ClaimFenced)
    );
    if let Some(local) = mixed_node {
      assert!(client.local_hit_cnt() > local_hits);
      assert_eq!(local.commits.get(), 2);
      let history = store.list_run(tenant_id, job_id, None, 4).await.unwrap();
      assert_eq!(history.len(), 3);
      assert_eq!(history[0].fire_sec, before_move.fire_sec);
      assert_eq!(history[0].claim_gen, current.claim_gen);
      assert_eq!(history[0].attempt, 2);
      assert!(
        history
          .iter()
          .all(|run| run.status == CronRunStatus::Succeeded)
      );
      drop((store, backend, client));
      local.close().await;
      continue;
    }

    // A longer override can move either physical row without changing the tenant probe.
    let third = CronClaimReq {
      fire_sec: 220,
      next_fire_sec: 280,
      now_ms: 220_000,
      owner_epoch: new_fence.epoch,
      ..req
    };
    let held = store.claim_due(third).await.unwrap().unwrap();
    let job = CronJobRowKey {
      tenant_id: tenant_id.get(),
      job_id: job_id.get(),
    };
    let run = CronRunRowKey {
      tenant_id: job.tenant_id,
      job_id: job.job_id,
      fire_sec: third.fire_sec,
    };
    for prefix in [
      physical_key(sys_table_id::CRON_RUN, run),
      physical_key(sys_table_id::CRON_JOB, job),
    ] {
      let sibling = ShardId(0);
      let entry = move_lease(&cluster, sibling).await;
      let delta = {
        let mut topo = cluster.topo.borrow_mut();
        let ver = topo.ver();
        topo
          .set_prefix_override_at_ver(prefix.clone(), sibling, entry, ver)
          .unwrap()
      };
      assert!(client.apply_delta(&delta).unwrap());
      assert_eq!(backend.shard_fence(&tenant_key).unwrap(), new_fence);
      assert_eq!(backend.shard_fence(&prefix).unwrap().shard, sibling);
      assert_eq!(
        store
          .complete_run(&held, 221, CronRunStatus::Succeeded, None)
          .await,
        Err(CronErr::EpochFenced)
      );
      assert_eq!(
        store
          .claim_due(CronClaimReq {
            now_ms: 226_000,
            ..third
          })
          .await,
        Err(CronErr::EpochFenced)
      );
      let clear = {
        let mut topo = cluster.topo.borrow_mut();
        let ver = topo.ver();
        topo.clear_prefix_override(prefix, ver).unwrap()
      };
      assert!(client.apply_delta(&clear).unwrap());
    }
    store
      .complete_run(&held, 222, CronRunStatus::Succeeded, None)
      .await
      .unwrap();
  }
}
