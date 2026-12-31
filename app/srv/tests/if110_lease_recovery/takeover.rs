//! Basic `IF110` lease-takeover recovery and pre-aborted shutdown test.

use core::{
  cell::{Cell, OnceCell},
  time::Duration,
};
use std::{fs, path::Path, rc::Rc};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, ShardMgr};
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_tenant::{AuthSession, CapMask, EngineHub, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, NodeId, PrincipalId, TenantId};
use anydb_srv::{
  config::DaemonCfg,
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
  server::{
    bootstrap::await_listener_li,
    engine_hub::{
      ShardRecoveryArgs, ShardRecoveryStatus, node_engine_hub, recover_shard_resources_with_hub,
    },
    kv_adapter::RemoteKvStore,
    node_topo::NodeShardCtrlCmd,
    obj_adapter::{LocalDiskObj, NodeObjStore},
  },
};
use anydb_tenant::{ResourceArgs, TenantPlane};
use hio::{Runtime, current_driver, time::sleep};
use hio_cache::{HybridCfg, RegionCfg};
use hio_chan::mpmc;
use hio_sync::{AbortSource, Notify};

use super::{
  super::shared::{base_cfg, free_peer_block, unique_dir},
  support::{
    BoxedKv, CountingRetirePgAdapter, HangingPgAdapter, boot_kv_node, box_fut, drain_shards_0_1,
    find_shard1_tenant, stage_suspended_provision,
  },
};

async fn run_node1_stage(cfg1: &DaemonCfg, roles: ResolvedRoles) -> TenantId {
  let (stop, mesh, kv, obj, handle_li) = box_fut(boot_kv_node(cfg1, roles)).await;
  let plane = TenantPlane::new(BoxedKv::new(kv.clone())).expect("plane1");
  box_fut(plane.bootstrap_root(EngineMask::ALL))
    .await
    .expect("bootstrap root");
  let tid = box_fut(find_shard1_tenant(&plane, &kv, "t-if110")).await;
  let caller = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p1"),
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let real_hub = node_engine_hub();
  box_fut(plane.provision_resource(
    &real_hub,
    &ResourceArgs {
      caller: &caller,
      engine_id: EngineId::PG,
      namespace: "public",
      name: "keep_db",
      config: b"{}",
      password: None,
    },
  ))
  .await
  .expect("provision active db");
  let hang_entered = Rc::new(Cell::new(false));
  let hang_wake = Rc::new(Notify::new());
  let hang_hub = EngineHub::new(HangingPgAdapter {
    entered: Rc::clone(&hang_entered),
    wake: Rc::clone(&hang_wake),
  });
  let hang_args = ResourceArgs {
    caller: &caller,
    engine_id: EngineId::PG,
    namespace: "public",
    name: "half_db",
    config: b"{}",
    password: None,
  };
  box_fut(stage_suspended_provision(
    &plane,
    &hang_hub,
    &hang_args,
    &hang_entered,
    &hang_wake,
  ))
  .await;
  let staged = box_fut(plane.pending_retire_resources_of(tid))
    .await
    .expect("pending before shutdown");
  assert_eq!(staged.len(), 2);
  assert_eq!(
    box_fut(plane.resources_of(tid))
      .await
      .expect("active")
      .len(),
    1
  );
  box_fut(drain_shards_0_1(&kv, &mesh)).await;
  drop(plane);
  stop.trigger();
  box_fut(await_listener_li(&stop, handle_li))
    .await
    .expect("stop node1");
  drop((mesh, kv, obj));
  tid
}

async fn run_node2_recover(
  dir: &Path,
  cfg2: &DaemonCfg,
  roles2: ResolvedRoles,
  target_tid: TenantId,
) {
  let (stop, mesh, kv, obj, handle_li) = box_fut(boot_kv_node(cfg2, roles2)).await;
  let plane = TenantPlane::new(BoxedKv::new(kv.clone())).expect("plane2");
  assert_eq!(box_fut(mesh.lookup_shard_owner(1)).await, None);
  let (tx, rx) = mpmc::one_async();
  mesh
    .shard_ctrl_tx()
    .send(NodeShardCtrlCmd::Acquire {
      shard_id: 1,
      reply: tx,
    })
    .await
    .expect("send acq 1");
  let _ep = rx.recv().await.expect("recv acq").expect("acquire shard 1");
  let mut converged = false;
  for _ in 0..80 {
    if let Ok(pending) = box_fut(plane.pending_retire_resources_of(target_tid)).await
      && pending.len() == 1
    {
      converged = true;
      break;
    }
    sleep(Duration::from_millis(25)).await;
  }
  assert!(
    converged,
    "shard 1 acquisition must automatically retire the interrupted PROVISIONING resource"
  );
  let active = box_fut(plane.resources_of(target_tid))
    .await
    .expect("active after");
  assert_eq!(active.len(), 1);
  assert_eq!(active[0].name, "keep_db");
  let (tx2, rx2) = mpmc::one_async();
  mesh
    .shard_ctrl_tx()
    .send(NodeShardCtrlCmd::Acquire {
      shard_id: 1,
      reply: tx2,
    })
    .await
    .expect("send re-acq 1");
  let _ = rx2.recv().await.expect("recv re-acq").expect("re-acq ok");
  sleep(Duration::from_millis(50)).await;
  let pending = box_fut(plane.pending_retire_resources_of(target_tid))
    .await
    .expect("pending after re-acq");
  assert_eq!(pending.len(), 1);
  let active2 = box_fut(plane.resources_of(target_tid))
    .await
    .expect("active 2");
  assert_eq!(active2.len(), 1);
  drop(plane);

  let abort_src = AbortSource::new();
  abort_src.abort();
  let retire_calls = Rc::new(Cell::new(0));
  let hub = EngineHub::new(CountingRetirePgAdapter {
    retire_calls: Rc::clone(&retire_calls),
  });
  let kv_cell = Rc::new(OnceCell::<RemoteKvStore>::new());
  let kv_ready = Rc::new(Notify::new());
  let obj1 = box_fut(DiskObjStore::open_dir(DiskCfg::new(dir.join("n_obj"))))
    .await
    .expect("disk obj");
  let cache = box_fut(open_region_cache(
    current_driver(),
    RegionCfg::new(dir.join("n_cache"), 4, 4 * 1024 * 1024),
  ))
  .await
  .expect("region");
  let mgr = mesh
    .dispatch_for_core(
      0,
      NodeId::new(1),
      Rc::new(
        ShardMgr::new(
          NodeId::new(1),
          5_000,
          NodeObjStore::Local(LocalDiskObj::new(obj1), None),
          HybridCache::with_cfg(
            HybridCfg::new(4 * 1024 * 1024),
            cache,
            HybridAdmit::default(),
          ),
          HotCfg::default(),
        )
        .expect("shard mgr"),
      ),
    )
    .expect("dispatch")
    .mgr;
  let status = box_fut(recover_shard_resources_with_hub(
    ShardRecoveryArgs {
      shard_id: 1,
      core_idx: 0,
      mgr,
      kv_cell,
      kv_ready,
      stop: stop.clone(),
      abort: abort_src.token(),
    },
    &hub,
  ))
  .await;
  assert_eq!(status, ShardRecoveryStatus::Interrupted);
  assert_eq!(retire_calls.get(), 0);
  stop.trigger();
  box_fut(await_listener_li(&stop, handle_li))
    .await
    .expect("stop node2");
  drop((mesh, kv, obj));
}

#[test]
fn if110_shard_acquire_automatically_recovers_interrupted_resources_and_keeps_active() {
  let dir = unique_dir("acquire-recover");
  let peer1 = free_peer_block();
  let mut cfg1 = base_cfg(&dir);
  cfg1.engine.shared.node_id = Some(1);
  cfg1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg1.node.cluster_id = Some(1);
  cfg1.node.peer_listen = Some(peer1);
  cfg1.node.shard_count = Some(2);
  cfg1.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("roles1");
  let target_tid = Runtime::new()
    .expect("rt1")
    .block_on(box_fut(run_node1_stage(&cfg1, roles)));

  let peer2 = free_peer_block();
  let mut cfg2 = base_cfg(&dir);
  cfg2.engine.shared.node_id = Some(1);
  cfg2.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg2.node.cluster_id = Some(1);
  cfg2.node.peer_listen = Some(peer2);
  cfg2.node.shard_count = Some(2);
  cfg2.node.init_shard_li = Some(vec![0]);
  let roles2 = validate_node_roles(&cfg2, CompiledRoleMask::current(), &[]).expect("roles2");
  Runtime::new()
    .expect("rt2")
    .block_on(box_fut(run_node2_recover(&dir, &cfg2, roles2, target_tid)));
  let _ = fs::remove_dir_all(&dir);
}
