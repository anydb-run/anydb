//! End-to-end `IF110` checks for pure-data-node deferral, late gateway recovery,
//! >3-page bounded queues, inter-page drain/cancellation, and same-shard re-entry.

use core::{cell::Cell, time::Duration};
use std::{fs, rc::Rc};

use anydb_catalog::MeshLockWake;
use anydb_obj_s3::{S3BucketAdapter, key::cleanup_bucket_key};
use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgEngineAdapter, SharedEngineCfg};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{
  AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub,
  ProvisionReq, ProvisionRes, RetireReq, TenantResult, TriggerCtx,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    bootstrap::await_listener_li,
    engine_hub::{ControlPlaneResourceCursor, recover_control_plane_resources_pass},
    pg::spawn_gc_recovery_task,
  },
};
use anydb_tenant::{RESOURCE_ACTIVE, RESOURCE_RECOVERY_PAGE_LIMIT, ResourceArgs, TenantPlane};
use hio::{Runtime, time::sleep};
use hio_sync::{AbortSource, Notify};

#[path = "e2e_deferred/reentry.rs"]
mod reentry;

use super::{
  super::shared::{base_cfg, free_peer_block, unique_dir},
  support::{
    BoxedKv, HangingPgAdapter, HangingS3Adapter, boot_kv_node, box_fut, find_shard1_tenant,
    read_resource_quota, resource_probe_key, seed_three_plus_pages_mixed,
    stage_suspended_provision,
  },
};

#[derive(Clone)]
pub(super) struct InterPageAbortPgAdapter {
  pub(super) retire_calls: Rc<Cell<usize>>,
  pub(super) abort_after_calls: usize,
  pub(super) abort_src: Rc<AbortSource>,
}

impl EngineAdapterSpi for InterPageAbortPgAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    anydb_pg_engine::PgEngineAdapter::validate_resource_name(name)
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    anydb_pg_engine::PgEngineAdapter::parse_config(bytes)
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    anydb_pg_engine::PgEngineAdapter::encode_credential(kind, bytes)
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    let calls = self.retire_calls.get() + 1;
    self.retire_calls.set(calls);
    if calls >= self.abort_after_calls {
      self.abort_src.abort();
    }
    Ok(())
  }
}

/// Sorted ids of all active resources owned by `tid`.
pub(super) async fn active_ids_of(plane: &TenantPlane<BoxedKv>, tid: TenantId) -> Vec<u64> {
  let mut ids = box_fut(plane.resources_of(tid))
    .await
    .expect("active resources")
    .into_iter()
    .map(|rec| rec.resource_id)
    .collect::<Vec<_>>();
  ids.sort_unstable();
  ids
}

struct SmallMixedSeed {
  active_cnt: usize,
  interrupted_s3_ids: Vec<u64>,
  interrupted_pg_cnt: usize,
}

/// Seeds two active resources, one interrupted provisioning per engine, and returns their ids.
async fn seed_small_mixed(plane: &TenantPlane<BoxedKv>, tid: TenantId) -> SmallMixedSeed {
  let caller_pg = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p1"),
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let caller_s3 = AuthSession {
    engine_id: EngineId::S3,
    ..caller_pg.clone()
  };
  let real_hub = EngineHub::new(PgEngineAdapter).with(S3BucketAdapter);
  for (caller, engine_id, namespace, name) in [
    (&caller_pg, EngineId::PG, "public", "keep-db"),
    (&caller_s3, EngineId::S3, "s3", "keep-bucket"),
  ] {
    box_fut(plane.provision_resource(
      &real_hub,
      &ResourceArgs {
        caller,
        namespace,
        engine_id,
        name,
        config: b"{}",
        password: None,
      },
    ))
    .await
    .expect("provision active resource");
  }

  let pg_entered = Rc::new(Cell::new(false));
  let pg_wake = Rc::new(Notify::new());
  let hang_pg_hub = EngineHub::new(HangingPgAdapter {
    entered: Rc::clone(&pg_entered),
    wake: Rc::clone(&pg_wake),
  });
  box_fut(stage_suspended_provision(
    plane,
    &hang_pg_hub,
    &ResourceArgs {
      caller: &caller_pg,
      namespace: "public",
      engine_id: EngineId::PG,
      name: "half-db",
      config: b"{}",
      password: None,
    },
    &pg_entered,
    &pg_wake,
  ))
  .await;

  let s3_entered = Rc::new(Cell::new(false));
  let s3_wake = Rc::new(Notify::new());
  let hang_s3_hub = EngineHub::new(HangingS3Adapter {
    entered: Rc::clone(&s3_entered),
    wake: Rc::clone(&s3_wake),
  });
  box_fut(stage_suspended_provision(
    plane,
    &hang_s3_hub,
    &ResourceArgs {
      caller: &caller_s3,
      namespace: "s3",
      engine_id: EngineId::S3,
      name: "half-bucket",
      config: b"",
      password: None,
    },
    &s3_entered,
    &s3_wake,
  ))
  .await;

  let pending = box_fut(plane.pending_retire_resources_of(tid))
    .await
    .expect("pending seeded resources");
  let interrupted_s3_ids = pending
    .iter()
    .filter(|row| row.engine_id == EngineId::S3.get() && row.state != RESOURCE_ACTIVE)
    .map(|row| row.resource_id)
    .collect::<Vec<_>>();
  assert_eq!(interrupted_s3_ids.len(), 1);
  SmallMixedSeed {
    active_cnt: 2,
    interrupted_s3_ids,
    interrupted_pg_cnt: 1,
  }
}

#[test]
fn if110_pure_data_node_and_late_gateway_recover_across_three_pages() {
  let dir = unique_dir("pure-late-gw");
  let peer1 = free_peer_block();
  let mut cfg1 = base_cfg(&dir);
  cfg1.engine.shared.node_id = Some(1);
  cfg1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg1.node.cluster_id = Some(1);
  cfg1.node.peer_listen = Some(peer1);
  cfg1.node.shard_count = Some(2);
  cfg1.node.init_shard_li = Some(vec![0, 1]);
  let roles1 = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("roles1");

  Runtime::new().expect("rt").block_on(box_fut(async move {
    let (stop1, mesh1, kv1, obj1, handle_li1) = box_fut(boot_kv_node(&cfg1, roles1)).await;
    let boxed1 = BoxedKv::new(kv1.clone());
    let stats1 = Rc::clone(&boxed1.stats);
    let plane1 = TenantPlane::new(boxed1).expect("plane1");
    box_fut(plane1.bootstrap_root(EngineMask::ALL))
      .await
      .expect("bootstrap root");
    let tid = box_fut(find_shard1_tenant(&plane1, &kv1, "t-if110-e2e")).await;

    let seeded = box_fut(seed_three_plus_pages_mixed(&plane1, tid)).await;
    assert!(seeded.interrupted_pg_cnt >= 10 && seeded.interrupted_s3_cnt >= 10);
    let total_seeded = seeded.active_cnt + seeded.interrupted_s3_cnt + seeded.interrupted_pg_cnt;
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      total_seeded as u64
    );
    let expected_active_ids = box_fut(active_ids_of(&plane1, tid)).await;
    assert_eq!(expected_active_ids.len(), seeded.active_cnt);
    let interrupted_s3_ids = box_fut(plane1.pending_retire_resources_of(tid))
      .await
      .expect("pending before recovery")
      .into_iter()
      .filter(|row| row.engine_id == EngineId::S3.get() && row.state != RESOURCE_ACTIVE)
      .map(|row| row.resource_id)
      .collect::<Vec<_>>();
    assert_eq!(interrupted_s3_ids.len(), seeded.interrupted_s3_cnt);

    // Phase 1: storage-only hub (S3BucketAdapter only, no PG) recovers all S3 buckets across
    // >3 pages while deferring PG items without retiring any active resource.
    stats1.reset();
    let pure_kv_hub = EngineHub::new(S3BucketAdapter);
    let mut pure_cursor = ControlPlaneResourceCursor::default();
    let mut any_deferred = false;
    let mut completed = false;
    for _ in 0..16 {
      let res_pass = box_fut(recover_control_plane_resources_pass(
        &plane1,
        &pure_kv_hub,
        &mut pure_cursor,
        8,
        || false,
      ))
      .await;
      any_deferred |= res_pass.has_deferred;
      if res_pass.completed() {
        completed = true;
        break;
      }
    }
    assert!(
      completed,
      "bounded passes must finish the whole control-plane sweep"
    );
    assert!(any_deferred, "unregistered PG items must remain deferred");
    assert!(
      stats1.mutating_txns.get() > 0,
      "S3 recovery must mutate resource rows"
    );
    assert!(
      stats1.max_limit.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "scan limit {} exceeded 1 page {}",
      stats1.max_limit.get(),
      RESOURCE_RECOVERY_PAGE_LIMIT
    );
    assert!(
      stats1.max_batch_items.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "peak queue {} exceeded 1 page {}",
      stats1.max_batch_items.get(),
      RESOURCE_RECOVERY_PAGE_LIMIT
    );
    assert!(stats1.scan_cnt.get() >= 4, "must span > 3 pages");
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      (seeded.active_cnt + seeded.interrupted_pg_cnt) as u64
    );
    assert_eq!(
      box_fut(active_ids_of(&plane1, tid)).await,
      expected_active_ids,
      "S3 recovery must preserve every active resource"
    );
    assert_eq!(
      box_fut(plane1.pending_retire_resources_of(tid))
        .await
        .expect("pending after s3")
        .len(),
      seeded.active_cnt + seeded.interrupted_pg_cnt
    );
    for id in &interrupted_s3_ids {
      assert!(
        box_fut(kv1.get(&cleanup_bucket_key(*id), None, None))
          .await
          .expect("read bucket cleanup marker")
          .is_some(),
        "recovery must hand S3 bucket {id} to the real cleanup executor"
      );
    }

    // Phase 2: late independent gateway / control-plane node arrives WITHOUT stealing Shard 1's
    // lease and WITHOUT manual recover_resources invocation, finishing deferred PG items via GC task.
    assert_eq!(
      box_fut(mesh1.lookup_shard_owner(1)).await,
      Some(0),
      "core 0 must hold shard 1"
    );
    let pg_cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        node_id: Some(2),
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let wake = Rc::new(MeshLockWake::new().expect("lock wake"));
    let boxed_gw = BoxedKv::new(kv1.clone());
    let gw_stats = Rc::clone(&boxed_gw.stats);
    let gw_plane = Rc::new(TenantPlane::new(boxed_gw.clone()).expect("gw plane"));
    let ctrl_engine = Rc::new(
      EngineCtx::from_backend_with_wake_and_plane(boxed_gw, gw_plane, &pg_cfg, 2, wake)
        .expect("ctrl engine"),
    );
    let keyspace_id = ctrl_engine.probe().keyspace.id().get();
    let owner = ctrl_engine.gc_lease_owner_id();
    let _lease = box_fut(ctrl_engine.probe().kv.acquire_gc_lease(
      keyspace_id,
      owner,
      1,
      600_000,
      anydb_base::TimeoutBudget::empty(),
    ))
    .await
    .expect("acquire gc lease")
    .expect("gc lease granted");
    let gw_stop = anydb_net::Shutdown::new();
    let _ = spawn_gc_recovery_task(Rc::clone(&ctrl_engine), &gw_stop);

    let mut converged = false;
    for _ in 0..160 {
      if let Ok(pending) = box_fut(plane1.pending_retire_resources_of(tid)).await
        && pending.len() == seeded.active_cnt
      {
        converged = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      converged,
      "late gateway GC recovery must retire all deferred PG items without manual recovery calls"
    );
    gw_stop.trigger();
    assert_eq!(
      box_fut(mesh1.lookup_shard_owner(1)).await,
      Some(0),
      "core 0 must hold shard 1"
    );
    assert!(
      gw_stats.max_limit.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "late gateway scan limit {} exceeded 1 page {}",
      gw_stats.max_limit.get(),
      RESOURCE_RECOVERY_PAGE_LIMIT
    );
    assert!(
      gw_stats.max_batch_items.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "late gateway peak queue {} exceeded 1 page {}",
      gw_stats.max_batch_items.get(),
      RESOURCE_RECOVERY_PAGE_LIMIT
    );
    assert!(
      gw_stats.scan_cnt.get() >= 4,
      "late gateway must span > 3 pages, saw {}",
      gw_stats.scan_cnt.get()
    );
    assert_eq!(
      box_fut(active_ids_of(&plane1, tid)).await,
      expected_active_ids,
      "late gateway recovery must preserve every active resource"
    );
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      seeded.active_cnt as u64
    );

    // Phase 3: pure data node re-check now observes Complete with 0 further deferrals or quota delta.
    let mut check_cursor = ControlPlaneResourceCursor::default();
    let mut again = 0_usize;
    let mut still_deferred = false;
    let mut done = false;
    for _ in 0..16 {
      let res_pass = box_fut(recover_control_plane_resources_pass(
        &plane1,
        &pure_kv_hub,
        &mut check_cursor,
        8,
        || false,
      ))
      .await;
      again = again.saturating_add(res_pass.recovered);
      still_deferred |= res_pass.has_deferred;
      if res_pass.completed() {
        done = true;
        break;
      }
    }
    assert!(done, "re-check sweep must complete");
    assert!(!still_deferred);
    assert_eq!(again, 0);
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid)).await,
      seeded.active_cnt as u64
    );

    drop((ctrl_engine, plane1));
    stop1.trigger();
    box_fut(await_listener_li(&stop1, handle_li1))
      .await
      .expect("stop node1");
    drop((mesh1, kv1, obj1));
  }));

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if110_recovery_before_register_matches_register_first_with_identical_grants() {
  let dir = unique_dir("register-order");
  let peer1 = free_peer_block();
  let mut cfg1 = base_cfg(&dir);
  cfg1.engine.shared.node_id = Some(1);
  cfg1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg1.node.cluster_id = Some(1);
  cfg1.node.peer_listen = Some(peer1);
  cfg1.node.shard_count = Some(2);
  cfg1.node.init_shard_li = Some(vec![0, 1]);
  let roles1 = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("roles1");

  Runtime::new().expect("rt").block_on(box_fut(async move {
    let (stop1, mesh1, kv1, obj1, handle_li1) = box_fut(boot_kv_node(&cfg1, roles1)).await;
    let plane = TenantPlane::new(BoxedKv::new(kv1.clone())).expect("plane");
    box_fut(plane.bootstrap_root(EngineMask::ALL))
      .await
      .expect("bootstrap root");
    let tid_before = box_fut(find_shard1_tenant(&plane, &kv1, "t-if110-before")).await;
    let tid_first = box_fut(find_shard1_tenant(&plane, &kv1, "t-if110-first")).await;

    let seed_before = box_fut(seed_small_mixed(&plane, tid_before)).await;
    let seed_first = box_fut(seed_small_mixed(&plane, tid_first)).await;
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid_before)).await,
      (seed_before.active_cnt
        + seed_before.interrupted_s3_ids.len()
        + seed_before.interrupted_pg_cnt) as u64
    );
    let lease_before = kv1
      .shard_fence(&resource_probe_key(tid_before))
      .expect("fence before ordering");
    let lease_first = kv1
      .shard_fence(&resource_probe_key(tid_first))
      .expect("fence first ordering");
    assert_eq!(lease_before.shard.0, 1);
    assert_eq!(lease_first.shard.0, 1);
    assert_eq!(
      lease_before.epoch.0, lease_first.epoch.0,
      "both tenants must share the same live shard lease grant"
    );
    let active_before = box_fut(active_ids_of(&plane, tid_before)).await;
    let active_first = box_fut(active_ids_of(&plane, tid_first)).await;
    assert_eq!(active_before.len(), seed_before.active_cnt);
    assert_eq!(active_first.len(), seed_first.active_cnt);

    // Recovery-before-register: the storage-only hub retires S3 rows, defers PG rows, and hands
    // the bucket to the real cleanup executor without touching active rows or the shard grant.
    let storage_hub = EngineHub::new(S3BucketAdapter);
    assert!(!storage_hub.is_registered(EngineId::PG));
    let (recovered_s3, deferred) =
      box_fut(plane.recover_resources_report_until(&storage_hub, tid_before, || false))
        .await
        .expect("recovery before engine registration");
    assert_eq!(recovered_s3, seed_before.interrupted_s3_ids.len());
    assert!(deferred, "unregistered PG row must stay deferred");
    assert_eq!(
      box_fut(read_resource_quota(&kv1, tid_before)).await,
      (seed_before.active_cnt + seed_before.interrupted_pg_cnt) as u64
    );
    assert_eq!(
      box_fut(active_ids_of(&plane, tid_before)).await,
      active_before
    );

    // The capable hub registers later and re-drives the same deferred row by original identity.
    let full_hub = EngineHub::new(PgEngineAdapter).with(S3BucketAdapter);
    let (recovered_pg, deferred) =
      box_fut(plane.recover_resources_report_until(&full_hub, tid_before, || false))
        .await
        .expect("recovery after engine registration");
    assert_eq!(recovered_pg, seed_before.interrupted_pg_cnt);
    assert!(!deferred);

    // Register-first: the capable hub is present before the sweep begins.
    let (recovered_first, deferred) =
      box_fut(plane.recover_resources_report_until(&full_hub, tid_first, || false))
        .await
        .expect("register-first recovery");
    assert_eq!(
      recovered_first,
      seed_first.interrupted_s3_ids.len() + seed_first.interrupted_pg_cnt
    );
    assert!(!deferred);

    // Both orderings converge to the same grants, quota, active set, and pending rows.
    for (tid, seed, active_ids) in [
      (tid_before, &seed_before, &active_before),
      (tid_first, &seed_first, &active_first),
    ] {
      assert_eq!(
        box_fut(read_resource_quota(&kv1, tid)).await,
        seed.active_cnt as u64
      );
      assert_eq!(&box_fut(active_ids_of(&plane, tid)).await, active_ids);
      assert_eq!(
        box_fut(plane.pending_retire_resources_of(tid))
          .await
          .expect("pending after recovery")
          .len(),
        seed.active_cnt
      );
      for id in &seed.interrupted_s3_ids {
        assert!(
          box_fut(kv1.get(&cleanup_bucket_key(*id), None, None))
            .await
            .expect("read bucket cleanup marker")
            .is_some(),
          "recovery must hand S3 bucket {id} to the real cleanup executor"
        );
      }
    }

    let lease_before_after = kv1
      .shard_fence(&resource_probe_key(tid_before))
      .expect("fence after ordering");
    let lease_first_after = kv1
      .shard_fence(&resource_probe_key(tid_first))
      .expect("fence after first ordering");
    assert_eq!(lease_before_after.shard, lease_before.shard);
    assert_eq!(lease_before_after.epoch, lease_before.epoch);
    assert_eq!(lease_first_after.shard, lease_first.shard);
    assert_eq!(lease_first_after.epoch, lease_first.epoch);
    assert_eq!(lease_before_after.epoch, lease_first_after.epoch);
    assert_eq!(box_fut(mesh1.lookup_shard_owner(1)).await, Some(0));

    // Repeating either recovery ordering releases zero additional quota.
    for tid in [tid_before, tid_first] {
      let (again, deferred) =
        box_fut(plane.recover_resources_report_until(&full_hub, tid, || false))
          .await
          .expect("repeat recovery");
      assert_eq!(again, 0);
      assert!(!deferred);
    }

    drop(plane);
    stop1.trigger();
    box_fut(await_listener_li(&stop1, handle_li1))
      .await
      .expect("stop node1");
    drop((mesh1, kv1, obj1));
  }));

  let _ = fs::remove_dir_all(&dir);
}
