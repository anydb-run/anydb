//! End-to-end `DROP ORG` recovery over PG databases, S3 resources and node engine hubs.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, RoleId, TimeoutBudget};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_net::Shutdown;
use anydb_pg_engine::AnyDbConfig;
use anydb_rel_sys::{GlobalRouteRow, GlobalRouteRowKey, ResourceRow};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{TenantDestroySpi, TenantErr};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, SchemaId, TenantId};
use anydb_srv::server::pg::resume_org_destroy_loop;
use anydb_tenant::{Error as TenantError, RESOURCE_ACTIVE, RESOURCE_RETIRED, TenantPlane};
use hio::{MockRuntime, spawn_local};
use hio_exec::{sleep, timeout};

use super::{TestResult, has_pending_retire, support};

// An unregistered open engine id that no feature registers in `node_engine_hub()`.
const UNREGISTERED_ENGINE: EngineId = EngineId::new(EngineId::REGISTER_MAX);

async fn retire_marker_token<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  tenant: TenantId,
) -> Result<Option<u64>, Box<dyn error::Error>> {
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      GlobalRouteRow::TABLE,
    )
    .await?;
  let row = GlobalRouteRow::get(
    &txn,
    &GlobalRouteRowKey {
      route_key: format!("retire_done:{:020}", tenant.get()),
    },
  )
  .await?;
  txn.rollback().await?;
  Ok(row.map(|r| r.resource_id))
}

async fn set_blocking_resource(
  plane: &TenantPlane<ScopedMemKvStore>,
  tenant: TenantId,
  state: u8,
) -> TestResult {
  let mut txn = plane
    .rel()
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      ResourceRow::TABLE,
    )
    .await?;
  ResourceRow::put(
    &mut txn,
    &ResourceRow {
      tenant_id: tenant.get(),
      resource_id: tenant.get(),
      engine_id: UNREGISTERED_ENGINE.get(),
      namespace: "default".into(),
      name: "blocked".into(),
      incarnation: 1,
      state,
      ..Default::default()
    },
  )
  .await?;
  txn.commit().await?;
  Ok(())
}

#[cfg(any(feature = "role-kv", feature = "role-s3"))]
mod with_s3 {
  use anydb_base::{TimeoutCeiling, Tso};
  use anydb_mock_kv::spi::MockKvCluster;
  use anydb_obj_s3::key::{cleanup_bucket_key, object_current_key};
  use anydb_pg_engine::{AnyDbBuilder, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
  use anydb_pg_proto::SqlSessionSpi;
  use anydb_spi_kv::KvTxn;
  use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
  use anydb_spi_type::PrincipalId;
  use anydb_srv::{
    config,
    server::{self, engine_hub::node_engine_hub, pg::spawn_gc_recovery_task},
  };
  use anydb_tenant::ResourceArgs;
  use clap_args::clap::Command;
  use hio::Runtime;
  use hio_sync::AbortSource;

  use super::*;
  use crate::support::IntoPgCfg;

  async fn provision_s3<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
    tenant: TenantId,
    bucket: &str,
  ) -> Result<u64, Box<dyn error::Error>> {
    let hub = node_engine_hub();
    let caller = AuthSession {
      tenant_id: tenant,
      principal_id: PrincipalId::new(1).ok_or("principal id must be non-zero")?,
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let record = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &caller,
          namespace: "default",
          engine_id: EngineId::S3,
          name: bucket,
          config: b"",
          password: None,
        },
      )
      .await?;
    Ok(record.resource_id)
  }

  async fn put_raw_kv(store: &ScopedMemKvStore, key: Vec<u8>, val: Vec<u8>) -> TestResult {
    let fence = store.shard_fence(&key)?;
    let mut txn = store.begin(None).await?;
    txn.put(key, val)?;
    let _ = txn.commit(&[fence], None).await?;
    Ok(())
  }

  #[test]
  fn drop_org_with_pg_and_s3_resumes_after_serve_restart() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
        "anydbd",
        "--pg-plain-listen",
        "127.0.0.1:0",
        "--admin-listen",
        "127.0.0.1:0",
        "--valkey-enabled",
        "false",
        "--mariadb-enabled",
        "false",
        "--oracle-enabled",
        "false",
      ])?;
      let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
      let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
      let engine = instance.engine_handle();
      let plane = engine.tenant_plane();
      plane
        .mutate_tenant(TenantId::ROOT, TenantId::ROOT, |meta| {
          meta.engine_mask = EngineMask::ALL.raw();
        })
        .await?;
      let (admin_org, admin_db, admin_role) = engine
        .seed("org_admin", "admin_db", "admin", TimeoutCeiling::default())
        .await?;
      let (parent_org, parent_db, _) = engine
        .seed(
          "org_parent",
          "parent_db",
          "parent",
          TimeoutCeiling::default(),
        )
        .await?;
      let parent_tid = TenantId::new(parent_org.tenant_id).ok_or("parent tenant id")?;
      let (unrelated_org, unrelated_db, _) = engine
        .seed(
          "org_unrelated",
          "unrelated_db",
          "unrelated",
          TimeoutCeiling::default(),
        )
        .await?;
      let unrelated_tid = TenantId::new(unrelated_org.tenant_id).ok_or("unrelated tenant id")?;
      let parent_bucket = provision_s3(plane, parent_tid, "org-parent-bucket").await?;
      let unrelated_bucket = provision_s3(plane, unrelated_tid, "org-unrelated-bucket").await?;
      let object_key = object_current_key(parent_bucket, "kept-object");
      put_raw_kv(plane.store(), object_key.clone(), b"live-object".to_vec()).await?;
      let old_token = plane.prepare_tenant_destroy(parent_tid, None).await?;
      let mut admin_sess = EmbedSqlSession::new(
        Rc::clone(&engine),
        try_auth_lookup(admin_org, admin_db, admin_role)?.identity,
      );
      let abort = AbortSource::new();
      let drop_err = admin_sess
        .execute_simple(
          "DROP ORG org_parent;",
          TimeoutBudget::empty(),
          &abort.token(),
        )
        .await
        .err()
        .ok_or("DROP ORG must fail without the S3 adapter in exec_drop_org")?;
      assert!(
        drop_err.message.contains("engine is not registered"),
        "unexpected DROP ORG diagnostic: {}",
        drop_err.message
      );
      let budget = TimeoutBudget::empty();
      assert!(plane.load_tenant(parent_tid).await?.is_some());
      assert!(
        engine
          .probe()
          .kv
          .get_database(OrgId::new(parent_org.tenant_id), parent_db.db_id, budget)
          .await?
          .is_some()
      );
      assert!(matches!(
        plane
          .finish_tenant_destroy(parent_tid, old_token, None)
          .await,
        Err(TenantErr::Conflict)
      ));
      assert!(plane.load_tenant(parent_tid).await?.is_some());
      assert!(
        engine
          .probe()
          .kv
          .get_database(OrgId::new(parent_org.tenant_id), parent_db.db_id, budget)
          .await?
          .is_some(),
        "stale token must not drop PG databases"
      );
      let new_token = retire_marker_token(plane, parent_tid)
        .await?
        .ok_or("pending retire marker")?;
      assert_ne!(new_token, old_token);
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(parent_bucket), None, None)
          .await?
          .is_none()
      );
      let pg_cfg = cfg.engine.clone().into_pg_cfg();
      let node2_engine = support::clone_node(&engine, &pg_cfg, 2)?;
      drop(instance);
      let instance2: support::MockInstance = AnyDbBuilder::new(pg_cfg)
        .build_with_engine(node2_engine, Tso::ZERO)
        .await?;
      let stop = Shutdown::new();
      let trigger = stop.clone();
      let opener_cluster = cluster;
      let serve = spawn_local(async move {
        server::serve_instance(
          cfg,
          instance2,
          trigger,
          move |engine: Rc<support::MockEngine>| {
            Ok(support::opener(engine, opener_cluster.clone()))
          },
          support::hook,
          support::NoModuleListener,
        )
        .await
      });
      let deadline = Instant::now() + Duration::from_secs(20);
      while has_pending_retire(plane, parent_tid).await {
        assert!(
          Instant::now() < deadline,
          "restart did not resume the pending DROP ORG task"
        );
        sleep(Duration::from_millis(10)).await;
      }
      stop.trigger();
      serve.await.map_err(|err| err.to_string())??;
      assert!(plane.load_tenant(parent_tid).await?.is_none());
      assert!(
        engine
          .probe()
          .kv
          .get_database(OrgId::new(parent_org.tenant_id), parent_db.db_id, budget)
          .await?
          .is_none(),
        "restart recovery must drop org_parent databases"
      );
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(parent_bucket), None, None)
          .await?
          .is_some(),
        "S3 retirement must publish the cleanup bucket marker"
      );
      let kept_object = plane
        .store()
        .get(&object_key, None, None)
        .await?
        .ok_or("object metadata must survive S3 retirement for async bucket GC")?;
      assert_eq!(kept_object, b"live-object");
      plane
        .finish_tenant_destroy(parent_tid, new_token, None)
        .await?;
      assert!(matches!(
        plane
          .finish_tenant_destroy(parent_tid, old_token, None)
          .await,
        Err(TenantErr::Conflict)
      ));
      assert!(plane.load_tenant(unrelated_tid).await?.is_some());
      assert!(
        engine
          .probe()
          .kv
          .get_database(
            OrgId::new(unrelated_org.tenant_id),
            unrelated_db.db_id,
            budget
          )
          .await?
          .is_some()
      );
      assert_eq!(
        plane
          .pending_retire_resources_of(unrelated_tid)
          .await?
          .len(),
        1
      );
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(unrelated_bucket), None, None)
          .await?
          .is_none()
      );
      assert_eq!(retire_marker_token(plane, unrelated_tid).await?, None);
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
    Ok(())
  }

  #[test]
  fn drop_org_parent_child_with_pg_and_s3_resumes_descendant_first_after_restart() -> TestResult {
    MockRuntime::new()?.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let plane = engine.tenant_plane();
      plane.bootstrap_root(EngineMask::ALL).await?;
      let (admin_org, admin_db, admin_role) = engine
        .seed("org_admin", "admin_db", "admin", TimeoutCeiling::default())
        .await?;
      let (parent_org, parent_db, _) = engine
        .seed(
          "org_parent",
          "parent_db",
          "parent",
          TimeoutCeiling::default(),
        )
        .await?;
      let parent_tid = TenantId::new(parent_org.tenant_id).ok_or("parent tenant id")?;
      let child = plane
        .create_tenant(TenantId::ROOT, parent_tid, "org_child", None)
        .await?;
      let child_tid = TenantId::new(child.tenant_id).ok_or("child tenant id")?;
      let child_db = engine
        .ensure_database(OrgId::new(child.tenant_id), "child_db", RoleId::new(1))
        .await?;
      let (unrelated_org, unrelated_db, _) = engine
        .seed(
          "org_unrelated",
          "unrelated_db",
          "unrelated",
          TimeoutCeiling::default(),
        )
        .await?;
      let unrelated_tid = TenantId::new(unrelated_org.tenant_id).ok_or("unrelated tenant id")?;
      let parent_bucket = provision_s3(plane, parent_tid, "org-parent-bucket").await?;
      let child_bucket = provision_s3(plane, child_tid, "org-child-bucket").await?;
      let unrelated_bucket = provision_s3(plane, unrelated_tid, "org-unrelated-bucket").await?;
      let old_token = plane.prepare_tenant_destroy(parent_tid, None).await?;
      let mut admin_sess = EmbedSqlSession::new(
        Rc::clone(&engine),
        try_auth_lookup(admin_org, admin_db, admin_role)?.identity,
      );
      let abort = AbortSource::new();
      let drop_err = admin_sess
        .execute_simple(
          "DROP ORG org_parent;",
          TimeoutBudget::empty(),
          &abort.token(),
        )
        .await
        .err()
        .ok_or("DROP ORG must defer while exec_drop_org lacks an S3 adapter")?;
      assert!(
        drop_err.message.contains("engine is not registered"),
        "unexpected DROP ORG diagnostic: {}",
        drop_err.message
      );
      let budget = TimeoutBudget::empty();
      for (tid, org_id, db_id) in [
        (parent_tid, parent_org.tenant_id, parent_db.db_id),
        (child_tid, child.tenant_id, child_db.db_id),
        (unrelated_tid, unrelated_org.tenant_id, unrelated_db.db_id),
      ] {
        assert!(plane.load_tenant(tid).await?.is_some());
        assert!(
          engine
            .probe()
            .kv
            .get_database(OrgId::new(org_id), db_id, budget)
            .await?
            .is_some()
        );
      }
      assert_eq!(
        plane.pending_retire_resources_of(parent_tid).await?.len(),
        1
      );
      assert_eq!(plane.pending_retire_resources_of(child_tid).await?.len(), 1);
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(parent_bucket), None, None)
          .await?
          .is_none()
      );
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(child_bucket), None, None)
          .await?
          .is_none()
      );
      assert!(matches!(
        plane
          .finish_tenant_destroy(parent_tid, old_token, None)
          .await,
        Err(TenantErr::Conflict)
      ));
      let new_token = retire_marker_token(plane, parent_tid)
        .await?
        .ok_or("parent pending retire marker")?;
      assert_ne!(new_token, old_token);
      let node2 = Rc::new(support::clone_node(&engine, &cfg, 2)?);
      let keyspace = node2.probe().keyspace.id().get();
      let owner = node2.gc_lease_owner_id();
      let _lease = node2
        .probe()
        .kv
        .acquire_gc_lease(keyspace, owner, 1, 600_000, budget)
        .await?
        .ok_or("acquire node 2 GC lease")?;
      let stop = Shutdown::new();
      let _ = spawn_gc_recovery_task(Rc::clone(&node2), &stop);
      let deadline = Instant::now() + Duration::from_secs(60);
      let mut observed_child_first = false;
      while has_pending_retire(plane, parent_tid).await
        || plane.load_tenant(parent_tid).await?.is_some()
        || plane.load_tenant(child_tid).await?.is_some()
      {
        assert!(
          Instant::now() < deadline,
          "restarted node did not retire the parent/child subtree"
        );
        let child_alive = plane.load_tenant(child_tid).await?.is_some();
        let parent_alive = plane.load_tenant(parent_tid).await?.is_some();
        assert!(
          parent_alive || !child_alive,
          "parent tenant retired before its descendant"
        );
        if !child_alive && parent_alive {
          assert!(
            plane
              .store()
              .get(&cleanup_bucket_key(child_bucket), None, None)
              .await?
              .is_some()
          );
          assert!(
            plane
              .store()
              .get(&cleanup_bucket_key(parent_bucket), None, None)
              .await?
              .is_none()
          );
          assert!(
            engine
              .probe()
              .kv
              .get_database(OrgId::new(parent_org.tenant_id), parent_db.db_id, budget)
              .await?
              .is_some()
          );
          observed_child_first = true;
        }
        sleep(Duration::from_millis(20)).await;
      }
      stop.trigger();
      assert!(
        observed_child_first,
        "expected descendant retirement before parent retirement"
      );
      assert!(plane.load_tenant(parent_tid).await?.is_none());
      assert!(plane.load_tenant(child_tid).await?.is_none());
      assert!(
        engine
          .probe()
          .kv
          .get_database(OrgId::new(parent_org.tenant_id), parent_db.db_id, budget)
          .await?
          .is_none()
      );
      assert!(
        engine
          .probe()
          .kv
          .get_database(OrgId::new(child.tenant_id), child_db.db_id, budget)
          .await?
          .is_none()
      );
      for bucket in [parent_bucket, child_bucket] {
        assert!(
          plane
            .store()
            .get(&cleanup_bucket_key(bucket), None, None)
            .await?
            .is_some()
        );
      }
      plane
        .finish_tenant_destroy(parent_tid, new_token, None)
        .await?;
      assert!(matches!(
        plane
          .finish_tenant_destroy(parent_tid, old_token, None)
          .await,
        Err(TenantErr::Conflict)
      ));
      assert!(plane.load_tenant(unrelated_tid).await?.is_some());
      assert!(
        engine
          .probe()
          .kv
          .get_database(
            OrgId::new(unrelated_org.tenant_id),
            unrelated_db.db_id,
            budget
          )
          .await?
          .is_some()
      );
      assert_eq!(
        plane
          .pending_retire_resources_of(unrelated_tid)
          .await?
          .len(),
        1
      );
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(unrelated_bucket), None, None)
          .await?
          .is_none()
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
  }

  #[test]
  fn resume_without_engine_ctx_retires_s3_subtree_via_node_engine_hub() -> TestResult {
    MockRuntime::new()?.block_on(Box::pin(async {
      let kv = MockKvCluster::new().scoped_by_name("anydb")?;
      let plane = TenantPlane::new(kv.clone())?;
      plane.bootstrap_root(EngineMask::ALL).await?;
      let parent = plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "s3_parent", None)
        .await?;
      let parent_tid = TenantId::new(parent.tenant_id).ok_or("parent tenant id")?;
      let child = plane
        .create_tenant(TenantId::ROOT, parent_tid, "s3_child", None)
        .await?;
      let child_tid = TenantId::new(child.tenant_id).ok_or("child tenant id")?;
      let parent_bucket = provision_s3(&plane, parent_tid, "s3-parent-bucket").await?;
      let child_bucket = provision_s3(&plane, child_tid, "s3-child-bucket").await?;
      let _token = plane.prepare_tenant_destroy(parent_tid, None).await?;
      let stop = Shutdown::new();
      let cold_plane = TenantPlane::new(kv)?;
      timeout(
        Duration::from_secs(5),
        resume_org_destroy_loop(
          cold_plane,
          None::<Rc<EngineCtx<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>>>,
          &stop,
          Duration::from_millis(5),
          Duration::from_millis(20),
        ),
      )
      .await
      .map_err(|_| "resume loop timed out")?;
      assert!(plane.load_tenant(parent_tid).await?.is_none());
      assert!(plane.load_tenant(child_tid).await?.is_none());
      for bucket in [parent_bucket, child_bucket] {
        assert!(
          plane
            .store()
            .get(&cleanup_bucket_key(bucket), None, None)
            .await?
            .is_some()
        );
      }
      assert!(
        plane
          .pending_retire_resources_of(parent_tid)
          .await?
          .is_empty()
      );
      assert!(
        plane
          .pending_retire_resources_of(child_tid)
          .await?
          .is_empty()
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
  }
}

#[test]
fn unregistered_engine_and_stale_token_preserve_pg_databases() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(AnyDbConfig::default())?);
    let plane = engine.tenant_plane();
    plane.bootstrap_root(EngineMask::ALL).await?;
    let victim = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "unreg_victim", None)
      .await?;
    let victim_tid = TenantId::new(victim.tenant_id).ok_or("victim tenant id")?;
    let victim_db = engine
      .ensure_database(OrgId::new(victim.tenant_id), "victim_db", RoleId::new(1))
      .await?;
    set_blocking_resource(plane, victim_tid, RESOURCE_ACTIVE).await?;
    let token = plane.prepare_tenant_destroy(victim_tid, None).await?;
    let keyspace = engine.probe().keyspace.id().get();
    let owner = engine.gc_lease_owner_id();
    let budget = TimeoutBudget::empty();
    let _lease = engine
      .probe()
      .kv
      .acquire_gc_lease(keyspace, owner, 1, 600_000, budget)
      .await?
      .ok_or("acquire GC lease")?;
    let kv = plane.store().clone();
    let loop_plane = TenantPlane::new(kv)?;
    let stop = Shutdown::new();
    let worker_engine = Rc::clone(&engine);
    let worker_stop = stop.clone();
    let recovery = spawn_local(async move {
      resume_org_destroy_loop(
        loop_plane,
        Some(worker_engine),
        &worker_stop,
        Duration::from_millis(5),
        Duration::from_millis(20),
      )
      .await;
    });
    sleep(Duration::from_millis(300)).await;
    assert!(has_pending_retire(plane, victim_tid).await);
    assert!(plane.load_tenant(victim_tid).await?.is_some());
    assert!(
      engine
        .probe()
        .kv
        .get_database(OrgId::new(victim.tenant_id), victim_db.db_id, budget)
        .await?
        .is_some(),
      "unregistered engine must block PG teardown"
    );
    set_blocking_resource(plane, victim_tid, RESOURCE_RETIRED).await?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while plane.load_tenant(victim_tid).await?.is_some() {
      assert!(
        Instant::now() < deadline,
        "recovery did not finish after releasing the engine block"
      );
      sleep(Duration::from_millis(10)).await;
    }
    stop.trigger();
    timeout(Duration::from_secs(5), recovery)
      .await
      .map_err(|_| "resume loop did not stop")??;
    assert!(!has_pending_retire(plane, victim_tid).await);
    assert!(
      engine
        .probe()
        .kv
        .get_database(OrgId::new(victim.tenant_id), victim_db.db_id, budget)
        .await?
        .is_none()
    );
    plane.finish_tenant_destroy(victim_tid, token, None).await?;
    let stale = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "stale_token_org", None)
      .await?;
    let stale_tid = TenantId::new(stale.tenant_id).ok_or("stale tenant id")?;
    let stale_db = engine
      .ensure_database(OrgId::new(stale.tenant_id), "stale_db", RoleId::new(1))
      .await?;
    let old_token = plane.prepare_tenant_destroy(stale_tid, None).await?;
    let new_token = plane.prepare_tenant_destroy(stale_tid, None).await?;
    assert_ne!(old_token, new_token);
    assert_eq!(
      retire_marker_token(plane, stale_tid).await?,
      Some(new_token)
    );
    assert!(matches!(
      plane
        .finish_tenant_destroy(stale_tid, old_token, None)
        .await,
      Err(TenantErr::Conflict)
    ));
    assert!(
      engine
        .probe()
        .kv
        .get_database(OrgId::new(stale.tenant_id), stale_db.db_id, budget)
        .await?
        .is_some(),
      "stale token must not drop PG databases"
    );
    assert!(plane.load_tenant(stale_tid).await?.is_some());
    // Replaying a completed retirement must not release the root child slot again.
    plane
      .mutate_tenant(TenantId::ROOT, TenantId::ROOT, |meta| meta.child_limit = 2)
      .await?;
    let replacement = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "replacement_org", None)
      .await?;
    assert_ne!(replacement.tenant_id, victim.tenant_id);
    plane.finish_tenant_destroy(victim_tid, token, None).await?;
    assert!(matches!(
      plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "overflow_org", None)
        .await,
      Err(TenantError::Spi(TenantErr::QuotaExceeded))
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
