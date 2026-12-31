//! IF181 cascade retirement controls over real `EngineCtx`, SQL `DROP ORG` and node restart hubs.

#[cfg(any(feature = "role-kv", feature = "role-s3"))]
mod with_s3 {
  use std::{
    error,
    rc::Rc,
    time::{Duration, Instant},
  };

  use anydb_base::{OrgId, RoleId, TimeoutBudget, TimeoutCeiling};
  use anydb_mock_kv::spi::ScopedMemKvStore;
  use anydb_net::Shutdown;
  use anydb_obj_s3::key::{cleanup_bucket_key, object_current_key};
  use anydb_pg_engine::{
    AnyDbConfig, EmbedSqlSession, EngineCtx, PgEngineAdapter, PgTenantDestroy,
    auth::try_auth_lookup,
  };
  use anydb_pg_proto::SqlSessionSpi;
  use anydb_rel_sys::{GlobalRouteRow, GlobalRouteRowKey, TenantRetireTaskRow};
  use anydb_spi_kv::{KvStore, KvTxn};
  use anydb_spi_rel::{
    RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
  };
  use anydb_spi_tenant::{
    AuthSession, CapMask, EngineHub, TenantDestroySpi, TenantErr, TriggerCtx,
  };
  use anydb_spi_type::{
    DatabaseId, EngineId, EngineMask, PrincipalId, RowScratch, SchemaId, TenantId,
  };
  use anydb_srv::server::{
    engine_hub::{NodeEngineHub, node_engine_hub},
    pg::{resume_org_destroy_loop, spawn_gc_recovery_task},
  };
  use anydb_tenant::{
    Error as PlaneError, RESOURCE_ACTIVE, ResourceArgs, Result as PlaneResult, TenantPlane,
  };
  use hio::MockRuntime;
  use hio_exec::{sleep, timeout};
  use hio_sync::AbortSource;

  use crate::{TestResult, support};

  // Pending ownership marker written to the `retire_done` route key before completion.
  const ROUTE_KIND_RETIRE_PENDING: u8 = 4;
  // Durable completion receipt written once the retire task drained.
  const ROUTE_KIND_RETIRE_DONE: u8 = 3;

  async fn provision_s3<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
    hub: &NodeEngineHub,
    tenant: TenantId,
    bucket: &str,
  ) -> PlaneResult<u64> {
    let caller = AuthSession {
      tenant_id: tenant,
      principal_id: PrincipalId::new(1).ok_or(PlaneError::InvalidRow("zero principal id"))?,
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let record = plane
      .provision_resource(
        hub,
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

  async fn put_raw_kv(
    store: &ScopedMemKvStore,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), Box<dyn error::Error>> {
    let fence = store.shard_fence(&key)?;
    let mut txn = store.begin(None).await?;
    txn.put(key, val)?;
    let _ = txn.commit(&[fence], None).await?;
    Ok(())
  }

  // Every durable retire task row still queued in the control-plane shard.
  async fn retire_task_li(
    plane: &TenantPlane<ScopedMemKvStore>,
  ) -> Result<Vec<TenantRetireTaskRow>, Box<dyn error::Error>> {
    let txn = plane
      .rel()
      .begin(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        TenantRetireTaskRow::TABLE,
      )
      .await?;
    let shard = ShardKey::from_u64(TenantId::ROOT.get());
    let range = RowRange::all_in_shard(shard, 64);
    let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut out = Vec::new();
    while scan.next_batch(&mut batch, 64).await? > 0 {
      for raw in batch.iter() {
        let mut scratch = RowScratch::new();
        let Ok(row) = decode_static_row_at::<TenantRetireTaskRow>(
          TenantRetireTaskRow::TABLE,
          raw.shard,
          raw.handle,
          raw.val,
          &mut scratch,
        ) else {
          continue;
        };
        out.push(row);
      }
    }
    txn.rollback().await?;
    Ok(out)
  }

  async fn route_row(
    plane: &TenantPlane<ScopedMemKvStore>,
    route_key: &str,
  ) -> Result<Option<GlobalRouteRow>, Box<dyn error::Error>> {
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
        route_key: route_key.to_owned(),
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row)
  }

  async fn retire_done_row(
    plane: &TenantPlane<ScopedMemKvStore>,
    tenant: TenantId,
  ) -> Result<Option<GlobalRouteRow>, Box<dyn error::Error>> {
    route_row(plane, &format!("retire_done:{:020}", tenant.get())).await
  }

  #[test]
  fn if181_normal_suspend_resume_with_pg_and_s3_preserves_dbs_and_buckets() -> TestResult {
    MockRuntime::new()?.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let plane = engine.tenant_plane();
      plane.bootstrap_root(EngineMask::ALL).await?;
      let (org, db, _role) = engine
        .seed("org_keep", "keep_db", "keep", TimeoutCeiling::default())
        .await?;
      let tid = TenantId::new(org.tenant_id).ok_or("keep tenant id")?;
      let org_id = OrgId::new(org.tenant_id);
      let hub = node_engine_hub();
      let bucket = provision_s3(plane, &hub, tid, "org-keep-bucket").await?;
      let object_key = object_current_key(bucket, "kept-object");
      put_raw_kv(plane.store(), object_key.clone(), b"live-object".to_vec()).await?;

      // Negative control: a plain suspend/resume pair never queues retirement.
      let _ = plane.set_suspended(TenantId::ROOT, tid, true).await?;
      let _ = plane.set_suspended(TenantId::ROOT, tid, false).await?;
      let before = plane
        .load_tenant(tid)
        .await?
        .ok_or("missing suspended tenant")?;
      assert!(!before.suspended);
      assert_eq!(before.tenant_id, tid.get());
      assert!(retire_task_li(plane).await?.is_empty());

      let stop = Shutdown::new();
      let cold_plane = TenantPlane::new(plane.store().clone())?;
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

      let after = plane
        .load_tenant(tid)
        .await?
        .ok_or("resume loop removed the live tenant")?;
      assert_eq!(
        (
          after.tenant_id,
          after.suspended,
          after.epoch,
          after.updated_ms
        ),
        (
          before.tenant_id,
          before.suspended,
          before.epoch,
          before.updated_ms
        ),
        "suspend/resume must leave the tenant row unchanged"
      );
      assert!(
        engine
          .probe()
          .kv
          .get_database(org_id, db.db_id, TimeoutBudget::empty())
          .await?
          .is_some(),
        "suspend/resume must preserve PG databases"
      );
      let pending = plane.pending_retire_resources_of(tid).await?;
      assert_eq!(pending.len(), 1);
      assert_eq!(pending[0].resource_id, bucket);
      assert_eq!(pending[0].state, RESOURCE_ACTIVE);
      assert_eq!(pending[0].name, "org-keep-bucket");
      assert_eq!(
        plane.store().get(&object_key, None, None).await?.as_deref(),
        Some(b"live-object".as_slice()),
        "suspend/resume must preserve live S3 objects"
      );
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(bucket), None, None)
          .await?
          .is_none(),
        "suspend/resume must not publish the S3 cleanup marker"
      );
      assert!(retire_task_li(plane).await?.is_empty());
      assert!(retire_done_row(plane, tid).await?.is_none());
      Ok::<(), Box<dyn error::Error>>(())
    }))
  }

  #[test]
  fn if181_drop_org_pg_only_vs_pg_s3_subtree_adapter_block_rebirth_and_isolation() -> TestResult {
    MockRuntime::new()?.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let plane = engine.tenant_plane();
      plane.bootstrap_root(EngineMask::ALL).await?;
      let budget = TimeoutBudget::empty();
      let hub = node_engine_hub();
      let (admin_org, admin_db, admin_role) = engine
        .seed("org_admin", "admin_db", "admin", TimeoutCeiling::default())
        .await?;
      // PG-only org: no S3 bucket, so DROP ORG can complete synchronously.
      let (pg_only_org, pg_only_db, _) = engine
        .seed(
          "org_pg_only",
          "pg_only_db",
          "pg_only",
          TimeoutCeiling::default(),
        )
        .await?;
      let pg_only_tid = TenantId::new(pg_only_org.tenant_id).ok_or("pg only tenant id")?;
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
        .create_tenant(TenantId::ROOT, parent_tid, "org_child", Some("org-child"))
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
      let parent_bucket = provision_s3(plane, &hub, parent_tid, "org-parent-bucket").await?;
      let child_bucket = provision_s3(plane, &hub, child_tid, "org-child-bucket").await?;
      let unrelated_bucket =
        provision_s3(plane, &hub, unrelated_tid, "org-unrelated-bucket").await?;
      let mut object_li = Vec::new();
      for (bucket, name) in [
        (parent_bucket, "parent-kept"),
        (child_bucket, "child-kept"),
        (unrelated_bucket, "unrelated-kept"),
      ] {
        let key = object_current_key(bucket, name);
        put_raw_kv(plane.store(), key.clone(), b"live-object".to_vec()).await?;
        object_li.push(key);
      }

      let mut admin_sess = EmbedSqlSession::new(
        Rc::clone(&engine),
        try_auth_lookup(admin_org, admin_db, admin_role)?.identity,
      );
      let abort = AbortSource::new();
      let pg_only_drop = admin_sess
        .execute_simple("DROP ORG org_pg_only;", budget, &abort.token())
        .await;
      if let Err(err) = pg_only_drop {
        return Err(Box::<dyn error::Error>::from(format!(
          "PG-only DROP ORG must succeed synchronously: {}",
          err.message
        )));
      }
      assert!(plane.load_tenant(pg_only_tid).await?.is_none());
      assert!(
        engine
          .probe()
          .kv
          .get_database(OrgId::new(pg_only_org.tenant_id), pg_only_db.db_id, budget)
          .await?
          .is_none(),
        "PG-only DROP ORG must drop its database"
      );
      assert!(
        retire_task_li(plane).await?.is_empty(),
        "PG-only DROP ORG must leave zero pending retire tasks"
      );

      // A subtree carrying an S3 bucket cannot finish inside exec_drop_org.
      let old_token = plane.prepare_tenant_destroy(parent_tid, None).await?;
      let drop_err = admin_sess
        .execute_simple("DROP ORG org_parent;", budget, &abort.token())
        .await
        .err()
        .ok_or("DROP ORG must defer while exec_drop_org lacks an S3 adapter")?;
      assert!(
        drop_err.message.contains("engine is not registered"),
        "unexpected DROP ORG diagnostic: {}",
        drop_err.message
      );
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
            .is_some(),
          "deferred DROP ORG must preserve PG databases"
        );
      }
      for (tid, bucket) in [
        (parent_tid, parent_bucket),
        (child_tid, child_bucket),
        (unrelated_tid, unrelated_bucket),
      ] {
        assert_eq!(plane.pending_retire_resources_of(tid).await?.len(), 1);
        assert!(
          plane
            .store()
            .get(&cleanup_bucket_key(bucket), None, None)
            .await?
            .is_none(),
          "deferred DROP ORG must not publish S3 cleanup markers"
        );
      }
      let task_li = retire_task_li(plane).await?;
      assert_eq!(task_li.len(), 1);
      let task = task_li[0].clone();
      let token = task.task_id;
      assert_eq!(task.tenant_id, parent_tid.get());
      assert_ne!(token, old_token);
      let marker = retire_done_row(plane, parent_tid)
        .await?
        .ok_or("missing pending retire marker")?;
      assert_eq!(marker.kind, ROUTE_KIND_RETIRE_PENDING);
      assert_eq!(marker.resource_id, token);
      assert_eq!(marker.tenant_id, parent_tid.get());

      // A hub without the S3 adapter must fail before any teardown.
      assert!(matches!(
        plane
          .finish_tenant_destroy_with_hub(&EngineHub::new(PgEngineAdapter), parent_tid, token, None)
          .await,
        Err(TenantErr::EngineNotRegistered)
      ));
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
            .is_some(),
          "a hub without the S3 adapter must not drop PG databases"
        );
      }
      for bucket in [parent_bucket, child_bucket] {
        assert!(
          plane
            .store()
            .get(&cleanup_bucket_key(bucket), None, None)
            .await?
            .is_none()
        );
      }

      // Node restart recovery converges through the full node engine hub.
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
      while !retire_task_li(plane).await?.is_empty()
        || plane.load_tenant(parent_tid).await?.is_some()
        || plane.load_tenant(child_tid).await?.is_some()
      {
        assert!(
          Instant::now() < deadline,
          "restarted node did not retire the PG+S3 subtree"
        );
        sleep(Duration::from_millis(20)).await;
      }
      stop.trigger();
      for tid in [parent_tid, child_tid] {
        assert!(plane.load_tenant(tid).await?.is_none());
        assert!(plane.pending_retire_resources_of(tid).await?.is_empty());
      }
      for (org_id, db_id) in [
        (parent_org.tenant_id, parent_db.db_id),
        (child.tenant_id, child_db.db_id),
      ] {
        assert!(
          engine
            .probe()
            .kv
            .get_database(OrgId::new(org_id), db_id, budget)
            .await?
            .is_none(),
          "recovery must drop subtree PG databases"
        );
      }
      for bucket in [parent_bucket, child_bucket] {
        assert!(
          plane
            .store()
            .get(&cleanup_bucket_key(bucket), None, None)
            .await?
            .is_some(),
          "recovery must publish S3 cleanup markers"
        );
      }
      for key in &object_li[..2] {
        assert_eq!(
          plane.store().get(key, None, None).await?.as_deref(),
          Some(b"live-object".as_slice()),
          "live objects must survive S3 retirement for async bucket GC"
        );
      }
      assert!(retire_task_li(plane).await?.is_empty());
      assert!(
        route_row(plane, "slug:org-child").await?.is_none(),
        "dropped subtree must not dangle a slug route"
      );
      for bucket in [parent_bucket, child_bucket] {
        assert!(
          route_row(plane, &format!("res:{bucket:020}"))
            .await?
            .is_none(),
          "dropped subtree must not dangle a resource owner route"
        );
      }
      let done = retire_done_row(plane, parent_tid)
        .await?
        .ok_or("missing completion receipt")?;
      assert_eq!(done.kind, ROUTE_KIND_RETIRE_DONE);
      assert_eq!(done.resource_id, token);

      // The unrelated org stays fully intact.
      assert!(plane.load_tenant(unrelated_tid).await?.is_some());
      assert_eq!(
        plane
          .pending_retire_resources_of(unrelated_tid)
          .await?
          .len(),
        1
      );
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
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(unrelated_bucket), None, None)
          .await?
          .is_none()
      );
      assert_eq!(
        plane
          .store()
          .get(&object_li[2], None, None)
          .await?
          .as_deref(),
        Some(b"live-object".as_slice())
      );
      let owner_row = route_row(plane, &format!("res:{unrelated_bucket:020}"))
        .await?
        .ok_or("missing unrelated resource owner route")?;
      assert_eq!(owner_row.tenant_id, unrelated_tid.get());

      // A reborn org reusing the dropped name must survive stale and completed replays.
      let (reborn_org, reborn_db, _) = engine
        .seed(
          "org_parent",
          "reborn_db",
          "reborn",
          TimeoutCeiling::default(),
        )
        .await?;
      let reborn_tid = TenantId::new(reborn_org.tenant_id).ok_or("reborn tenant id")?;
      assert_ne!(reborn_tid, parent_tid);
      plane
        .mutate_tenant(TenantId::ROOT, reborn_tid, |meta| meta.resource_limit = 1)
        .await?;
      let reborn_bucket = provision_s3(plane, &hub, reborn_tid, "org-reborn-bucket").await?;
      plane
        .finish_tenant_destroy_with_hub(&hub, parent_tid, token, None)
        .await?;
      assert!(matches!(
        plane
          .finish_tenant_destroy_with_hub(&hub, parent_tid, old_token, None)
          .await,
        Err(TenantErr::Conflict)
      ));
      let reborn_res = plane
        .get_resource(reborn_tid, reborn_bucket)
        .await?
        .ok_or("missing reborn bucket")?;
      assert_eq!(
        reborn_res.state, RESOURCE_ACTIVE,
        "replays must not retire the reborn bucket"
      );
      assert_eq!(
        plane.pending_retire_resources_of(reborn_tid).await?.len(),
        1
      );
      assert!(
        plane
          .store()
          .get(&cleanup_bucket_key(reborn_bucket), None, None)
          .await?
          .is_none()
      );
      assert!(
        engine
          .probe()
          .kv
          .get_database(OrgId::new(reborn_org.tenant_id), reborn_db.db_id, budget)
          .await?
          .is_some(),
        "replays must not drop the reborn PG database"
      );
      assert!(matches!(
        provision_s3(plane, &hub, reborn_tid, "org-reborn-bucket-2").await,
        Err(PlaneError::Spi(TenantErr::QuotaExceeded))
      ));
      assert!(plane.load_tenant(reborn_tid).await?.is_some());
      Ok::<(), Box<dyn error::Error>>(())
    }))
  }

  #[test]
  fn if181_pg_teardown_interrupt_and_zero_duplicate_quota_on_replay() -> TestResult {
    MockRuntime::new()?.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let plane = engine.tenant_plane();
      plane.bootstrap_root(EngineMask::ALL).await?;
      let (budget, hub) = (TimeoutBudget::empty(), node_engine_hub());
      let (admin_org, admin_db, admin_role) = engine
        .seed("org_admin", "admin_db", "admin", TimeoutCeiling::default())
        .await?;
      let (crash_parent_org, crash_parent_db, _) = engine
        .seed("org_crash_p", "cp_db", "crash_p", TimeoutCeiling::default())
        .await?;
      let crash_parent_tid =
        TenantId::new(crash_parent_org.tenant_id).ok_or("crash parent tenant id")?;
      let crash_child = plane
        .create_tenant(TenantId::ROOT, crash_parent_tid, "org_crash_c", None)
        .await?;
      let crash_child_tid = TenantId::new(crash_child.tenant_id).ok_or("crash child tenant id")?;
      let crash_child_db = engine
        .ensure_database(OrgId::new(crash_child.tenant_id), "cc_db", RoleId::new(1))
        .await?;
      let crash_parent_bucket =
        provision_s3(plane, &hub, crash_parent_tid, "crash-parent-bucket").await?;
      let crash_child_bucket =
        provision_s3(plane, &hub, crash_child_tid, "crash-child-bucket").await?;

      // Simulate crash after task registration and PG teardown, before S3 retirement.
      let crash_token = plane.prepare_tenant_destroy(crash_parent_tid, None).await?;
      let pg_destroy = PgTenantDestroy::new(&engine);
      pg_destroy
        .finish_tenant_destroy(crash_child_tid, crash_token, None)
        .await?;
      pg_destroy
        .finish_tenant_destroy(crash_parent_tid, crash_token, None)
        .await?;
      let db_gone = async |org_raw: u64, db_id| -> Result<bool, Box<dyn error::Error>> {
        Ok(
          engine
            .probe()
            .kv
            .get_database(OrgId::new(org_raw), db_id, budget)
            .await?
            .is_none(),
        )
      };
      assert!(db_gone(crash_child.tenant_id, crash_child_db.db_id).await?);
      assert!(db_gone(crash_parent_org.tenant_id, crash_parent_db.db_id).await?);
      assert!(plane.load_tenant(crash_parent_tid).await?.is_some());
      assert!(plane.load_tenant(crash_child_tid).await?.is_some());

      // Surviving parent with child_limit=2 checks zero duplicate quota decrement on replay.
      let surv = plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "surv_parent", None)
        .await?;
      let surv_tid = TenantId::new(surv.tenant_id).ok_or("surviving parent id")?;
      plane
        .mutate_tenant(TenantId::ROOT, surv_tid, |meta| meta.child_limit = 2)
        .await?;
      let victim = plane
        .create_tenant(
          TenantId::ROOT,
          surv_tid,
          "victim_child",
          Some("victim-child"),
        )
        .await?;
      let victim_tid = TenantId::new(victim.tenant_id).ok_or("victim child id")?;
      let victim_db = engine
        .ensure_database(OrgId::new(victim.tenant_id), "victim_db", RoleId::new(1))
        .await?;
      let victim_bucket = provision_s3(plane, &hub, victim_tid, "victim-bucket").await?;
      let kept = plane
        .create_tenant(TenantId::ROOT, surv_tid, "kept_child", Some("kept-child"))
        .await?;
      let kept_tid = TenantId::new(kept.tenant_id).ok_or("kept child id")?;
      let kept_db = engine
        .ensure_database(OrgId::new(kept.tenant_id), "kept_db", RoleId::new(1))
        .await?;
      let kept_bucket = provision_s3(plane, &hub, kept_tid, "kept-bucket").await?;

      let victim_stale_token = plane.prepare_tenant_destroy(victim_tid, None).await?;
      let mut admin_sess = EmbedSqlSession::new(
        Rc::clone(&engine),
        try_auth_lookup(admin_org, admin_db, admin_role)?.identity,
      );
      let abort = AbortSource::new();
      let drop_err = admin_sess
        .execute_simple("DROP ORG \"victim-child\";", budget, &abort.token())
        .await
        .err()
        .ok_or("DROP ORG \"victim-child\" must defer on S3")?;
      assert!(drop_err.message.contains("engine is not registered"));
      let victim_token = retire_done_row(plane, victim_tid)
        .await?
        .ok_or("missing victim pending marker")?
        .resource_id;
      assert_ne!(victim_token, victim_stale_token);

      let node2 = Rc::new(support::clone_node(&engine, &cfg, 2)?);
      let (keyspace, owner) = (node2.probe().keyspace.id().get(), node2.gc_lease_owner_id());
      let _lease = node2
        .probe()
        .kv
        .acquire_gc_lease(keyspace, owner, 1, 600_000, budget)
        .await?
        .ok_or("acquire node 2 GC lease")?;
      let stop = Shutdown::new();
      let _ = spawn_gc_recovery_task(Rc::clone(&node2), &stop);
      let deadline = Instant::now() + Duration::from_secs(60);
      while !retire_task_li(plane).await?.is_empty()
        || plane.load_tenant(crash_parent_tid).await?.is_some()
        || plane.load_tenant(crash_child_tid).await?.is_some()
        || plane.load_tenant(victim_tid).await?.is_some()
      {
        assert!(
          Instant::now() < deadline,
          "restarted node did not finish interrupted PG teardown recovery"
        );
        sleep(Duration::from_millis(20)).await;
      }
      stop.trigger();

      for (tid, bucket) in [
        (crash_child_tid, crash_child_bucket),
        (crash_parent_tid, crash_parent_bucket),
        (victim_tid, victim_bucket),
      ] {
        assert!(plane.load_tenant(tid).await?.is_none());
        assert!(plane.pending_retire_resources_of(tid).await?.is_empty());
        let marker = plane
          .store()
          .get(&cleanup_bucket_key(bucket), None, None)
          .await?;
        assert!(marker.is_some());
      }
      assert!(db_gone(victim.tenant_id, victim_db.db_id).await?);
      assert!(plane.load_tenant(kept_tid).await?.is_some());
      assert!(!db_gone(kept.tenant_id, kept_db.db_id).await?);
      let kept_marker = plane
        .store()
        .get(&cleanup_bucket_key(kept_bucket), None, None)
        .await?;
      assert!(kept_marker.is_none());

      // Replaying completion and stale tokens must not double-decrement child quota.
      plane
        .finish_tenant_destroy_with_hub(&hub, crash_parent_tid, crash_token, None)
        .await?;
      plane
        .finish_tenant_destroy_with_hub(&hub, victim_tid, victim_token, None)
        .await?;
      assert!(matches!(
        plane
          .finish_tenant_destroy_with_hub(&hub, victim_tid, victim_stale_token, None)
          .await,
        Err(TenantErr::Conflict)
      ));
      let _replacement = plane
        .create_tenant(TenantId::ROOT, surv_tid, "replacement_child", None)
        .await?;
      assert!(matches!(
        plane
          .create_tenant(TenantId::ROOT, surv_tid, "overflow_child", None)
          .await,
        Err(PlaneError::Spi(TenantErr::QuotaExceeded))
      ));
      Ok::<(), Box<dyn error::Error>>(())
    }))
  }
}
