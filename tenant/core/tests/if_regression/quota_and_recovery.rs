//! Regression tests for IF62, IF63, and IF66.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_rel_sys::{ResourceRow, ResourceRowKey, TenantRetireTaskRow, TenantRow};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::RelRow;
use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, Error as SpiError, EventScope,
  ProvisionReq, ProvisionRes, Result as SpiResult, RetireReq, TenantDestroySpi, sys_table_id,
};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{
  Error, RESOURCE_ACTIVE, RESOURCE_PROVISIONING, RESOURCE_RECOVERY_PAGE_LIMIT, ResourceArgs,
  RuleArgs, TenantPlane,
};

use crate::helpers::{
  HookEngineAdapter, HookKvStore, block_on, decode_rel_row, hook_hub, join2, key_table, session,
};

#[test]
fn if62_parent_child_limit_atomic_under_concurrency_retire_and_upgrade() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane_a = TenantPlane::new(kv.clone()).expect("plane_a");
    plane_a.bootstrap_root(EngineMask::ALL).await.expect("root");
    let _ = plane_a
      .mutate_tenant(TenantId::ROOT, TenantId::ROOT, |m| m.child_limit = 1)
      .await
      .expect("set root child_limit=1");
    let plane_b = TenantPlane::new(kv.clone()).expect("plane_b");
    plane_b
      .prepare_tenant(TenantId::ROOT)
      .await
      .expect("warm b");

    // Register a SYS rule so any leaked loser outbox entry would be observable.
    plane_a
      .register_rule(&RuleArgs {
        caller: &session(TenantId::ROOT, 1, EngineId::SYS),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/tenant#create",
        target_fn_path: "worker/audit",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("sys create rule");

    for round in 0..100usize {
      kv.state.reset_counters();
      let name_a = format!("ca-{round}");
      let name_b = format!("cb-{round}");
      let slug_a = format!("sa-{round}");
      let slug_b = format!("sb-{round}");

      let (res_a, res_b) = join2(
        plane_a.create_tenant(TenantId::ROOT, TenantId::ROOT, &name_a, Some(&slug_a)),
        plane_b.create_tenant(TenantId::ROOT, TenantId::ROOT, &name_b, Some(&slug_b)),
      )
      .await;
      assert_eq!(
        kv.state.child_scan_cnt.get(),
        0,
        "create_tenant must not pre-scan TENANT_CHILD"
      );

      let (winner, loser_slug) = match (res_a, res_b) {
        (Ok(w), Err(_)) => (w, slug_b),
        (Err(_), Ok(w)) => (w, slug_a),
        other => panic!("round {round}: expected exactly 1 winner, got {other:?}"),
      };
      assert!(
        plane_a
          .resolve_route_slug(&loser_slug)
          .await
          .expect("resolve loser")
          .is_none()
      );
      let children = plane_a.children_of(TenantId::ROOT).await.expect("children");
      assert_eq!(children.len(), 1);
      assert_eq!(children[0].get(), winner.tenant_id);

      let winner_id = TenantId::new(winner.tenant_id).expect("winner id");
      let _ = plane_a
        .delete_tenant(TenantId::ROOT, winner_id, true)
        .await
        .expect("retire winner");
      let _ = plane_a.drain_retire().await.expect("drain");
      // Repeated drain must not over-credit quota.
      assert_eq!(plane_a.drain_retire().await.expect("second drain"), 0);
      assert!(
        plane_a
          .children_of(TenantId::ROOT)
          .await
          .expect("empty")
          .is_empty()
      );
    }

    // Check commit failure preserves quota and allows follow-up create.
    kv.state
      .fail_commit_once_on_table
      .set(Some(sys_table_id::TENANT.get()));
    let fail_res = plane_a
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "commit-fail",
        Some("commit-fail"),
      )
      .await;
    assert!(matches!(fail_res, Err(Error::Kv(_))));
    assert!(
      plane_a
        .resolve_route_slug("commit-fail")
        .await
        .expect("slug")
        .is_none()
    );
    let ok_child = plane_a
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "after-fail",
        Some("after-fail"),
      )
      .await
      .expect("quota preserved after commit failure");
    let _ = plane_a
      .delete_tenant(
        TenantId::ROOT,
        TenantId::new(ok_child.tenant_id).expect("id"),
        true,
      )
      .await
      .expect("cleanup");
    let _ = plane_a.drain_retire().await.expect("drain cleanup");

    // Verify 0 -> N limit upgrade enforces pre-existing child count.
    let parent_meta = plane_a
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "upgrade-parent", None)
      .await
      .expect("upgrade parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("parent id");
    let _ = plane_a
      .mutate_tenant(TenantId::ROOT, parent, |m| m.child_limit = 0)
      .await
      .expect("unlimited");
    let c1 = plane_a
      .create_tenant(TenantId::ROOT, parent, "c1", None)
      .await
      .expect("c1");
    let _c2 = plane_a
      .create_tenant(TenantId::ROOT, parent, "c2", None)
      .await
      .expect("c2");
    let _ = plane_a
      .mutate_tenant(TenantId::ROOT, parent, |m| m.child_limit = 2)
      .await
      .expect("cap at 2");
    let over = plane_a
      .create_tenant(TenantId::ROOT, parent, "c3", None)
      .await
      .expect_err("0 -> 2 upgrade rejects 3rd");
    assert!(matches!(over, Error::Spi(SpiError::QuotaExceeded)));
    let _ = plane_a
      .delete_tenant(
        TenantId::ROOT,
        TenantId::new(c1.tenant_id).expect("c1 id"),
        true,
      )
      .await
      .expect("retire c1");
    let _ = plane_a.drain_retire().await.expect("drain c1");
    let _c3 = plane_a
      .create_tenant(TenantId::ROOT, parent, "c3", None)
      .await
      .expect("c3 allowed after c1 retired");

    // Verify only outbox entries count stays tight (zero loser outbox keys).
    let outbox_rows = kv
      .scan(
        &KeyRange {
          start: vec![b's', 8],
          end: vec![b's', 9],
          reverse: false,
          limit: 10000,
        },
        None,
        None,
      )
      .await
      .expect("scan")
      .into_iter()
      .filter(|p| key_table(&p.key) == Some(sys_table_id::OUTBOX.get()))
      .count();
    assert!(
      outbox_rows <= 105,
      "unexpected leaked outbox entries: {outbox_rows}"
    );
  });
}

#[test]
fn if63_and_if66_atomic_resource_quota_two_phase_recovery_and_retire_retry() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "res-t1", None)
      .await
      .expect("t1");
    let t2_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "res-t2", None)
      .await
      .expect("t2");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1 id");
    let t2 = TenantId::new(t2_meta.tenant_id).expect("t2 id");
    let _ = plane
      .mutate_tenant(TenantId::ROOT, t1, |m| m.resource_limit = 1)
      .await
      .expect("limit 1");
    plane.prepare_tenant(t1).await.expect("warm t1");
    plane.prepare_tenant(t2).await.expect("warm t2");

    let adapter = HookEngineAdapter::default();
    let hub = hook_hub(adapter.clone());
    let s1 = session(t1, 1, EngineId::S3);
    let s2 = session(t2, 1, EngineId::S3);

    // Pre-flight empty password fails before entering engine or touching quota/rows.
    let bad_pw = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &s1,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "badpw",
          config: b"cfg",
          password: Some(b""),
        },
      )
      .await
      .expect_err("empty password rejected");
    assert!(matches!(bad_pw, Error::Spi(SpiError::InvalidCredential)));
    assert_eq!(adapter.provision_calls(), 0);

    // Suspend 1st provision in EngineAdapterSpi::provision -> 2nd concurrent call must hit QuotaExceeded without entering engine.
    kv.state.reset_counters();
    adapter.set_suspend_next_provision(true);
    let args_r1 = ResourceArgs {
      caller: &s1,
      namespace: "ns",
      engine_id: EngineId::S3,
      name: "r1",
      config: b"cfg",
      password: Some(b"secret1"),
    };
    let mut fut1 = Box::pin(plane.provision_resource(&hub, &args_r1));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut1.as_mut().poll(&mut cx), Poll::Pending));
    assert!(adapter.is_provision_suspended());
    assert_eq!(adapter.provision_calls(), 1);

    let err2 = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &s1,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "r2",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect_err("quota exceeded");
    assert!(matches!(err2, Error::Spi(SpiError::QuotaExceeded)));
    assert_eq!(adapter.provision_calls(), 1);
    assert_eq!(kv.state.resource_scan_cnt.get(), 0);
    assert_eq!(kv.state.global_name_get_cnt.get(), 0);

    // Other tenant still succeeds cleanly.
    let _other = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &s2,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "r1",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect("t2 resource");

    adapter.resume_provision();
    let r1 = fut1.await.expect("finish r1");
    assert_eq!(r1.incarnation, 1);

    // Now test half-provisioned recovery: pause before Txn 2 publish commit and drop the Future.
    let _ = plane
      .mutate_tenant(TenantId::ROOT, t1, |m| m.resource_limit = 2)
      .await
      .expect("limit 2");
    kv.state.pause_before_commit.set(true);
    {
      let args_half = ResourceArgs {
        caller: &s1,
        namespace: "ns",
        engine_id: EngineId::S3,
        name: "half",
        config: b"cfg",
        password: Some(b"raw-secret-never-plain"),
      };
      let mut fut_half = pin!(plane.provision_resource(&hub, &args_half));
      assert!(matches!(fut_half.as_mut().poll(&mut cx), Poll::Pending));
      assert!(kv.state.commit_paused.get());
    }
    kv.state.pause_before_commit.set(false);
    kv.state.commit_paused.set(false);

    // Unpublished resource must not appear via public queries, yet quota stays reserved.
    assert!(
      plane
        .resource_by_name(t1, "ns", EngineId::S3.get(), "half")
        .await
        .expect("by name")
        .is_none()
    );
    assert_eq!(plane.resources_of(t1).await.expect("list").len(), 1);
    let blocked = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &s1,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "blocked-by-half",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect_err("half-provision still consumes quota");
    assert!(matches!(blocked, Error::Spi(SpiError::QuotaExceeded)));

    // Reconstruct control plane and run idempotent recover_resources twice.
    let cold = TenantPlane::new(kv.clone()).expect("cold");
    assert_eq!(
      cold.recover_resources(&hub, t1).await.expect("recover 1"),
      1
    );
    assert_eq!(
      cold.recover_resources(&hub, t1).await.expect("recover 2"),
      0
    );
    assert_eq!(adapter.resource_cnt(), 2); // t1: r1 + t2: r1

    // Test fail_next_retire -> recreate same name -> retry retire preserves gen 2 & releases gen 1 quota.
    let _ = plane
      .mutate_tenant(TenantId::ROOT, t1, |m| m.resource_limit = 3)
      .await
      .expect("limit 3");
    let rec = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &s1,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "recreate",
          config: b"cfg",
          password: Some(b"my-plain-pw"),
        },
      )
      .await
      .expect("recreate gen 1");
    // Verify plaintext password is never persisted in ResourceRow bytes.
    let kv_rows = kv
      .scan(
        &KeyRange {
          start: vec![b's', 8],
          end: vec![b's', 9],
          reverse: false,
          limit: 10000,
        },
        None,
        None,
      )
      .await
      .expect("scan");
    for pair in kv_rows {
      if key_table(&pair.key) == Some(sys_table_id::RESOURCE.get()) {
        assert!(
          !pair
            .val
            .windows(b"my-plain-pw".len())
            .any(|w| w == b"my-plain-pw"),
          "plaintext password leaked into resource row"
        );
      }
    }

    adapter.fail_next_retire(1);
    let retire_err = plane
      .retire_resource(&hub, &s1, rec.resource_id, false)
      .await
      .expect_err("retire must report engine failure");
    assert!(matches!(retire_err, Error::Spi(SpiError::Backend(_))));
    assert!(
      plane
        .get_resource(t1, rec.resource_id)
        .await
        .expect("get")
        .is_none()
    );

    // Recreate same name while old id stays RESOURCE_RETIRING.
    let rec_gen2 = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &s1,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "recreate",
          config: b"cfg2",
          password: None,
        },
      )
      .await
      .expect("recreate gen 2");
    assert_eq!(rec_gen2.incarnation, 2);

    // Retry retire on old id completes cleanly without harming gen 2.
    let _ = plane
      .retire_resource(&hub, &s1, rec.resource_id, false)
      .await
      .expect("retry retire succeeds");
    assert!(
      plane
        .get_resource(t1, rec_gen2.resource_id)
        .await
        .expect("gen 2 active")
        .is_some()
    );
  });
}

#[test]
fn if62_retire_retry_never_deletes_reused_name_or_slug_or_double_refunds_quota() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let parent_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if62-parent", None)
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("parent id");
    let _ = plane
      .mutate_tenant(TenantId::ROOT, parent, |m| m.child_limit = 1)
      .await
      .expect("set child_limit=1");

    // Case 1: Error injected after edge txn (on GlobalRoute commit) while T1 is retiring.
    let t1_meta = plane
      .create_tenant(TenantId::ROOT, parent, "reused-name", Some("slug-a"))
      .await
      .expect("t1");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1 id");
    let token1 = plane
      .prepare_tenant_destroy(t1, None)
      .await
      .expect("prepare t1");
    kv.state
      .fail_commit_once_on_table
      .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
    assert!(matches!(
      plane.finish_tenant_destroy(t1, token1, None).await,
      Err(SpiError::Backend(_))
    ));

    // Parent edge & quota were freed; create same-name T2 with second slug while T1 still exists.
    let t2_meta = plane
      .create_tenant(TenantId::ROOT, parent, "reused-name", Some("slug-b"))
      .await
      .expect("t2 same name");
    let t2 = TenantId::new(t2_meta.tenant_id).expect("t2 id");

    // Retry T1 retirement twice: must NOT delete T2's edge or refund T2's quota.
    plane
      .finish_tenant_destroy(t1, token1, None)
      .await
      .expect("retry 1 t1");
    plane
      .finish_tenant_destroy(t1, token1, None)
      .await
      .expect("retry 2 t1");

    assert!(plane.load_tenant(t1).await.expect("load t1").is_none());
    assert!(
      plane
        .resolve_route_slug("slug-a")
        .await
        .expect("slug-a")
        .is_none()
    );
    assert_eq!(
      plane.resolve_route_slug("slug-b").await.expect("slug-b"),
      Some(t2)
    );
    assert_eq!(plane.children_of(parent).await.expect("children"), vec![t2]);
    let over1 = plane
      .create_tenant(TenantId::ROOT, parent, "third-1", None)
      .await
      .expect_err("quota=1 must reject extra child after case 1");
    assert!(matches!(over1, Error::Spi(SpiError::QuotaExceeded)));

    // Case 2: Error injected after route txn (on delete_range) while T2 is retiring.
    let token2 = plane
      .prepare_tenant_destroy(t2, None)
      .await
      .expect("prepare t2");
    kv.state.fail_delete_range_once.set(true);
    assert!(matches!(
      plane.finish_tenant_destroy(t2, token2, None).await,
      Err(SpiError::Backend(_))
    ));

    // Both edge and slug-b were freed; create T3 reusing BOTH same name and same slug.
    let t3_meta = plane
      .create_tenant(TenantId::ROOT, parent, "reused-name", Some("slug-b"))
      .await
      .expect("t3 same name and slug");
    let t3 = TenantId::new(t3_meta.tenant_id).expect("t3 id");

    // Retry T2 retirement twice: must preserve T3's edge, T3's slug-b, and quota=1.
    plane
      .finish_tenant_destroy(t2, token2, None)
      .await
      .expect("retry 1 t2");
    plane
      .finish_tenant_destroy(t2, token2, None)
      .await
      .expect("retry 2 t2");

    assert!(plane.load_tenant(t2).await.expect("load t2").is_none());
    assert_eq!(
      plane.resolve_route_slug("slug-b").await.expect("slug-b"),
      Some(t3)
    );
    assert_eq!(plane.children_of(parent).await.expect("children"), vec![t3]);
    let over2 = plane
      .create_tenant(TenantId::ROOT, parent, "third-2", None)
      .await
      .expect_err("quota=1 must reject 3rd child after case 2");
    assert!(matches!(over2, Error::Spi(SpiError::QuotaExceeded)));
  });
}

#[test]
fn if66_never_retire_active_on_lost_ack_or_scan_race_and_claim_before_retire() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if66-t", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    let _ = plane
      .mutate_tenant(TenantId::ROOT, tid, |m| m.resource_limit = 3)
      .await
      .expect("limit 3");
    plane.prepare_tenant(tid).await.expect("warm");

    let adapter = HookEngineAdapter::default();
    let hub = hook_hub(adapter.clone());
    let sess = session(tid, 1, EngineId::S3);

    // Scenario 1: Publish succeeds in KV but commit ack is lost.
    // Must query KV first, see RESOURCE_ACTIVE, call hub.retire 0 times, and stay consistent.
    kv.state
      .drop_ack_after_commit_on_table
      .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
    let r1 = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &sess,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "lost-ack",
          config: b"cfg1",
          password: Some(b"pw1"),
        },
      )
      .await
      .expect("lost ack confirmed active in KV");
    assert_eq!(adapter.retire_calls(), 0);
    assert_eq!(adapter.resource_cnt(), 1);
    let r1_loaded = plane
      .get_resource(tid, r1.resource_id)
      .await
      .expect("get r1")
      .expect("r1 active");
    assert!(r1_loaded.credential_id.is_some());
    assert_eq!(
      plane
        .resource_by_name(tid, "ns", EngineId::S3.get(), "lost-ack")
        .await
        .expect("by name")
        .map(|r| r.resource_id),
      Some(r1.resource_id)
    );

    // Scenario 2: recover_resources finishes scan while provision is in-flight,
    // then provision commits RESOURCE_ACTIVE before recovery enters cleanup.
    kv.state.suspend_publish_commit.set(true);
    let args_r2 = ResourceArgs {
      caller: &sess,
      namespace: "ns",
      engine_id: EngineId::S3,
      name: "scan-race",
      config: b"cfg2",
      password: Some(b"pw2"),
    };
    let mut fut_prov = pin!(plane.provision_resource(&hub, &args_r2));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut_prov.as_mut().poll(&mut cx), Poll::Pending));

    let cold = TenantPlane::new(kv.clone()).expect("cold");
    kv.state.suspend_after_resource_scan.set(true);
    let mut fut_rec = pin!(cold.recover_resources(&hub, tid));
    assert!(matches!(fut_rec.as_mut().poll(&mut cx), Poll::Pending));

    // Provision finishes publishing RESOURCE_ACTIVE first.
    kv.state.suspend_publish_commit.set(false);
    let r2 = fut_prov.await.expect("provision r2 active");

    // Resume recovery: must NOT call hub.retire on newly activated resource.
    kv.state.suspend_after_resource_scan.set(false);
    let recovered_race = fut_rec.await.expect("recover scan race");
    assert_eq!(recovered_race, 0);
    assert_eq!(adapter.retire_calls(), 0);
    assert_eq!(adapter.resource_cnt(), 2);
    let r2_loaded = plane
      .get_resource(tid, r2.resource_id)
      .await
      .expect("get r2")
      .expect("r2 active");
    assert!(r2_loaded.credential_id.is_some());

    // Scenario 3: Publish fails AND cleanup retire fails ->
    // record MUST be claimed as RESOURCE_RETIRING before retire was called,
    // failure is observable, and 2 rounds of recover_resources leave 0 orphan instances
    // and refund quota exactly once.
    kv.state
      .fail_commit_once_on_table
      .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
    adapter.fail_next_retire(1);
    let err = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &sess,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "claim-first",
          config: b"cfg3",
          password: Some(b"pw3"),
        },
      )
      .await
      .expect_err("cleanup retire failure must be observable");
    assert!(matches!(err, Error::Spi(SpiError::Backend(_))));
    assert_eq!(adapter.retire_calls(), 1);
    assert_eq!(adapter.resource_cnt(), 3);

    // Verify the incomplete row in KV was already transitioned to RESOURCE_RETIRING before retire.
    let pairs = kv
      .scan(
        &KeyRange::forward(vec![b's', 8], vec![b's', 9], 1000),
        None,
        None,
      )
      .await
      .expect("scan");
    let mut retiring_cnt = 0usize;
    for pair in pairs {
      if key_table(&pair.key) == Some(sys_table_id::RESOURCE.get())
        && let Some(row) = decode_rel_row::<ResourceRow>(&pair.val)
        && row.tenant_id == tid.get()
        && row.state == anydb_tenant::RESOURCE_RETIRING
      {
        retiring_cnt += 1;
        let _ = ResourceRowKey {
          tenant_id: row.tenant_id,
          resource_id: row.resource_id,
        };
      }
    }
    assert_eq!(
      retiring_cnt, 1,
      "cleanup must claim RESOURCE_RETIRING before retire"
    );

    // Quota is still held while instance remains in engine.
    let blocked = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &sess,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "blocked",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect_err("quota held until retire finishes");
    assert!(matches!(blocked, Error::Spi(SpiError::QuotaExceeded)));

    // Two recovery rounds: round 1 cleans engine instance and refunds 1 quota; round 2 is a no-op.
    assert_eq!(
      cold.recover_resources(&hub, tid).await.expect("recover 1"),
      1
    );
    assert_eq!(
      cold.recover_resources(&hub, tid).await.expect("recover 2"),
      0
    );
    assert_eq!(adapter.resource_cnt(), 2);

    // Exactly 1 quota slot is available now (total limit 3, 2 active).
    let _r3 = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &sess,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "slot-3",
          config: b"cfg4",
          password: None,
        },
      )
      .await
      .expect("3rd slot available");
    let over = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &sess,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "slot-4",
          config: b"cfg5",
          password: None,
        },
      )
      .await
      .expect_err("4th must exceed quota");
    assert!(matches!(over, Error::Spi(SpiError::QuotaExceeded)));
  });
}

#[test]
fn if182_delete_task_error_propagates_and_invalid_tokens_leave_state_unchanged() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    let a_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if182-a", None)
      .await
      .expect("a");
    let b_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if182-b", None)
      .await
      .expect("b");
    let c_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if182-c", None)
      .await
      .expect("c");
    let a = TenantId::new(a_meta.tenant_id).expect("a id");
    let b = TenantId::new(b_meta.tenant_id).expect("b id");
    let c = TenantId::new(c_meta.tenant_id).expect("c id");

    let tok_a1 = plane
      .prepare_tenant_destroy(a, None)
      .await
      .expect("prep a1");
    let tok_b = plane.prepare_tenant_destroy(b, None).await.expect("prep b");

    type SnapshotRow = (Vec<u8>, Vec<u8>);
    let snapshot_rows = |store: &HookKvStore| -> Vec<SnapshotRow> {
      block_on(async {
        store
          .scan(&KeyRange::forward(vec![b's', 8], vec![b's', 9], 10_000), None, None)
          .await
          .expect("scan")
          .into_iter()
          .filter(|p| {
            matches!(
              key_table(&p.key),
              Some(t) if t == sys_table_id::TENANT.get() || t == sys_table_id::TENANT_RETIRE_TASK.get()
            )
          })
          .map(|p| (p.key, p.val))
          .collect()
      })
    };
    let before_invalid = snapshot_rows(&kv);

    assert!(matches!(
      plane.finish_tenant_destroy(a, tok_b, None).await,
      Err(SpiError::Conflict)
    ));
    assert!(matches!(
      plane.finish_tenant_destroy(c, 0, None).await,
      Err(SpiError::InvalidArgument(_))
    ));
    assert!(matches!(
      plane.finish_tenant_destroy(c, 999_999, None).await,
      Err(SpiError::Conflict)
    ));
    assert_eq!(
      snapshot_rows(&kv),
      before_invalid,
      "cross/zero/unprepared errors must leave 0 row changes"
    );

    let tok_a2 = plane
      .prepare_tenant_destroy(a, None)
      .await
      .expect("prep a2");
    let after_reprep = snapshot_rows(&kv);
    assert!(matches!(
      plane.finish_tenant_destroy(a, tok_a1, None).await,
      Err(SpiError::Conflict)
    ));
    assert_eq!(
      snapshot_rows(&kv),
      after_reprep,
      "stale token must leave 0 row changes"
    );

    // Inject delete_retire_task commit failure: must propagate Err, then same-token retry succeeds idempotently.
    kv.state
      .fail_commit_once_on_table
      .set(Some(sys_table_id::TENANT_RETIRE_TASK.get()));
    let del_err = plane
      .finish_tenant_destroy(a, tok_a2, None)
      .await
      .expect_err("delete_retire_task error must be observable");
    assert!(matches!(del_err, SpiError::Backend(_)));
    let remaining_tasks: Vec<_> = snapshot_rows(&kv)
      .into_iter()
      .filter_map(|(k, v)| {
        (key_table(&k) == Some(sys_table_id::TENANT_RETIRE_TASK.get()))
          .then(|| decode_rel_row::<TenantRetireTaskRow>(&v))
          .flatten()
      })
      .collect();
    assert!(
      remaining_tasks
        .iter()
        .any(|t| t.task_id == tok_a2 && t.tenant_id == a.get()),
      "failed delete_retire_task must preserve task for retry"
    );

    plane
      .finish_tenant_destroy(a, tok_a2, None)
      .await
      .expect("retry after delete_retire_task error succeeds");
    plane
      .finish_tenant_destroy(a, tok_a2, None)
      .await
      .expect("idempotent replay returns Ok");

    // Unrelated prepared tenant B and active tenant C remain untouched until explicitly finished.
    assert!(plane.load_tenant(b).await.expect("b").is_some());
    assert!(plane.load_tenant(c).await.expect("c").is_some());
    plane
      .finish_tenant_destroy(b, tok_b, None)
      .await
      .expect("finish b");
    assert!(plane.load_tenant(b).await.expect("b gone").is_none());
    let _ = TenantRow::TABLE;
  });
}

#[derive(Clone, Default)]
struct RecordingPgAdapter {
  inner: HookEngineAdapter,
}

impl EngineAdapterSpi for RecordingPgAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "rec_pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    <HookEngineAdapter as EngineAdapterSpi>::validate_resource_name(name)
  }

  fn parse_config(raw: &[u8]) -> SpiResult<Vec<u8>> {
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> SpiResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    self.inner.provision(req).await
  }

  async fn retire(&self, req: &RetireReq) -> SpiResult<()> {
    self.inner.retire(req).await
  }
}

#[test]
fn if181_leaf_cascade_retire_drives_multi_engine_retire_and_survives_restart() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    let s3_adapter = HookEngineAdapter::default();
    let pg_adapter = RecordingPgAdapter::default();
    let hub = EngineHub::new(s3_adapter.clone()).with(pg_adapter.clone());

    let leaf_meta = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "leaf-multi",
        Some("leaf-multi"),
      )
      .await
      .expect("leaf");
    let leaf = TenantId::new(leaf_meta.tenant_id).expect("leaf id");
    let sess = session(leaf, 1, EngineId::S3);
    let r_s3 = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &sess,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "bucket-1",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect("s3 res");
    let r_pg = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &sess,
          namespace: "ns",
          engine_id: EngineId::PG,
          name: "pg-1",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect("pg res");
    assert_eq!(s3_adapter.resource_cnt(), 1);
    assert_eq!(pg_adapter.inner.resource_cnt(), 1);

    assert!(
      !plane
        .delete_tenant(TenantId::ROOT, leaf, true)
        .await
        .expect("queue")
    );

    // Inject failure on the 2nd engine retire (PG).
    pg_adapter.inner.fail_next_retire(1);
    let err = plane
      .drain_retire_with_hub(&hub)
      .await
      .expect_err("second engine retire failure must abort step and keep task");
    assert!(matches!(err, Error::Spi(SpiError::Backend(_))));

    // While incomplete: pending/retiring resource is still locatable, task remains, shortcut without hub is rejected.
    let pending = plane
      .pending_retire_resources_of(leaf)
      .await
      .expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].resource_id, r_pg.resource_id);
    assert_ne!(r_s3.resource_id, r_pg.resource_id);
    assert!(plane.load_tenant(leaf).await.expect("leaf kept").is_some());
    assert!(matches!(
      plane.retire_step().await,
      Err(Error::Spi(SpiError::EngineNotRegistered))
    ));

    // Restart: new TenantPlane drives remaining retirement to completion.
    let restarted = TenantPlane::new(kv.clone()).expect("restarted");
    let steps = restarted
      .drain_retire_with_hub(&hub)
      .await
      .expect("recover drain");
    assert!(steps >= 1);
    assert_eq!(
      restarted
        .drain_retire_with_hub(&hub)
        .await
        .expect("no tasks left"),
      0
    );
    assert_eq!(s3_adapter.resource_cnt(), 0);
    assert_eq!(pg_adapter.inner.resource_cnt(), 0);
    assert!(
      restarted
        .load_tenant(leaf)
        .await
        .expect("leaf gone")
        .is_none()
    );

    // Recreating a same-name tenant and re-retiring does not affect the new tenant.
    let reborn_meta = restarted
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "leaf-multi",
        Some("leaf-multi"),
      )
      .await
      .expect("reborn");
    let reborn = TenantId::new(reborn_meta.tenant_id).expect("reborn id");
    let reborn_sess = session(reborn, 1, EngineId::S3);
    let _r_new = restarted
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &reborn_sess,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "bucket-new",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect("new res");
    assert_eq!(
      restarted
        .drain_retire_with_hub(&hub)
        .await
        .expect("extra drain"),
      0
    );
    assert_eq!(s3_adapter.resource_cnt(), 1);
    assert!(
      restarted
        .load_tenant(reborn)
        .await
        .expect("reborn intact")
        .is_some()
    );
  });
}

#[derive(Clone)]
struct PagingProbeAdapter {
  inner: HookEngineAdapter,
  kv: HookKvStore,
  first_retire_scanned_rows: Rc<Cell<Option<usize>>>,
  retired_order: Rc<RefCell<Vec<u64>>>,
}

impl EngineAdapterSpi for PagingProbeAdapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "probe_s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    <HookEngineAdapter as EngineAdapterSpi>::validate_resource_name(name)
  }

  fn parse_config(raw: &[u8]) -> SpiResult<Vec<u8>> {
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> SpiResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    self.inner.provision(req).await
  }

  async fn retire(&self, req: &RetireReq) -> SpiResult<()> {
    if self.first_retire_scanned_rows.get().is_none() {
      self
        .first_retire_scanned_rows
        .set(Some(self.kv.state.resource_rows_scanned.get()));
    }
    self.retired_order.borrow_mut().push(req.resource_id.get());
    self.inner.retire(req).await
  }
}

#[test]
fn if110_recover_resources_paginates_exclusively_with_bounded_queue() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if110-paged", None)
      .await
      .expect("t");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    plane.prepare_tenant(tid).await.expect("prep");

    let inner_adapter = HookEngineAdapter::default();
    let probe = PagingProbeAdapter {
      inner: inner_adapter.clone(),
      kv: kv.clone(),
      first_retire_scanned_rows: Rc::new(Cell::new(None)),
      retired_order: Rc::new(RefCell::new(Vec::new())),
    };
    let hub = EngineHub::new(probe.clone());
    let sess = session(tid, 1, EngineId::S3);

    // Seed > 3 pages (4 * page_limit) of mixed published (ACTIVE) and incomplete (PROVISIONING) resources.
    let total_rows = RESOURCE_RECOVERY_PAGE_LIMIT * 3 + 20;
    let mut expected_active_cnt = 0usize;
    let mut expected_pending_cnt = 0usize;
    for i in 0..total_rows {
      let name = format!("res-{i:04}");
      if i % 7 == 0 {
        kv.state
          .fail_commit_once_on_table
          .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
        // Also pause cleanup retire by failing first retire -> leaves RESOURCE_RETIRING in KV and instance in adapter.
        inner_adapter.fail_next_retire(1);
        let err = plane
          .provision_resource(
            &hub,
            &ResourceArgs {
              caller: &sess,
              namespace: "ns",
              engine_id: EngineId::S3,
              name: &name,
              config: b"cfg",
              password: None,
            },
          )
          .await
          .expect_err("leave pending resource");
        assert!(matches!(err, Error::Spi(SpiError::Backend(_))));
        expected_pending_cnt += 1;
      } else {
        let _ = plane
          .provision_resource(
            &hub,
            &ResourceArgs {
              caller: &sess,
              namespace: "ns",
              engine_id: EngineId::S3,
              name: &name,
              config: b"cfg",
              password: None,
            },
          )
          .await
          .expect("active res");
        expected_active_cnt += 1;
      }
    }
    assert!(expected_pending_cnt > 10);

    // Reset counters and run cold recovery.
    kv.state.reset_counters();
    probe.first_retire_scanned_rows.set(None);
    probe.retired_order.borrow_mut().clear();

    let cold = TenantPlane::new(kv.clone()).expect("cold");
    let recovered = cold.recover_resources(&hub, tid).await.expect("recover");
    assert_eq!(recovered, expected_pending_cnt);

    // First retire happened before scanning more than 1 page, and no scan exceeded 1 page.
    let before_first = probe
      .first_retire_scanned_rows
      .get()
      .expect("retire was invoked");
    assert!(
      before_first <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "scanned {before_first} rows before first retire, expected <= {RESOURCE_RECOVERY_PAGE_LIMIT}"
    );
    assert!(
      kv.state.max_resource_scan_limit.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "scan limit {} exceeded page limit {RESOURCE_RECOVERY_PAGE_LIMIT}",
      kv.state.max_resource_scan_limit.get()
    );
    assert!(
      kv.state.max_resource_scan_rows.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "peak rows per page {} exceeded page limit {RESOURCE_RECOVERY_PAGE_LIMIT}",
      kv.state.max_resource_scan_rows.get()
    );
    assert!(kv.state.resource_scan_cnt.get() >= 4, "must span > 3 pages");

    // Zero published resources were retired, and second recovery is a no-op.
    assert_eq!(
      inner_adapter.resource_cnt(),
      expected_active_cnt,
      "retire_calls={}, retired_order_len={}",
      inner_adapter.retire_calls(),
      probe.retired_order.borrow().len()
    );
    let active_cnt = cold
      .resources_of(tid)
      .await
      .expect("active")
      .into_iter()
      .filter(|r| r.state == RESOURCE_ACTIVE)
      .count();
    assert_eq!(active_cnt, expected_active_cnt);
    assert_eq!(
      cold.recover_resources(&hub, tid).await.expect("idempotent"),
      0
    );
    let _ = RESOURCE_PROVISIONING;
  });
}
