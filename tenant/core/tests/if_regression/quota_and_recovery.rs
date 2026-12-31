//! Regression tests for IF62 and IF63 quota atomicity and retire retries.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_tenant::{
  AllocCategory, EngineHub, EventScope, TenantDestroySpi, TenantErr, TenantPlaneSpi, sys_table_id,
};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{Error, ResourceArgs, RuleArgs, TenantPlane};

use crate::helpers::{
  HookEngineAdapter, HookKvStore, block_on, hook_hub, join2, key_table, session,
};

#[test]
fn if62_parent_child_limit_atomic_under_concurrency_retire_and_upgrade() {
  block_on(Box::pin(async {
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
      let _ = plane_a
        .drain_retire_with_hub(&EngineHub::empty())
        .await
        .expect("drain");
      // Repeated drain must not over-credit quota.
      assert_eq!(
        plane_a
          .drain_retire_with_hub(&EngineHub::empty())
          .await
          .expect("second drain"),
        0
      );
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
    let _ = plane_a
      .drain_retire_with_hub(&EngineHub::empty())
      .await
      .expect("drain cleanup");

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
    assert!(matches!(over, Error::Spi(TenantErr::QuotaExceeded)));
    let _ = plane_a
      .delete_tenant(
        TenantId::ROOT,
        TenantId::new(c1.tenant_id).expect("c1 id"),
        true,
      )
      .await
      .expect("retire c1");
    let _ = plane_a
      .drain_retire_with_hub(&EngineHub::empty())
      .await
      .expect("drain c1");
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
  }));
}

#[test]
fn if63_and_if66_atomic_resource_quota_two_phase_recovery_and_retire_retry() {
  block_on(Box::pin(async {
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
    assert!(matches!(bad_pw, Error::Spi(TenantErr::InvalidCredential)));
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
    assert!(matches!(err2, Error::Spi(TenantErr::QuotaExceeded)));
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
    assert!(matches!(blocked, Error::Spi(TenantErr::QuotaExceeded)));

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

    assert!(matches!(
      plane
        .retire_resource(&EngineHub::empty(), &s1, rec.resource_id, false)
        .await,
      Err(Error::Spi(TenantErr::EngineNotRegistered))
    ));
    assert!(
      plane
        .get_resource(t1, rec.resource_id)
        .await
        .unwrap()
        .is_some(),
      "unknown adapter must not start retirement"
    );
    adapter.fail_next_retire(1);
    let retire_err = plane
      .retire_resource(&hub, &s1, rec.resource_id, false)
      .await
      .expect_err("retire must report engine failure");
    assert!(matches!(retire_err, Error::Spi(TenantErr::Backend(_))));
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
    assert_eq!(
      plane
        .get_resource(t1, rec_gen2.resource_id)
        .await
        .expect("gen 2 active")
        .map(|r| (r.resource_id, r.incarnation)),
      Some((rec_gen2.resource_id, 2))
    );
  }));
}

#[test]
fn if62_retire_retry_never_deletes_reused_name_or_slug_or_double_refunds_quota() {
  block_on(Box::pin(async {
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
      Err(TenantErr::Backend(_))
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
    assert!(matches!(over1, Error::Spi(TenantErr::QuotaExceeded)));

    // Case 2: Error injected after route txn (on delete_range) while T2 is retiring.
    let token2 = plane
      .prepare_tenant_destroy(t2, None)
      .await
      .expect("prepare t2");
    kv.state.fail_delete_range_once.set(true);
    assert!(matches!(
      plane.finish_tenant_destroy(t2, token2, None).await,
      Err(TenantErr::Backend(_))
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
    assert!(matches!(over2, Error::Spi(TenantErr::QuotaExceeded)));
  }));
}

#[test]
fn concurrent_allocations_keep_the_retryable_conflict_across_the_tenant_spi() {
  let outcome: Result<(), Error> = block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let a = TenantPlane::new(kv.clone()).expect("first core");
    let b = TenantPlane::new(kv.clone()).expect("second core");
    a.bootstrap_root(EngineMask::ALL).await.expect("root");
    let category = AllocCategory::Principal;
    let initial = TenantPlaneSpi::alloc_id(&a, category)
      .await
      .expect("allocate");
    // Each core reserves an independent `SYS_AUTOID` window, so concurrent
    // allocations no longer contend on one `global_alloc` hot row.
    let (left, right) = join2(
      TenantPlaneSpi::alloc_id(&a, category),
      TenantPlaneSpi::alloc_id(&b, category),
    )
    .await;
    let (left, right) = (left?, right?);
    assert!(left > initial);
    assert!(right > initial);
    assert_ne!(left, right);
    let next = TenantPlaneSpi::alloc_id(&b, category).await?;
    assert!(next > left.max(right));
    Ok(())
  }));
  assert!(
    outcome.is_ok(),
    "windowed allocations must succeed: {outcome:?}"
  );
}
