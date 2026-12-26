//! Regression tests for IF66, IF181, and IF182 cascade retirement and crash safety.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_rel_sys::{ResourceRow, ResourceRowKey, TenantRetireTaskRow, TenantRow};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::RelRow;
use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, ProvisionReq, ProvisionRes,
  RetireReq, TenantDestroySpi, TenantErr, TenantResult, sys_table_id,
};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{Error, RESOURCE_RETIRING, ResourceArgs, TenantPlane};

use crate::helpers::{
  HookEngineAdapter, HookKvStore, block_on, decode_rel_row, hook_hub, key_table, session,
};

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
    assert_eq!(r1_loaded.resource_id, r1.resource_id);
    assert!(r1_loaded.credential_id.expect("r1 credential id") > 0);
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
    assert_eq!(r2_loaded.resource_id, r2.resource_id);
    assert!(r2_loaded.credential_id.expect("r2 credential id") > 0);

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
    assert!(matches!(err, Error::Spi(TenantErr::Backend(_))));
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
        && row.state == RESOURCE_RETIRING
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
    assert!(matches!(blocked, Error::Spi(TenantErr::QuotaExceeded)));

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
    assert!(matches!(over, Error::Spi(TenantErr::QuotaExceeded)));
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
      Err(TenantErr::Conflict)
    ));
    assert!(matches!(
      plane.finish_tenant_destroy(c, 0, None).await,
      Err(TenantErr::InvalidArgument(_))
    ));
    assert!(matches!(
      plane.finish_tenant_destroy(c, 999_999, None).await,
      Err(TenantErr::Conflict)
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
      Err(TenantErr::Conflict)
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
    assert!(matches!(del_err, TenantErr::Backend(_)));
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
    assert_eq!(
      plane.load_tenant(b).await.expect("b").map(|m| m.tenant_id),
      Some(b.get())
    );
    assert_eq!(
      plane.load_tenant(c).await.expect("c").map(|m| m.tenant_id),
      Some(c.get())
    );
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

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    <HookEngineAdapter as EngineAdapterSpi>::validate_resource_name(name)
  }

  fn parse_config(raw: &[u8]) -> TenantResult<Vec<u8>> {
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    self.inner.provision(req).await
  }

  async fn retire(&self, req: &RetireReq) -> TenantResult<()> {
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
    assert!(matches!(err, Error::Spi(TenantErr::Backend(_))));

    // While incomplete: pending/retiring resource is still locatable, task remains, shortcut without hub is rejected.
    let pending = plane
      .pending_retire_resources_of(leaf)
      .await
      .expect("pending");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].resource_id, r_pg.resource_id);
    assert_ne!(r_s3.resource_id, r_pg.resource_id);
    assert_eq!(
      plane
        .load_tenant(leaf)
        .await
        .expect("leaf kept")
        .map(|m| m.tenant_id),
      Some(leaf.get())
    );
    assert!(matches!(
      plane.retire_step().await,
      Err(Error::Spi(TenantErr::EngineNotRegistered))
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
    assert_eq!(
      restarted
        .load_tenant(reborn)
        .await
        .expect("reborn intact")
        .map(|m| m.tenant_id),
      Some(reborn.get())
    );
  });
}
