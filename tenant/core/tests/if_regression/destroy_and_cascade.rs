//! Regression tests for IF66, IF181, and IF182 cascade retirement and crash safety.

use core::{
  error::Error as StdError,
  future::Future,
  task::{Context, Poll, Waker},
};

use anydb_rel_sys::{
  GlobalRouteRow, GlobalRouteRowKey, ResourceRow, ResourceRowKey, TenantRetireTaskRow, TenantRow,
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
};
use anydb_spi_tenant::{
  AuthSession, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, ProvisionReq,
  ProvisionRes, RetireReq, TenantDestroySpi, TenantErr, TenantResult, sys_table_id,
};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, RowScratch, SchemaId, TenantId};
use anydb_tenant::{Error, RESOURCE_ACTIVE, RESOURCE_RETIRING, ResourceArgs, TenantPlane};

use crate::helpers::{
  HookEngineAdapter, HookKvStore, block_on, decode_rel_row, hook_hub, key_table, session,
};

#[test]
fn if66_never_retire_active_on_lost_ack_or_scan_race_and_claim_before_retire() {
  block_on(Box::pin(async {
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
    let mut fut_prov = Box::pin(plane.provision_resource(&hub, &args_r2));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut_prov.as_mut().poll(&mut cx), Poll::Pending));

    let cold = TenantPlane::new(kv.clone()).expect("cold");
    kv.state.suspend_after_resource_scan.set(true);
    let mut fut_rec = Box::pin(cold.recover_resources(&hub, tid));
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
        && let Some(row) = decode_rel_row::<ResourceRow>(&pair.key, &pair.val)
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
  }));
}

#[test]
fn if182_delete_task_error_propagates_and_invalid_tokens_leave_state_unchanged() {
  block_on(Box::pin(async {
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
      block_on(Box::pin(async {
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
      }))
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

    // Fail the first task-table commit. The test below separately targets the final delete.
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
          .then(|| decode_rel_row::<TenantRetireTaskRow>(&k, &v))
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
  }));
}

#[test]
fn if182_failed_queue_delete_replays_receipt_without_refunding_quota_twice()
-> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(async {
    let root = TenantId::ROOT;
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let row = plane
      .create_tenant(root, root, "if182-parent", None)
      .await?;
    let parent = TenantId::new(row.tenant_id).ok_or("invalid parent")?;
    plane
      .mutate_tenant(root, parent, |m| m.child_limit = 1)
      .await?;
    let row = plane.create_tenant(root, parent, "reused", None).await?;
    let child = TenantId::new(row.tenant_id).ok_or("invalid child")?;
    let token = plane.prepare_tenant_destroy(child, None).await?;
    // Do not consume the injected failure when the task first enters its cleanup phase.
    {
      let hook = &kv.state.yield_before_commit_table;
      hook.set(Some(sys_table_id::TENANT_CHILD.get()));
      let mut finish = Box::pin(plane.finish_tenant_destroy(child, token, None));
      assert!(
        finish
          .as_mut()
          .poll(&mut Context::from_waker(Waker::noop()))
          .is_pending()
      );
      hook.set(None);
      kv.state
        .fail_commit_once_on_table
        .set(Some(sys_table_id::TENANT_RETIRE_TASK.get()));
      assert!(matches!(finish.await, Err(TenantErr::Backend(_))));
    }
    assert_eq!(kv.state.fail_commit_once_on_table.get(), None);
    drop(plane);

    let cold = TenantPlane::new(kv.clone())?;
    assert!(cold.load_tenant_uncached(child).await?.is_none());
    let receipt = check_retire_receipt(&cold, child, Some(token)).await?;
    assert_eq!(receipt.resource_id, token);
    let row = cold.create_tenant(root, parent, "reused", None).await?;
    let replacement = TenantId::new(row.tenant_id).ok_or("invalid replacement")?;
    assert_ne!(replacement, child);
    cold.finish_tenant_destroy(child, token, None).await?;
    assert_eq!(check_retire_receipt(&cold, child, None).await?, receipt);

    let replay = TenantPlane::new(kv)?;
    replay.finish_tenant_destroy(child, token, None).await?;
    assert_eq!(check_retire_receipt(&replay, child, None).await?, receipt);
    assert_eq!(replay.children_of(parent).await?, [replacement]);
    assert!(matches!(
      replay.create_tenant(root, parent, "extra", None).await,
      Err(Error::Spi(TenantErr::QuotaExceeded))
    ));
    Ok(())
  }))
}

// This fixture has only one task. Inspect the durable receipt and the whole
// queue at one snapshot before giving recovery a chance to mask a missing write.
async fn check_retire_receipt(
  plane: &TenantPlane<HookKvStore>,
  target: TenantId,
  queued: Option<u64>,
) -> Result<GlobalRouteRow, Box<dyn StdError>> {
  const RETIRE_DONE: u8 = 3;
  let txn = plane
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(0),
      SchemaId::new(0),
      TenantRetireTaskRow::TABLE,
    )
    .await?;
  let key = GlobalRouteRowKey {
    route_key: format!("retire_done:{:020}", target.get()),
  };
  let receipt = GlobalRouteRow::get(&txn, &key)
    .await?
    .ok_or("missing receipt")?;
  assert_eq!(receipt.route_key, key.route_key);
  assert_eq!(receipt.tenant_id, target.get());
  assert_eq!(receipt.kind, RETIRE_DONE);
  let range = RowRange::all_in_shard(ShardKey::from_u64(TenantId::ROOT.get()), 2);
  let mut scan = txn.scan(TenantRetireTaskRow::TABLE, &range).await?;
  let mut batch = RowBatch::new();
  if let Some(token) = queued {
    assert_eq!(scan.next_batch(&mut batch, 2).await?, 1);
    let raw = batch.get(0).ok_or("missing queued retirement")?;
    let task = decode_static_row_at::<TenantRetireTaskRow>(
      TenantRetireTaskRow::TABLE,
      raw.shard,
      raw.handle,
      raw.val,
      &mut RowScratch::new(),
    )
    .map_err(|_| "invalid queued retirement")?;
    assert_eq!((task.tenant_id, task.task_id), (target.get(), token));
  }
  assert_eq!(scan.next_batch(&mut batch, 2).await?, 0);
  drop(scan);
  txn.rollback().await?;
  Ok(receipt)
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

// Keep raw row bytes so failure and isolation checks include every persisted field.
async fn destroy_snapshot(kv: &HookKvStore) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn StdError>> {
  Ok(
    kv.scan(
      &KeyRange::forward(vec![b's', 8], vec![b's', 9], 10_000),
      None,
      None,
    )
    .await?
    .into_iter()
    .map(|pair| (pair.key, pair.val))
    .collect(),
  )
}

// Builds one resource provision request for the multi-engine and reborn org checks.
fn res_args<'a>(caller: &'a AuthSession, engine_id: EngineId, name: &'a str) -> ResourceArgs<'a> {
  ResourceArgs {
    caller,
    namespace: "ns",
    engine_id,
    name,
    config: b"cfg",
    password: None,
  }
}

#[test]
fn if181_finish_with_hub_recovers_three_generation_multi_engine_destroy()
-> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(async {
    let root = TenantId::ROOT;
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let (s3, pg) = (HookEngineAdapter::default(), RecordingPgAdapter::default());
    let hub = EngineHub::new(s3.clone()).with(pg.clone());
    let mut target_li = Vec::new();
    let mut parent = root;
    for name in ["if181-parent", "if181-child", "if181-grandchild"] {
      let row = plane.create_tenant(root, parent, name, Some(name)).await?;
      parent = TenantId::new(row.tenant_id).ok_or("invalid tenant")?;
      target_li.push(parent);
    }
    let target = target_li[0];
    let row = plane
      .create_tenant(root, root, "if181-unrelated", None)
      .await?;
    let unrelated = TenantId::new(row.tenant_id).ok_or("invalid unrelated")?;
    plane
      .mutate_tenant(root, unrelated, |meta| meta.resource_limit = 2)
      .await?;
    let mut resource_li = Vec::new();
    let (mut grandchild_s3, mut grandchild_pg) = (0u64, 0u64);
    for &tenant in target_li.iter().chain([unrelated].iter()) {
      let caller = session(tenant, 1, EngineId::S3);
      for (engine, name) in [(EngineId::S3, "bucket"), (EngineId::PG, "database")] {
        let args = res_args(&caller, engine, name);
        let row = plane.provision_resource(&hub, &args).await?;
        if tenant == parent {
          if engine == EngineId::S3 {
            grandchild_s3 = row.resource_id;
          } else {
            grandchild_pg = row.resource_id;
          }
        }
        resource_li.push((tenant, row.resource_id));
      }
    }
    let queued_token = plane.prepare_tenant_destroy(unrelated, None).await?;
    assert_eq!(
      plane.collect_subtree_postorder(target).await?,
      target_li.iter().rev().copied().collect::<Vec<_>>()
    );
    let old_token = plane.prepare_tenant_destroy(target, None).await?;
    let token = plane.prepare_tenant_destroy(target, None).await?;
    assert_ne!(old_token, token);
    let before = destroy_snapshot(&kv).await?;
    for wrong in [old_token, queued_token] {
      assert!(matches!(
        plane
          .finish_tenant_destroy_with_hub(&hub, target, wrong, None)
          .await,
        Err(TenantErr::Conflict)
      ));
      assert_eq!(destroy_snapshot(&kv).await?, before);
    }

    // Missing adapters must not claim or retire any resource, including descendants.
    let resource_before: Vec<_> = before
      .iter()
      .filter(|(key, _)| key_table(key) == Some(sys_table_id::RESOURCE.get()))
      .cloned()
      .collect();
    assert!(matches!(
      plane
        .finish_tenant_destroy_with_hub(&EngineHub::empty(), target, token, None)
        .await,
      Err(TenantErr::EngineNotRegistered)
    ));
    let after_missing = destroy_snapshot(&kv).await?;
    assert!(after_missing.iter().any(|(key, val)| {
      key_table(key) == Some(sys_table_id::TENANT_RETIRE_TASK.get())
        && decode_rel_row::<TenantRetireTaskRow>(key, val)
          .is_some_and(|row| row.tenant_id == unrelated.get() && row.task_id == queued_token)
    }));
    let resource_after: Vec<_> = after_missing
      .iter()
      .filter(|(key, _)| key_table(key) == Some(sys_table_id::RESOURCE.get()))
      .cloned()
      .collect();
    assert_eq!(resource_after, resource_before);
    assert_eq!((s3.retire_calls(), pg.inner.retire_calls()), (0, 0));

    // Include the full tenant shard, including quota counters, plus global ownership.
    let mut unrelated_prefix = vec![b's', 8];
    unrelated_prefix.extend_from_slice(&unrelated.get().to_be_bytes());
    let unrelated_rows = |snapshot: &[(Vec<u8>, Vec<u8>)]| -> Vec<(Vec<u8>, Vec<u8>)> {
      snapshot
        .iter()
        .filter(|(key, val)| {
          if key.starts_with(&unrelated_prefix) {
            return true;
          }
          let table = key_table(key);
          let owner = if table == Some(sys_table_id::TENANT.get()) {
            decode_rel_row::<TenantRow>(key, val).map(|row| row.tenant_id)
          } else if table == Some(sys_table_id::RESOURCE.get()) {
            decode_rel_row::<ResourceRow>(key, val).map(|row| row.tenant_id)
          } else if table == Some(sys_table_id::TENANT_RETIRE_TASK.get()) {
            decode_rel_row::<TenantRetireTaskRow>(key, val).map(|row| row.tenant_id)
          } else if table == Some(sys_table_id::GLOBAL_ROUTE.get()) {
            decode_rel_row::<GlobalRouteRow>(key, val).map(|row| row.tenant_id)
          } else {
            None
          };
          owner == Some(unrelated.get())
        })
        .cloned()
        .collect()
    };
    let isolated = unrelated_rows(&before);
    assert_eq!(unrelated_rows(&after_missing), isolated);
    // Retire runs in ascending `resource_id` order; fail the second grandchild resource
    // so the first succeeds, persists its cursor, and cold recovery skips it cleanly.
    let (first_id, second_id, failed_engine, after_fail_cnt, expected_calls) =
      if grandchild_pg < grandchild_s3 {
        s3.fail_next_retire(1);
        (grandchild_pg, grandchild_s3, EngineId::S3, (4, 3), (4, 3))
      } else {
        pg.inner.fail_next_retire(1);
        (grandchild_s3, grandchild_pg, EngineId::PG, (3, 4), (3, 4))
      };
    assert!(matches!(
      plane
        .finish_tenant_destroy_with_hub(&hub, target, token, None)
        .await,
      Err(TenantErr::Backend(_))
    ));
    assert_eq!((s3.retire_calls(), pg.inner.retire_calls()), (1, 1));
    assert_eq!((s3.resource_cnt(), pg.inner.resource_cnt()), after_fail_cnt);
    assert!(plane.load_tenant_uncached(target).await?.is_some());
    assert!(
      plane
        .load_tenant_uncached(parent)
        .await?
        .ok_or("missing suspended descendant")?
        .suspended
    );
    let pending = plane.pending_retire_resources_of(parent).await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(
      (pending[0].resource_id, pending[0].engine_id),
      (second_id, failed_engine.get())
    );
    let failed = destroy_snapshot(&kv).await?;
    let first_cursor = first_id.to_be_bytes().to_vec();
    assert!(failed.iter().any(|(key, val)| {
      key_table(key) == Some(sys_table_id::TENANT_RETIRE_TASK.get())
        && decode_rel_row::<TenantRetireTaskRow>(key, val)
          .is_some_and(|row| row.tenant_id == parent.get() && row.cursor == first_cursor)
    }));
    assert!(failed.iter().any(|(key, val)| {
      key_table(key) == Some(sys_table_id::TENANT_RETIRE_TASK.get())
        && decode_rel_row::<TenantRetireTaskRow>(key, val)
          .is_some_and(|row| row.tenant_id == target.get() && row.task_id == token)
    }));
    assert_eq!(unrelated_rows(&failed), isolated);
    assert!(matches!(
      plane.prepare_tenant_destroy(target, None).await,
      Err(TenantErr::Conflict)
    ));
    assert_eq!(destroy_snapshot(&kv).await?, failed);
    drop(plane);

    let cold = TenantPlane::new(kv.clone())?;
    cold
      .finish_tenant_destroy_with_hub(&hub, target, token, None)
      .await?;
    assert_eq!((s3.retire_calls(), pg.inner.retire_calls()), expected_calls);
    assert_eq!((s3.resource_cnt(), pg.inner.resource_cnt()), (1, 1));
    for &tenant in &target_li {
      assert!(cold.load_tenant_uncached(tenant).await?.is_none());
    }
    for &(tenant, resource) in &resource_li {
      let loaded = cold.get_resource(tenant, resource).await?;
      assert_eq!(loaded.is_some(), tenant == unrelated);
      if tenant == unrelated {
        assert_eq!(
          loaded.ok_or("missing unrelated resource")?.state,
          RESOURCE_ACTIVE
        );
      }
    }
    let finished = destroy_snapshot(&kv).await?;
    assert_eq!(unrelated_rows(&finished), isolated);
    for (key, val) in &finished {
      if key_table(key) == Some(sys_table_id::TENANT_RETIRE_TASK.get()) {
        let task = decode_rel_row::<TenantRetireTaskRow>(key, val).ok_or("invalid task")?;
        assert_eq!(
          (task.tenant_id, task.task_id),
          (unrelated.get(), queued_token)
        );
      }
      if key_table(key) == Some(sys_table_id::GLOBAL_ROUTE.get()) {
        let route = decode_rel_row::<GlobalRouteRow>(key, val).ok_or("invalid global route")?;
        if target_li.iter().any(|id| id.get() == route.tenant_id) {
          // Completion receipts are durable, but no slug or resource owner may dangle.
          assert_eq!(route.kind, 3);
        }
      }
    }
    cold
      .finish_tenant_destroy_with_hub(&hub, target, token, None)
      .await?;
    let replay = TenantPlane::new(kv.clone())?;
    replay
      .finish_tenant_destroy_with_hub(&hub, target, token, None)
      .await?;
    assert_eq!(destroy_snapshot(&kv).await?, finished);
    assert_eq!((s3.retire_calls(), pg.inner.retire_calls()), expected_calls);
    assert!(matches!(
      replay
        .finish_tenant_destroy_with_hub(&hub, target, old_token, None)
        .await,
      Err(TenantErr::Conflict)
    ));
    // One released child slot can be reused. Replay must not refund it again.
    replay
      .mutate_tenant(root, root, |meta| meta.child_limit = 2)
      .await?;
    let row = replay
      .create_tenant(root, root, "if181-parent", Some("if181-parent"))
      .await?;
    let reborn = TenantId::new(row.tenant_id).ok_or("invalid reborn")?;
    assert_ne!(reborn, target);
    replay
      .mutate_tenant(root, reborn, |meta| meta.resource_limit = 1)
      .await?;
    let reborn_sess = session(reborn, 1, EngineId::S3);
    let bucket_args = res_args(&reborn_sess, EngineId::S3, "bucket");
    let reborn_s3 = replay.provision_resource(&hub, &bucket_args).await?;
    replay
      .finish_tenant_destroy_with_hub(&hub, target, token, None)
      .await?;
    assert!(matches!(
      replay
        .finish_tenant_destroy_with_hub(&hub, target, old_token, None)
        .await,
      Err(TenantErr::Conflict)
    ));
    let reborn_pending = replay.pending_retire_resources_of(reborn).await?;
    assert_eq!(reborn_pending.len(), 1);
    assert_eq!(reborn_pending[0].resource_id, reborn_s3.resource_id);
    assert_eq!(reborn_pending[0].state, RESOURCE_ACTIVE);
    assert_eq!((s3.retire_calls(), pg.inner.retire_calls()), expected_calls);
    let second_args = res_args(&reborn_sess, EngineId::S3, "bucket-2");
    assert!(matches!(
      replay.provision_resource(&hub, &second_args).await,
      Err(Error::Spi(TenantErr::QuotaExceeded))
    ));
    assert!(matches!(
      replay
        .create_tenant(root, root, "if181-over-quota", None)
        .await,
      Err(Error::Spi(TenantErr::QuotaExceeded))
    ));
    assert!(replay.load_tenant_uncached(reborn).await?.is_some());
    assert_eq!(unrelated_rows(&destroy_snapshot(&kv).await?), isolated);
    Ok(())
  }))
}
