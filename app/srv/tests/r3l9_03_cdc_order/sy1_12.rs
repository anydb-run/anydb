//! Regression tests for SY1_12:
//! - Narrowed `sys_meta_cfg` subscription ranges without `[b"s", b"u")`
//! - Fail-closed `InvalidationKey::OrgRevoked` on corrupt `TENANT` SROW payloads
//!   and `InvalidationKey::All` on corrupt R03 control-plane keys
//! - Out-of-order batch arrival waiting for in-flight earlier batch before projecting
//! - Cancellation mid-apply followed by ordered resume

use anydb_pg_engine::{
  SharedEngineCfg,
  cdc_feed::{coalesce_batch_invalidation_li, sys_meta_cfg},
};
use anydb_spi_type::EngineId;
use hio::{Either, select};

use super::*;

#[test]
fn sy1_12_sys_meta_cfg_excludes_broad_s_to_u_range_and_corrupt_srow_r03_fail_closed() -> TestResult
{
  let cfg = sys_meta_cfg(Tso::ZERO);
  assert!(!cfg.key_range_li.is_empty());
  assert!(
    !cfg
      .key_range_li
      .iter()
      .any(|(start, end)| start.as_slice() <= b"s".as_slice() && end.as_slice() >= b"u".as_slice()),
    "control-plane CDC must not subscribe to the overly broad [b\"s\", b\"u\") range"
  );

  // Direct projection check: corrupt TENANT SROW payload -> OrgRevoked for every core engine;
  // corrupt R03 colocated key -> InvalidationKey::All fail-closed.
  let corrupt_srow = CdcChange::put(
    tenant_row_key(77),
    vec![0xff, 0x00, 0xba, 0xad],
    Tso::ZERO,
    Tso::new(10),
  );
  let corrupt_r03_key = CdcChange::put(
    vec![b's', 8, 0, 0, 0, 0, 0, 0, 0, 77, b'x'],
    vec![0x01],
    Tso::ZERO,
    Tso::new(11),
  );
  let mut coalesced = Vec::new();
  coalesce_batch_invalidation_li(
    &[corrupt_srow.clone(), corrupt_r03_key.clone()],
    &mut coalesced,
  );
  assert!(coalesced.iter().any(|(key, _)| {
    matches!(
      key,
      InvalidationKey::OrgRevoked {
        org_id,
        engine: EngineId::PG,
      } if org_id.get() == 77
    )
  }));
  assert!(
    coalesced
      .iter()
      .any(|(key, _)| matches!(key, InvalidationKey::All))
  );

  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let mc_cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        worker_core_cnt: 2,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let (mut instance, _ctrl, _raw) = ctrl_instance(mc_cfg).await?;
    let engine = instance.engine_handle();
    let (org, _db, _role) = engine
      .seed("sy1_12_t", "sy1_12_db", "admin", TimeoutCeiling::default())
      .await?;
    for core in 1..instance.core_cnt() {
      let _ = instance.drain_watch(core);
    }

    push_batch(CdcChangeBatch {
      slot: KeyspaceSlot::Sys,
      resolved_ts: Tso::new(800),
      change_li: vec![CdcChange::put(
        tenant_row_key(org.tenant_id),
        vec![0xff, 0x00, 0xba, 0xad],
        Tso::ZERO,
        Tso::new(800),
      )],
    });
    instance.infra_tick().await?;
    for core in 1..instance.core_cnt() {
      let events = instance.drain_watch(core);
      assert!(
        events.iter().any(|ev| {
          matches!(
            ev.payload,
            WatchPayload::Invalidation(InvalidationKey::OrgRevoked {
              org_id,
              engine: EngineId::PG,
            }) if org_id.get() == org.tenant_id
          )
        }),
        "worker core {core} must receive OrgRevoked fail-closed on corrupt TENANT SROW payload"
      );
    }

    push_batch(CdcChangeBatch {
      slot: KeyspaceSlot::Sys,
      resolved_ts: Tso::new(801),
      change_li: vec![corrupt_r03_key],
    });
    instance.infra_tick().await?;
    for core in 1..instance.core_cnt() {
      let events = instance.drain_watch(core);
      assert!(
        events
          .iter()
          .any(|ev| matches!(ev.payload, WatchPayload::Invalidation(InvalidationKey::All))),
        "worker core {core} must receive InvalidationKey::All fail-closed on corrupt R03 key"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sy1_12_later_batch_completion_waits_for_earlier_batch_before_projecting() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, _db, _role) = engine
      .seed(
        "sy1_12_ooo",
        "sy1_12_ooo_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    let admin = TenantPlane::new(raw)?;

    // Seed `suspended=true` through the engine's own tenant plane so both the local gate
    // cache and KV start out suspended, then re-warm `rule_cache` after `set_suspended`
    // bumped `meta.epoch` and evicted the stale rule entry.
    engine
      .tenant_plane()
      .set_suspended(TenantId::ROOT, tid, true)
      .await?;
    assert!(engine.tenant_plane().load_gate(tid).await?.suspended);
    engine.tenant_plane().load_rules(tid).await?;
    ctrl.read_seq.borrow_mut().clear();

    // Batch 1 (`suspended=false`) pauses in flight; batch 2 (`suspended=true`) is queued immediately.
    admin.set_suspended(TenantId::ROOT, tid, false).await?;
    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(810)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    admin.set_suspended(TenantId::ROOT, tid, true).await?;
    push_batch(tenant_put_batch(tid.get(), Tso::new(820)));
    instance.infra_tick().await?;
    for _ in 0..8 {
      yield_now().await;
    }

    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1]);
    assert!(
      engine.tenant_plane().cached_gate(tid).suspended,
      "batch 2 must wait in FIFO queue while batch 1 is paused"
    );

    ctrl.resume_notify.notify_one();
    // Batch 1 reads the tenant row for `fetch_tenant_uncached` and then for
    // `fetch_rules_from_epoch_uncached`, where the `suspended=true` commit made
    // during the pause bumped `epoch`, so that call retries once (read 3) and
    // batch 2 supplies reads 4 and 5.
    for _ in 0..64 {
      if ctrl.read_seq.borrow().len() >= 5 && engine.tenant_plane().cached_gate(tid).suspended {
        break;
      }
      yield_now().await;
    }
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4, 5]);
    assert!(
      engine.tenant_plane().cached_gate(tid).suspended,
      "batch 2 (`suspended=true`) must be the final projection after batch 1 commits"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sy1_12_cancel_mid_apply_and_resume_preserves_batch_order() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, _db, _role) = engine
      .seed(
        "sy1_12_cancel",
        "sy1_12_cancel_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    assert!(!engine.tenant_plane().load_gate(tid).await?.suspended);
    let admin = TenantPlane::new(raw)?;

    // Fail batch 1 (`ts=900`) into the retry buffer, then queue batch 2 (`ts=910`).
    admin.set_suspended(TenantId::ROOT, tid, true).await?;
    ctrl.fail_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(900)));
    instance.infra_tick().await?;
    for _ in 0..8 {
      yield_now().await;
    }
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(900));

    // Cancel `infra_tick` mid-replay while `replay_failed` is paused on KV read.
    ctrl.fail_next.set(false);
    ctrl.read_seq.borrow_mut().clear();
    ctrl.pause_next.set(true);
    push_batch(empty_batch(Tso::new(905)));
    let cancelled = matches!(
      select(instance.infra_tick(), ctrl.hit_notify.notified()).await,
      Either::Right(())
    );
    assert!(cancelled, "select must drop infra_tick mid-replay");
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(900));
    assert!(!engine.tenant_plane().cached_gate(tid).suspended);

    // Resume recovery first: cancelled batch 1 (`ts=900`, `suspended=true`) replays cleanly.
    ctrl.read_seq.borrow_mut().clear();
    push_batch(empty_batch(Tso::new(906)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2]);
    assert!(engine.tenant_plane().cached_gate(tid).suspended);

    // Commit newer state for batch 2 (`ts=910`, `suspended=false`) and verify strict FIFO continuation.
    admin.set_suspended(TenantId::ROOT, tid, false).await?;
    push_batch(tenant_put_batch(tid.get(), Tso::new(910)));
    instance.infra_tick().await?;
    for _ in 0..32 {
      if ctrl.read_seq.borrow().len() >= 4 && !engine.tenant_plane().cached_gate(tid).suspended {
        break;
      }
      yield_now().await;
    }
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4]);
    assert!(!engine.tenant_plane().cached_gate(tid).suspended);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
