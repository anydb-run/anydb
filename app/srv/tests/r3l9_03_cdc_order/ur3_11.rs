//! Regression tests for `UR3_11`: `replay_failed` in-flight exclusivity,
//! ordered retry-fence drain, retry watermark retention, and cancellation safety
//! via `ReplayGuard`.
//!
//! Assertions observe state exclusively through public instance and tenant-plane
//! surfaces (`tenant_cdc_retry_len`, `tenant_cdc_retry_ts`, tenant row read
//! ordering, and cached tenant gates) without hidden injection seams.

use core::time::Duration;
use std::time::Instant;

use hio::{Either, select, spawn_local};
use hio_exec::sleep;

use super::*;

/// Tenant row read count plus whether `tid_b` overtook while a replay was parked.
type OverlapObs = Rc<Cell<Option<(usize, bool)>>>;

/// Polls an observable state predicate up to a bounded deadline.
async fn wait_until(mut cond: impl FnMut() -> bool, msg: &str) -> TestResult {
  let deadline = Instant::now() + Duration::from_millis(500);
  while !cond() {
    if Instant::now() >= deadline {
      return Err(msg.into());
    }
    yield_now().await;
  }
  Ok(())
}

/// Seeds tenants `a` and `b`, warms both gate slots, and returns their ids plus
/// the encoded tenant row of `a`.
async fn seed_tenant_pair<P: anydb_spi_tenant::TenantPlaneSpi + 'static>(
  engine: &Rc<EngineCtx<CtrlKvStore, P>>,
  raw: &ScopedMemKvStore,
  tag: &str,
) -> Result<(TenantId, TenantId, Vec<u8>), Box<dyn error::Error>> {
  let (org_a, _db_a, _role_a) = engine
    .seed(
      &format!("{tag}_a"),
      &format!("{tag}_db_a"),
      "admin",
      TimeoutCeiling::default(),
    )
    .await?;
  let (org_b, _db_b, _role_b) = engine
    .seed(
      &format!("{tag}_b"),
      &format!("{tag}_db_b"),
      "admin",
      TimeoutCeiling::default(),
    )
    .await?;
  let tid_a = TenantId::new(org_a.tenant_id).ok_or("zero tenant a")?;
  let tid_b = TenantId::new(org_b.tenant_id).ok_or("zero tenant b")?;
  engine.tenant_plane().load_gate(tid_a).await?;
  engine.tenant_plane().load_gate(tid_b).await?;
  let val_a = raw
    .get(&tenant_row_key(tid_a.get()), None, None)
    .await?
    .ok_or("seeded tenant a row")?;
  Ok((tid_a, tid_b, val_a))
}

/// Drives the instance into the `UR3_11` replay state: the worker is parked on
/// `tid_a@100` while `tid_b@200` stays pending in the FIFO queue, `tid_a@100`
/// fails into `retry_li`, and the resulting feed gap is consumed once so the next
/// feed batch reaches `replay_failed`.
async fn park_failed_tenant_a(
  instance: &mut CtrlInstance,
  ctrl: &TenantReadCtrl,
  tid_a: TenantId,
  tid_b: TenantId,
  val_a: &[u8],
) -> TestResult {
  ctrl.pause_next.set(true);
  push_batch(tenant_batch([tid_a.get()], val_a, Tso::new(100)));
  instance.infra_tick().await?;
  ctrl.hit_notify.notified().await;

  push_batch(tenant_batch([tid_b.get()], val_a, Tso::new(200)));
  instance.infra_tick().await?;

  ctrl.fail_next.set(true);
  ctrl.resume_notify.notify_one();
  wait_until(
    || instance.tenant_cdc_retry_len() == (1, 1),
    "parked tid_a@100 did not enter retry queue",
  )
  .await?;
  assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
  assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(100));
  ctrl.fail_next.set(false);
  // `CatalogFeed::next` consumes `gap_ts` and raises the gap, keeping `[tid_a@100]`.
  assert!(matches!(tick_err(instance).await?, AnydbError::Cdc(_)));
  assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
  assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(100));
  Ok(())
}

/// Fails `tid_a` without queuing `tid_b`, then consumes the raised feed gap so
/// the next feed batch enters `replay_failed`.
async fn fail_single_tenant_a(
  instance: &mut CtrlInstance,
  ctrl: &TenantReadCtrl,
  tid_a: TenantId,
  val_a: &[u8],
  ts: Tso,
) -> TestResult {
  ctrl.fail_next.set(true);
  push_batch(tenant_batch([tid_a.get()], val_a, ts));
  instance.infra_tick().await?;
  wait_until(
    || instance.tenant_cdc_retry_len() == (1, 1),
    "single tid_a failure did not enter retry queue",
  )
  .await?;
  assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
  assert_eq!(instance.tenant_cdc_retry_ts(), ts);
  ctrl.fail_next.set(false);
  assert!(matches!(tick_err(instance).await?, AnydbError::Cdc(_)));
  assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
  assert_eq!(instance.tenant_cdc_retry_ts(), ts);
  Ok(())
}

#[test]
fn ur3_11_replay_failed_sets_in_flight_and_blocks_newer_pending_overtake() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (tid_a, tid_b, val_a) = seed_tenant_pair(&engine, &raw, "ur3_11").await?;
    let admin_plane = TenantPlane::new(raw)?;
    park_failed_tenant_a(&mut instance, &ctrl, tid_a, tid_b, &val_a).await?;

    // Mutate both `tid_a` and `tid_b` in KV so replay vs pending order is observable.
    admin_plane
      .set_suspended(TenantId::ROOT, tid_a, true)
      .await?;
    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;

    // Fail one replay synchronously: `ReplayGuard::drop` re-queues `[tid_a@100]` and
    // fires `wake.notify_one()`, so the parked worker is runnable ahead of the next
    // tick and gets scheduled at that tick's first suspension point, the replay await.
    ctrl.fail_next.set(true);
    push_batch(empty_batch(Tso::new(140)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));

    ctrl.read_seq.borrow_mut().clear();
    ctrl.fail_next.set(false);
    // Suspend `replay_failed(&[tid_a@100])` mid-apply and arm `pause_org` on `tid_b`
    // so an overtaking worker fires `hit_notify` immediately during the overlap check.
    ctrl.pause_next.set(true);
    ctrl.pause_org.set(Some(tid_b.get()));
    push_batch(empty_batch(Tso::new(150)));
    let seen_overlap: OverlapObs = Rc::new(Cell::new(None));
    let seen_clone = Rc::clone(&seen_overlap);
    let ctrl_obs = ctrl.clone();
    let engine_obs = Rc::clone(&engine);
    spawn_local(async move {
      ctrl_obs.hit_notify.notified().await;
      let hit = select(
        ctrl_obs.hit_notify.notified(),
        sleep(Duration::from_millis(10)),
      )
      .await;
      let reads = ctrl_obs.read_seq.borrow().len();
      let overtaken =
        matches!(hit, Either::Left(())) || engine_obs.tenant_plane().cached_gate(tid_b).suspended;
      seen_clone.set(Some((reads, overtaken)));
      ctrl_obs.resume_notify.notify_one();
    });
    instance.infra_tick().await?;

    assert_eq!(
      seen_overlap.get(),
      Some((1, false)),
      "a woken worker must not run pending ts=200 while replay_failed holds in_flight=true"
    );
    assert!(
      engine.tenant_plane().cached_gate(tid_a).suspended,
      "tid_a@100 replay must commit before tid_b@200 executes"
    );
    // Now `tid_b@200` enters KV read 3 and pauses on `pause_org`.
    ctrl.hit_notify.notified().await;
    assert!(!engine.tenant_plane().cached_gate(tid_b).suspended);
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3]);
    ctrl.resume_notify.notify_one();
    wait_until(
      || engine.tenant_plane().cached_gate(tid_b).suspended,
      "tid_b@200 did not finish after replay_failed released in_flight",
    )
    .await?;
    assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
    // `tid_a@100` replay reads 1..=2 first; only then may `tid_b@200` read 3..=4.
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4]);
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ur3_11_replay_drains_retry_fence_and_readmits_failed_tenant() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (tid_a, tid_b, val_a) = seed_tenant_pair(&engine, &raw, "ur3_11_wm").await?;
    let admin_plane = TenantPlane::new(raw)?;

    // Fail `tid_a@100`, then consume `gap_ts` via feed recovery while retaining it.
    ctrl.fail_next.set(true);
    push_batch(tenant_batch([tid_a.get()], &val_a, Tso::new(100)));
    instance.infra_tick().await?;
    wait_until(
      || instance.tenant_cdc_retry_len() == (1, 1),
      "failed tid_a@100 did not enter retry queue",
    )
    .await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    ctrl.fail_next.set(false);
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));

    // A second failing replay must keep exactly the same single fenced event.
    ctrl.fail_next.set(true);
    push_batch(empty_batch(Tso::new(120)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));

    // Mutate `tid_b` in KV so the newer batch is observable once the fence drains.
    ctrl.fail_next.set(false);
    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;
    ctrl.read_seq.borrow_mut().clear();

    // A successful replay empties the fence, then the newer `tid_b@200` batch applies.
    push_batch(tenant_batch([tid_b.get()], &val_a, Tso::new(200)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);
    // The drained watermark must leave no stale gap behind on the following tick.
    push_batch(empty_batch(Tso::new(250)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);
    wait_until(
      || engine.tenant_plane().cached_gate(tid_b).suspended,
      "tid_b@200 did not apply after retry fence drained",
    )
    .await?;
    assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
    // Replay of `tid_a@100` reads 1..=2 before the newer batch reads 3..=4.
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4]);

    // The drained fence must re-admit a later failure of the very same tenant.
    ctrl.fail_next.set(true);
    push_batch(tenant_batch([tid_a.get()], &val_a, Tso::new(300)));
    instance.infra_tick().await?;
    wait_until(
      || instance.tenant_cdc_retry_len() == (1, 1),
      "re-admitted tid_a@300 did not enter retry queue",
    )
    .await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(300));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ur3_11_dropping_replay_failed_resets_in_flight_and_restores_events() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (tid_a, tid_b, val_a) = seed_tenant_pair(&engine, &raw, "ur3_11_drop").await?;
    let admin_plane = TenantPlane::new(raw)?;
    park_failed_tenant_a(&mut instance, &ctrl, tid_a, tid_b, &val_a).await?;
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(100));

    // Mutate both `tid_a` and `tid_b` in KV so post-cancel replay order is observable.
    admin_plane
      .set_suspended(TenantId::ROOT, tid_a, true)
      .await?;
    admin_plane
      .set_suspended(TenantId::ROOT, tid_b, true)
      .await?;
    assert!(!engine.tenant_plane().cached_gate(tid_a).suspended);
    assert!(!engine.tenant_plane().cached_gate(tid_b).suspended);

    // Drop `infra_tick` while `replay_failed(&[tid_a@100])` is suspended inside `apply_cdc`.
    ctrl.read_seq.borrow_mut().clear();
    ctrl.pause_next.set(true);
    ctrl.pause_org.set(Some(tid_b.get()));
    push_batch(empty_batch(Tso::new(150)));
    let cancelled = matches!(
      select(instance.infra_tick(), ctrl.hit_notify.notified()).await,
      Either::Right(())
    );
    assert!(cancelled, "select must drop infra_tick mid-replay");

    // `ReplayGuard::drop` must restore `[tid_a@100]` at `ts=100` and wake the worker.
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(100));
    assert!(!engine.tenant_plane().cached_gate(tid_a).suspended);
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1]);
    let overtake = select(ctrl.hit_notify.notified(), sleep(Duration::from_millis(10))).await;
    assert!(
      matches!(overtake, Either::Right(())),
      "woken worker must keep `tid_b@200` behind the restored retry event"
    );
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(100));
    assert!(!engine.tenant_plane().cached_gate(tid_a).suspended);
    assert!(
      !engine.tenant_plane().cached_gate(tid_b).suspended,
      "`tid_b@200` must not overtake the restored retry event"
    );
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1]);

    // Clear `read_seq` and keep `pause_org` on `tid_b` so recovery proves `tid_a@100`
    // replays first (`1..=2`) and commits before `tid_b@200` starts (`3..=4`).
    ctrl.read_seq.borrow_mut().clear();
    push_batch(empty_batch(Tso::new(151)));
    assert!(
      instance.infra_tick().await.is_ok(),
      "a dropped replay must release `in_flight` so the next tick replays it"
    );
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);
    assert!(
      engine.tenant_plane().cached_gate(tid_a).suspended,
      "oldest restored event `tid_a@100` must replay before `tid_b@200`"
    );

    ctrl.hit_notify.notified().await;
    assert!(!engine.tenant_plane().cached_gate(tid_b).suspended);
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3]);
    ctrl.resume_notify.notify_one();
    wait_until(
      || engine.tenant_plane().cached_gate(tid_b).suspended,
      "tid_b@200 did not finish after restored tid_a@100 replayed",
    )
    .await?;
    assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4]);
    drop(engine);
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ur3_11_retry_watermark_retains_highest_ts_across_failures_and_saturation() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (tid_a, _tid_b, val_a) = seed_tenant_pair(&engine, &raw, "ur3_11_wm_race").await?;
    let admin_plane = TenantPlane::new(raw)?;
    let cap = CtrlInstance::TENANT_CDC_RETRY_FENCE;

    // A single failure records ts=100; repeated failed replays must not zero it.
    fail_single_tenant_a(&mut instance, &ctrl, tid_a, &val_a, Tso::new(100)).await?;
    ctrl.fail_next.set(true);
    push_batch(empty_batch(Tso::new(120)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(100));

    ctrl.fail_next.set(false);
    push_batch(empty_batch(Tso::new(130)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);

    // Park the worker and saturate the FIFO queue with a higher timestamp (`ts=900`)
    // so `enqueue` raises the retry watermark via `retry_pending_events` and retains it
    // across gap consumption and failed replays until the fence fully drains.
    ctrl.read_seq.borrow_mut().clear();
    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid_a.get(), Tso::new(300)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;
    for idx in 1..=64_u64 {
      push_batch(tenant_batch(
        (0..64).map(|n| 50_000 + idx * 100 + n),
        &val_a,
        Tso::new(300 + idx),
      ));
    }
    while !BATCH_QUEUE.with(|q| q.borrow().is_empty()) {
      for core in 1..instance.core_cnt() {
        let _ = instance.drain_watch(core);
      }
      instance.infra_tick().await?;
    }

    let overflow_li: Vec<u64> = [tid_a.get()]
      .into_iter()
      .chain((1..cap as u64 + 64).map(|n| 60_000 + n))
      .collect();
    push_batch(tenant_batch(overflow_li, &val_a, Tso::new(900)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(900));

    // Gap consumption retains `retry_ts=900`.
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(900));

    // Release the paused worker and wait for its second read to complete before arming `fail_next`.
    ctrl.resume_notify.notify_one();
    wait_until(
      || ctrl.read_seq.borrow().len() >= 2,
      "paused worker tid_a@300 did not finish before replay failure check",
    )
    .await?;
    admin_plane
      .set_suspended(TenantId::ROOT, tid_a, true)
      .await?;
    ctrl.fail_next.set(true);
    push_batch(empty_batch(Tso::new(905)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (cap, cap));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(900));

    ctrl.fail_next.set(false);
    push_batch(empty_batch(Tso::new(910)));
    instance.infra_tick().await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);
    wait_until(
      || engine.tenant_plane().cached_gate(tid_a).suspended,
      "tid_a did not converge after saturation replay drained",
    )
    .await?;

    drop(engine);
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ur3_11_block_replay_then_deliver_new_event_two_rounds() -> TestResult {
  for round in 0..2 {
    BATCH_QUEUE.with(|q| q.borrow_mut().clear());
    Runtime::new()?.block_on(Box::pin(async {
      let tag = format!("ur3_11_seq_{round}");
      let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
      let engine = instance.engine_handle();
      let (tid_a, tid_b, val_a) = seed_tenant_pair(&engine, &raw, &tag).await?;
      let admin_plane = TenantPlane::new(raw)?;
      fail_single_tenant_a(&mut instance, &ctrl, tid_a, &val_a, Tso::new(100)).await?;

      admin_plane
        .set_suspended(TenantId::ROOT, tid_a, true)
        .await?;
      admin_plane
        .set_suspended(TenantId::ROOT, tid_b, true)
        .await?;
      ctrl.read_seq.borrow_mut().clear();

      // Park old event replay first, deliver a new event while blocked, then release.
      ctrl.pause_next.set(true);
      push_batch(empty_batch(Tso::new(150)));
      let ctrl_obs = ctrl.clone();
      let engine_obs = Rc::clone(&engine);
      let val_b = val_a.clone();
      spawn_local(async move {
        ctrl_obs.hit_notify.notified().await;
        push_batch(tenant_batch([tid_b.get()], &val_b, Tso::new(200)));
        sleep(Duration::from_millis(10)).await;
        assert_eq!(ctrl_obs.read_seq.borrow().as_slice(), &[1]);
        assert!(!engine_obs.tenant_plane().cached_gate(tid_a).suspended);
        assert!(!engine_obs.tenant_plane().cached_gate(tid_b).suspended);
        ctrl_obs.resume_notify.notify_one();
      });
      instance.infra_tick().await?;

      assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
      assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);
      assert!(engine.tenant_plane().cached_gate(tid_a).suspended);
      assert!(!engine.tenant_plane().cached_gate(tid_b).suspended);
      assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2]);

      instance.infra_tick().await?;
      wait_until(
        || engine.tenant_plane().cached_gate(tid_b).suspended,
        "tid_b did not finish in two-round replay test",
      )
      .await?;
      assert!(engine.tenant_plane().cached_gate(tid_b).suspended);
      assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2, 3, 4]);
      assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
      assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);

      drop(engine);
      instance.shutdown().await?;
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
  }
  Ok(())
}

#[test]
fn ur3_11_duplicate_notifications_project_once_with_and_without_replay() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (tid_a, _tid_b, val_a) = seed_tenant_pair(&engine, &raw, "ur3_11_dup").await?;
    let admin_plane = TenantPlane::new(raw)?;

    // Baseline without replay: duplicate notifications for the same tenant project once.
    admin_plane
      .set_suspended(TenantId::ROOT, tid_a, true)
      .await?;
    ctrl.read_seq.borrow_mut().clear();
    push_batch(tenant_batch(
      [tid_a.get(), tid_a.get(), tid_a.get()],
      &val_a,
      Tso::new(50),
    ));
    instance.infra_tick().await?;
    wait_until(
      || engine.tenant_plane().cached_gate(tid_a).suspended,
      "baseline duplicate batch did not project tid_a",
    )
    .await?;
    assert!(engine.tenant_plane().cached_gate(tid_a).suspended);
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2]);
    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);

    push_batch(empty_batch(Tso::new(51)));
    instance.infra_tick().await?;
    push_batch(empty_batch(Tso::new(52)));
    instance.infra_tick().await?;
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2]);

    // Replay path: duplicate failures and notifications for `tid_a@100` also project once.
    admin_plane
      .set_suspended(TenantId::ROOT, tid_a, false)
      .await?;
    ctrl.fail_next.set(true);
    push_batch(tenant_batch(
      [tid_a.get(), tid_a.get()],
      &val_a,
      Tso::new(100),
    ));
    instance.infra_tick().await?;
    wait_until(
      || instance.tenant_cdc_retry_len() == (1, 1),
      "duplicate replay batch did not enter retry queue",
    )
    .await?;
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(100));
    ctrl.fail_next.set(false);
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));

    ctrl.fail_next.set(true);
    push_batch(empty_batch(Tso::new(110)));
    assert!(matches!(tick_err(&mut instance).await?, AnydbError::Cdc(_)));
    assert_eq!(instance.tenant_cdc_retry_len(), (1, 1));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::new(100));

    ctrl.fail_next.set(false);
    ctrl.read_seq.borrow_mut().clear();
    ctrl.pause_next.set(true);
    let wake = instance.infra_wake();
    push_batch(empty_batch(Tso::new(120)));
    let ctrl_obs = ctrl.clone();
    spawn_local(async move {
      ctrl_obs.hit_notify.notified().await;
      assert_eq!(ctrl_obs.read_seq.borrow().as_slice(), &[1]);
      wake.notify_one();
      wake.notify_one();
      push_batch(empty_batch(Tso::new(121)));
      sleep(Duration::from_millis(10)).await;
      assert_eq!(ctrl_obs.read_seq.borrow().as_slice(), &[1]);
      ctrl_obs.resume_notify.notify_one();
    });
    instance.infra_tick().await?;

    assert_eq!(instance.tenant_cdc_retry_len(), (0, 0));
    assert_eq!(instance.tenant_cdc_retry_ts(), Tso::ZERO);
    assert!(!engine.tenant_plane().cached_gate(tid_a).suspended);
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2]);

    instance.infra_tick().await?;
    assert_eq!(ctrl.read_seq.borrow().as_slice(), &[1, 2]);

    drop(engine);
    instance.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

type PartialDrainSummary = (bool, bool, bool, (usize, usize));

/// Leave a freeze pending behind a successful page and check both sides of the drain.
async fn check_partial_drain(replay: bool) -> Result<PartialDrainSummary, Box<dyn error::Error>> {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let plane = engine.tenant_plane();
  let (tid_a, tid_b, val_a) = seed_tenant_pair(&engine, &raw, "r14_drain").await?;
  let admin = TenantPlane::new(raw)?;
  admin.set_suspended(TenantId::ROOT, tid_b, true).await?;
  if replay {
    park_failed_tenant_a(&mut instance, &ctrl, tid_a, tid_b, &val_a).await?;
  } else {
    ctrl.pause_next.set(true);
    push_batch(tenant_batch([tid_a.get()], &val_a, Tso::new(100)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;
    push_batch(tenant_put_batch(tid_b.get(), Tso::new(200)));
    instance.infra_tick().await?;
  }

  ctrl.pause_org.set(Some(tid_b.get()));
  sleep(Duration::from_millis(55)).await;
  let stale_before = plane.gate_is_stale();
  assert!(stale_before);
  let retry_len = if replay {
    push_batch(empty_batch(Tso::new(150)));
    instance.infra_tick().await?;
    let len = instance.tenant_cdc_retry_len();
    assert_eq!(len, (0, 0));
    len
  } else {
    ctrl.resume_notify.notify_one();
    instance.tenant_cdc_retry_len()
  };
  // A has completed, B is now in flight, and its old gate is still cached.
  ctrl.hit_notify.notified().await;
  let cached_inflight = plane.cached_gate(tid_b).suspended;
  assert!(!cached_inflight);
  assert!(plane.check_gate_fresh(tid_b).is_err());
  ctrl.resume_notify.notify_one();
  wait_until(
    || plane.cached_gate(tid_b).suspended,
    "r14 tid_b did not converge after partial drain",
  )
  .await?;
  let fresh_after = plane.check_gate_fresh(tid_b)?.suspended;
  assert!(fresh_after);
  Ok((stale_before, cached_inflight, fresh_after, retry_len))
}

#[test]
fn r14_partial_fifo_drain_cannot_renew_gate() -> TestResult {
  let summary = Runtime::new()?.block_on(Box::pin(check_partial_drain(false)))?;
  assert_eq!(summary, (true, false, true, (0, 0)));
  Ok(())
}

#[test]
fn r14_partial_replay_cannot_renew_gate() -> TestResult {
  let summary = Runtime::new()?.block_on(Box::pin(check_partial_drain(true)))?;
  assert_eq!(summary, (true, false, true, (0, 0)));
  Ok(())
}
