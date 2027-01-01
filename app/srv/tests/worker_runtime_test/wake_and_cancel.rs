use core::{
  pin::pin,
  slice::from_ref,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_cron::{CronAction, CronJobMeta};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::{EngineId, JobId, NodeId, TenantId};
use anydb_spi_worker::{FnPath, TriggerEvent, TriggerOutcome, WorkerMethod, WorkerReq};
use anydb_srv::worker_runtime::WorkerdRuntime;
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hio::spawn_local;
use hio_exec::sleep;
use hio_sync::Notify;
use hlc_clock::HlcTs;

use super::support::{
  CountingObjStore, SUSPEND_FETCH_B64, b64_encode, deploy_body_no_cron, deploy_body_with,
  engine_with_plane, now_ms_sec, test_rt,
};

#[test]
fn if175_runtime_idle_zero_discovery_early_wake_and_handoff() {
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new().with_owner(NodeId::new(1));
    let obj = MemObjStore::new();
    let engine = engine_with_plane(store.clone(), &anydb_pg_engine::AnyDbConfig::default());
    let runtime = Rc::new(
      WorkerdRuntime::with_roles(engine, Some(obj.clone()), 64 * 1024 * 1024, 8, false, true)
        .expect("rt"),
    );
    runtime
      .deploy_json(deploy_body_no_cron(7).as_bytes(), 0)
      .await
      .expect("deploy");

    let stop = Shutdown::new();
    let wake = Rc::new(Notify::new());
    let loop_rt = Rc::clone(&runtime);
    let loop_stop = stop.clone();
    let loop_wake = Rc::clone(&wake);
    let task = spawn_local(async move {
      loop_rt
        .run_with_wake(loop_stop, None, Some(loop_wake))
        .await;
    });

    sleep(Duration::from_millis(80)).await;
    let base_disc = runtime.outbox_full_discovery_cnt();
    sleep(Duration::from_millis(10_050)).await;
    assert_eq!(
      runtime.outbox_full_discovery_cnt(),
      base_disc,
      "idle 10s must perform 0 full discoveries"
    );

    let t7 = TenantId::new(7).expect("t7");
    let outbox = KvTriggerOutbox::new(store.clone()).with_hub(runtime.outbox_hub().expect("hub"));
    let now_ms = u64::try_from(now_ms_sec())
      .unwrap_or(0)
      .saturating_mul(1000);
    let mut txn = store.begin(None).await.expect("txn");
    outbox
      .enqueue_in_txn(
        &mut txn,
        &OutboxItem {
          event: TriggerEvent {
            event_id: 801,
            source: EngineId::WORKER,
            origin_tenant_id: t7,
            runner_tenant_id: t7,
            trace_id: 1,
            hop_depth: 0,
            truncated: false,
            locator: None,
            source_path: Box::from("m"),
            event_kind: Box::from("k"),
            ts: HlcTs::new(now_ms, 0),
            attempt: 1,
            payload: b"late".to_vec(),
          },
          tenant_id: t7,
          target_path: FnPath::parse_single(t7, "/ops", None).expect("p"),
          is_alert_rule: false,
          next_attempt_ms: now_ms + 30_000,
          max_attempts: 2,
          base_backoff_ms: 50,
        },
      )
      .expect("late");
    txn
      .commit(&[store.shard_fence(b"s").expect("f")], None)
      .await
      .expect("commit");
    outbox.notify_tenant_committed(t7);
    wake.notify_one();
    sleep(Duration::from_millis(60)).await;

    let mut txn2 = store.begin(None).await.expect("txn2");
    outbox
      .enqueue_in_txn(
        &mut txn2,
        &OutboxItem {
          event: TriggerEvent {
            event_id: 802,
            source: EngineId::WORKER,
            origin_tenant_id: t7,
            runner_tenant_id: t7,
            trace_id: 2,
            hop_depth: 0,
            truncated: false,
            locator: None,
            source_path: Box::from("m"),
            event_kind: Box::from("k"),
            ts: HlcTs::new(now_ms, 0),
            attempt: 1,
            payload: b"early".to_vec(),
          },
          tenant_id: t7,
          target_path: FnPath::parse_single(t7, "/ops", None).expect("p"),
          is_alert_rule: false,
          next_attempt_ms: now_ms,
          max_attempts: 2,
          base_backoff_ms: 50,
        },
      )
      .expect("early");
    txn2
      .commit(&[store.shard_fence(b"s").expect("f")], None)
      .await
      .expect("commit");
    outbox.notify_tenant_committed(t7);
    wake.notify_one();
    let mut delivered = None;
    for _ in 0..40 {
      if let Ok(found) = obj
        .get(&ObjKey::parse("tenant/7/certs/evt-802.txt").expect("k"))
        .await
      {
        delivered = Some(found);
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    let early_obj = delivered.expect("earlier event must wake timer immediately");
    assert_eq!(early_obj.data, b"early");

    store.set_owner(NodeId::new(2));
    store.set_epoch(2);
    let mut txn3 = store.begin(None).await.expect("txn3");
    outbox
      .enqueue_in_txn(
        &mut txn3,
        &OutboxItem {
          event: TriggerEvent {
            event_id: 803,
            source: EngineId::WORKER,
            origin_tenant_id: t7,
            runner_tenant_id: t7,
            trace_id: 3,
            hop_depth: 0,
            truncated: false,
            locator: None,
            source_path: Box::from("m"),
            event_kind: Box::from("k"),
            ts: HlcTs::new(now_ms, 0),
            attempt: 1,
            payload: b"handoff".to_vec(),
          },
          tenant_id: t7,
          target_path: FnPath::parse_single(t7, "/ops", None).expect("p"),
          is_alert_rule: false,
          next_attempt_ms: now_ms,
          max_attempts: 2,
          base_backoff_ms: 50,
        },
      )
      .expect("handoff");
    txn3
      .commit(&[store.shard_fence(b"s").expect("f")], None)
      .await
      .expect("commit");
    outbox.notify_tenant_committed(t7);
    wake.notify_one();
    sleep(Duration::from_millis(80)).await;
    let handoff_miss = obj
      .get(&ObjKey::parse("tenant/7/certs/evt-803.txt").expect("k"))
      .await;
    assert!(
      matches!(handoff_miss, Err(ObjErr::NotFound)),
      "non-owner epoch must not execute evt-803: {handoff_miss:?}"
    );

    stop.trigger();
    let _ = task.await;
  }));
}

#[test]
fn if179_cancel_fetch_trigger_and_scheduled_restores_core_100_rounds() {
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = CountingObjStore::new();
    let engine = engine_with_plane(store, &anydb_pg_engine::AnyDbConfig::default());
    let runtime = WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("rt");
    runtime
      .deploy_json(
        deploy_body_with(7, SUSPEND_FETCH_B64, 359, "[\"* * * * *\"]").as_bytes(),
        0,
      )
      .await
      .expect("deploy");

    let t7 = TenantId::new(7).expect("t7");
    let path = FnPath::parse_single(t7, "ops", None).expect("path");
    let job = CronJobMeta {
      job_id: JobId::new(1).expect("job"),
      tenant_id: t7,
      username: Box::from(""),
      name: Box::from("c"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::WorkerFn {
        target: Box::from("ops/__scheduled"),
        payload: Vec::new(),
      },
      enabled: true,
      next_fire_sec: 0,
    };
    let req = || WorkerReq {
      method: WorkerMethod::Get,
      url: Box::from("https://worker.test/"),
      header_li: Vec::new(),
      body: Vec::new(),
    };
    let trig_ev = |id: u64| TriggerEvent {
      event_id: id,
      source: EngineId::WORKER,
      origin_tenant_id: t7,
      runner_tenant_id: t7,
      trace_id: id,
      hop_depth: 0,
      truncated: false,
      locator: None,
      source_path: Box::from("m"),
      event_kind: Box::from("k"),
      ts: HlcTs::new(1000, 0),
      attempt: 1,
      payload: b"ok".to_vec(),
    };

    for round in 0..100_u64 {
      obj.park_tenant_put.set(true);
      match round % 3 {
        0 => {
          let _ = hio::select(
            runtime.call_fetch(7, "ops", req()),
            obj.park_entered.notified(),
          )
          .await;
        }
        1 => {
          let ev = trig_ev(1000 + round);
          let _ = hio::select(
            runtime.call_trigger_batch(&path, from_ref(&ev)),
            obj.park_entered.notified(),
          )
          .await;
        }
        _ => {
          let _ = hio::select(
            runtime.call_scheduled(&job, 60),
            obj.park_entered.notified(),
          )
          .await;
        }
      }
      obj.park_release.notify_one();
      hio::yield_now().await;
      let res = runtime
        .call_fetch(7, "ops", req())
        .await
        .expect("fetch after cancel");
      assert_eq!(res.status, 200);
      let out = runtime
        .call_trigger_batch(&path, &[trig_ev(2000 + round)])
        .await;
      assert_eq!(out, vec![TriggerOutcome::Ack]);
      runtime
        .call_scheduled(&job, 60)
        .await
        .expect("scheduled after cancel");
    }

    assert!(runtime.peak_live_core_cnt() <= 1);
    assert_eq!(runtime.core_diag().1, 0);
  }));
}

#[test]
fn if179_retiring_cancelled_waiter_busy_contention_and_rebuild_state_machine() {
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = CountingObjStore::new();
    let engine = engine_with_plane(store, &anydb_pg_engine::AnyDbConfig::default());
    let runtime = WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("rt");
    runtime
      .deploy_json(
        deploy_body_with(7, SUSPEND_FETCH_B64, 359, "[\"* * * * *\"]").as_bytes(),
        0,
      )
      .await
      .expect("deploy");

    let req = || WorkerReq {
      method: WorkerMethod::Get,
      url: Box::from("https://worker.test/"),
      header_li: Vec::new(),
      body: Vec::new(),
    };

    obj.park_tenant_put.set(true);
    let _ = hio::select(
      runtime.call_fetch(7, "ops", req()),
      obj.park_entered.notified(),
    )
    .await;
    assert_eq!(runtime.core_diag(), (1, 1));

    {
      let mut fut2 = pin!(runtime.call_fetch(7, "ops", req()));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut2.as_mut().poll(&mut cx), Poll::Pending));
      let busy_err = runtime
        .call_fetch(7, "ops", req())
        .await
        .expect_err("busy slot must reject concurrent borrower");
      assert!(busy_err.contains("worker core unavailable"), "{busy_err}");
    }
    assert_eq!(runtime.core_diag(), (1, 1));

    let mut fut4 = pin!(runtime.call_fetch(7, "ops", req()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut4.as_mut().poll(&mut cx), Poll::Pending));
    obj.park_release.notify_one();
    let res4 = fut4
      .await
      .expect("rebuild after retiring drain must succeed");
    assert_eq!(res4.status, 200);
    assert!(runtime.peak_live_core_cnt() <= 1);
    assert_eq!(runtime.core_diag(), (2, 0));
  }));
}

#[test]
fn if179_build_core_failure_resets_slot_to_empty_and_recovers() {
  const HANG_SCRIPT: &[u8] = b"export default {\n  async fetch(req, env) {\n    if (new URL(req.url).pathname === '/hang') {\n      await new Promise((r) => setTimeout(r, 5000));\n    }\n    await env.ASSETS.put('fetch.txt', 'fetch-ok');\n    return new Response('ok');\n  },\n};\n";

  let req = |path: &str| WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from(format!("https://worker.test{path}")),
    header_li: Vec::new(),
    body: Vec::new(),
  };

  let rt = test_rt();
  let obj = CountingObjStore::new();
  let runtime = rt.block_on(Box::pin(async {
    let store = MemKvStore::new();
    let engine = engine_with_plane(store, &anydb_pg_engine::AnyDbConfig::default());
    let runtime = WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("rt");
    let hang_b64 = b64_encode(HANG_SCRIPT);
    runtime
      .deploy_json(
        deploy_body_with(7, &hang_b64, HANG_SCRIPT.len(), "[]").as_bytes(),
        0,
      )
      .await
      .expect("deploy");

    obj.park_tenant_put.set(true);
    let _ = hio::select(
      runtime.call_fetch(7, "ops", req("/")),
      obj.park_entered.notified(),
    )
    .await;
    assert_eq!(runtime.core_diag(), (1, 1));
    obj.park_release.notify_one();
    for _ in 0..64 {
      if runtime.core_diag().1 == 0 {
        break;
      }
      sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(runtime.core_diag(), (1, 0));
    runtime
  }));

  let poll_outside_rt = |path: &str| {
    let mut fut = pin!(runtime.call_fetch(7, "ops", req(path)));
    let mut cx = Context::from_waker(Waker::noop());
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(res) => res,
      Poll::Pending => panic!("expected synchronous build_core failure outside hio runtime"),
    }
  };

  let err1 = poll_outside_rt("/").expect_err("build_core outside hio runtime must fail");
  assert!(
    err1.contains("HioFetchHost requires active hio runtime"),
    "{err1}"
  );
  assert_eq!(runtime.core_diag(), (1, 0));

  let err2 = poll_outside_rt("/").expect_err("slot must be Empty, not stuck in Busy");
  assert!(
    err2.contains("HioFetchHost requires active hio runtime"),
    "{err2}"
  );
  assert_eq!(runtime.core_diag(), (1, 0));

  rt.block_on(Box::pin(async {
    let res = runtime
      .call_fetch(7, "ops", req("/"))
      .await
      .expect("recovery after Retiring build_core failure");
    assert_eq!((res.status, res.body.as_slice()), (200, b"ok".as_slice()));
    assert_eq!(runtime.core_diag(), (2, 0));

    {
      let mut hang_fut = pin!(runtime.call_fetch(7, "ops", req("/hang")));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(hang_fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert_eq!(runtime.core_diag(), (2, 0));
  }));

  let err3 =
    poll_outside_rt("/").expect_err("Empty branch build_core outside hio runtime must fail");
  assert!(
    err3.contains("HioFetchHost requires active hio runtime"),
    "{err3}"
  );
  assert_eq!(runtime.core_diag(), (2, 0));

  let err4 = poll_outside_rt("/").expect_err("Empty branch must reset Busy to Empty on failure");
  assert!(
    err4.contains("HioFetchHost requires active hio runtime"),
    "{err4}"
  );
  assert_eq!(runtime.core_diag(), (2, 0));

  rt.block_on(Box::pin(async {
    let res = runtime
      .call_fetch(7, "ops", req("/"))
      .await
      .expect("recovery after Empty build_core failure");
    assert_eq!((res.status, res.body.as_slice()), (200, b"ok".as_slice()));
    assert_eq!(runtime.core_diag(), (3, 0));
    assert!(runtime.peak_live_core_cnt() <= 1);
  }));
}

#[test]
fn idle_commit_wake_storm_backs_off_full_discovery() {
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new().with_owner(NodeId::new(1));
    let obj = MemObjStore::new();
    let engine = engine_with_plane(store.clone(), &anydb_pg_engine::AnyDbConfig::default());
    let runtime = Rc::new(
      WorkerdRuntime::with_roles(engine, Some(obj.clone()), 64 * 1024 * 1024, 8, false, true)
        .expect("rt"),
    );
    runtime
      .deploy_json(deploy_body_no_cron(7).as_bytes(), 0)
      .await
      .expect("deploy");

    let stop = Shutdown::new();
    let wake = Rc::new(Notify::new());
    let loop_rt = Rc::clone(&runtime);
    let loop_stop = stop.clone();
    let loop_wake = Rc::clone(&wake);
    let task = spawn_local(async move {
      loop_rt
        .run_with_wake(loop_stop, None, Some(loop_wake))
        .await;
    });

    sleep(Duration::from_millis(80)).await;
    let base_disc = runtime.outbox_full_discovery_cnt();
    for _ in 0..12 {
      wake.notify_one();
      sleep(Duration::from_millis(300)).await;
    }
    let storm_disc = runtime
      .outbox_full_discovery_cnt()
      .saturating_sub(base_disc);
    assert!(
      (1..=4).contains(&storm_disc),
      "12 idle commit_wake ticks over 3.6s must back off full discovery, got {storm_disc}"
    );

    let t7 = TenantId::new(7).expect("t7");
    let outbox = KvTriggerOutbox::new(store.clone()).with_hub(runtime.outbox_hub().expect("hub"));
    let now_ms = u64::try_from(now_ms_sec())
      .unwrap_or(0)
      .saturating_mul(1000);
    let mut txn = store.begin(None).await.expect("txn");
    outbox
      .enqueue_in_txn(
        &mut txn,
        &OutboxItem {
          event: TriggerEvent {
            event_id: 901,
            source: EngineId::WORKER,
            origin_tenant_id: t7,
            runner_tenant_id: t7,
            trace_id: 901,
            hop_depth: 0,
            truncated: false,
            locator: None,
            source_path: Box::from("m"),
            event_kind: Box::from("k"),
            ts: HlcTs::new(now_ms, 0),
            attempt: 1,
            payload: b"prompt".to_vec(),
          },
          tenant_id: t7,
          target_path: FnPath::parse_single(t7, "/ops", None).expect("p"),
          is_alert_rule: false,
          next_attempt_ms: now_ms,
          max_attempts: 2,
          base_backoff_ms: 50,
        },
      )
      .expect("enqueue");
    txn
      .commit(&[store.shard_fence(b"s").expect("f")], None)
      .await
      .expect("commit");
    outbox.notify_tenant_committed(t7);
    wake.notify_one();

    let mut delivered = None;
    for _ in 0..40 {
      if let Ok(found) = obj
        .get(&ObjKey::parse("tenant/7/certs/evt-901.txt").expect("k"))
        .await
      {
        delivered = Some(found);
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    let obj_data = delivered.expect("cached tenant must dispatch promptly under discovery backoff");
    assert_eq!(obj_data.data, b"prompt");

    stop.trigger();
    let _ = task.await;
  }));
}
