use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::{
  BucketNotificationConfig, BucketNotificationRule, BucketRegisterCtx, EVENT_OBJECT_CREATED_PUT,
  ensure_bucket_resource,
};
use anydb_pg_engine::{EngineCtx, SessionHandle};
use anydb_rel_sys::ResourceRow;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_rel::RelTxn;
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, PrincipalId, SchemaId, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, FnPath, ObjHost, ObjPutOpt, TriggerEvent, WorkerBundle,
  WorkerChunk, WorkerChunkKind, WorkerErr, WorkerHost, WorkerQuota,
};
use anydb_srv::{
  worker_host::{S3EventPayload, ServerWorkerHost},
  worker_runtime::WorkerdRuntime,
};
use anydb_tenant::{RuleArgs, TenantPlane};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hlc_clock::HlcTs;

use super::support::{
  CountingObjStore, FaultyKvStore, count_obj, deploy_body, deploy_body_no_cron, now_ms_sec,
  pg_identity, scan_loop_error, test_rt,
};

#[test]
fn cross_engine_pg_to_s3_notification_loop_breaker() {
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let runtime = WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8)
      .expect("worker runtime");
    runtime
      .deploy_json(deploy_body_no_cron(2).as_bytes(), 0)
      .await
      .expect("deploy");

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await
      .expect("child");
    let tenant_id = TenantId::new(child.tenant_id).expect("tid");
    let session = AuthSession {
      tenant_id,
      principal_id: PrincipalId::new(1).expect("p"),
      engine_id: EngineId::PG,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let notify_cfg = BucketNotificationConfig {
      bucket: String::from("ASSETS"),
      rule_li: vec![BucketNotificationRule {
        id: String::from("ops-loop"),
        prefix: String::new(),
        event_li: vec![String::from(EVENT_OBJECT_CREATED_PUT)],
        target_fn_path: String::from("/ops"),
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
      }],
    };
    let mut rel_txn = plane
      .rel()
      .begin(
        tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        ResourceRow::TABLE,
      )
      .await
      .expect("begin");
    ensure_bucket_resource(plane.rel(), &mut rel_txn, tenant_id, "default", "ASSETS", 10)
      .await
      .expect("bucket");
    notify_cfg
      .register(
        plane.rel(),
        &mut rel_txn,
        &BucketRegisterCtx {
          caller: &session,
          owner: tenant_id,
          namespace: "default",
          now_ms: 10,
        },
      )
      .await
      .expect("notify");
    rel_txn.commit().await.expect("commit");

    let identity = pg_identity(&engine, child.tenant_id).await;
    let mut sql = SessionHandle::new(Rc::clone(&engine), identity, true);
    sql
      .execute("CREATE TABLE cert_item (id INT PRIMARY KEY, domain TEXT)")
      .await
      .expect("create");
    sql
      .execute("CREATE TRIGGER t_ops AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops')")
      .await
      .expect("trig");
    sql
      .execute("INSERT INTO cert_item VALUES (1, 'auto.example.com')")
      .await
      .expect("insert");

    let now_sec = now_ms_sec().saturating_add(60);
    let (_, first) = runtime.run_once(now_sec, 8, 8).await.expect("pg");
    assert_eq!((first.polled, first.delivered), (1, 1), "{first:?}");
    assert!(!scan_loop_error(&store, tenant_id).await);
    let (_, second) = runtime.run_once(now_sec, 8, 8).await.expect("s3");
    assert_eq!(second.delivered, 1);
    assert!(!scan_loop_error(&store, tenant_id).await);
    let (_, third) = runtime.run_once(now_sec, 8, 8).await.expect("loop");
    assert_eq!(third.delivered, 1);
    assert!(scan_loop_error(&store, tenant_id).await);
    let (_, fourth) = runtime.run_once(now_sec, 8, 8).await.expect("idle");
    assert_eq!((fourth.polled, fourth.delivered), (0, 0));
  });
}

#[test]
fn cross_engine_pg_to_s3_multi_row_loop_breaker() {
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let runtime = WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8)
      .expect("worker runtime");
    runtime
      .deploy_json(deploy_body_no_cron(2).as_bytes(), 0)
      .await
      .expect("deploy");

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await
      .expect("child");
    let tenant_id = TenantId::new(child.tenant_id).expect("tid");
    let session = AuthSession {
      tenant_id,
      principal_id: PrincipalId::new(1).expect("p"),
      engine_id: EngineId::PG,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let notify_cfg = BucketNotificationConfig {
      bucket: String::from("ASSETS"),
      rule_li: vec![BucketNotificationRule {
        id: String::from("ops-loop"),
        prefix: String::new(),
        event_li: vec![String::from(EVENT_OBJECT_CREATED_PUT)],
        target_fn_path: String::from("/ops"),
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
      }],
    };
    let mut rel_txn = plane
      .rel()
      .begin(
        tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        ResourceRow::TABLE,
      )
      .await
      .expect("begin");
    ensure_bucket_resource(plane.rel(), &mut rel_txn, tenant_id, "default", "ASSETS", 10)
      .await
      .expect("bucket");
    notify_cfg
      .register(
        plane.rel(),
        &mut rel_txn,
        &BucketRegisterCtx {
          caller: &session,
          owner: tenant_id,
          namespace: "default",
          now_ms: 10,
        },
      )
      .await
      .expect("notify");
    rel_txn.commit().await.expect("commit");

    let identity = pg_identity(&engine, child.tenant_id).await;
    let mut sql = SessionHandle::new(Rc::clone(&engine), identity, true);
    sql
      .execute("CREATE TABLE cert_item (id INT PRIMARY KEY, domain TEXT)")
      .await
      .expect("create");
    sql
      .execute("CREATE TRIGGER t_ops AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops')")
      .await
      .expect("trig");
    sql
      .execute("INSERT INTO cert_item VALUES (1, 'a.example.com'), (2, 'b.example.com')")
      .await
      .expect("insert");

    let now_sec = now_ms_sec().saturating_add(60);
    let (_, first) = runtime.run_once(now_sec, 8, 8).await.expect("pg");
    assert_eq!((first.polled, first.delivered), (2, 2), "{first:?}");
    assert!(!scan_loop_error(&store, tenant_id).await);
    let (_, second) = runtime.run_once(now_sec, 8, 8).await.expect("s3");
    assert_eq!((second.polled, second.delivered), (2, 2), "{second:?}");
    assert!(!scan_loop_error(&store, tenant_id).await);
    let (_, third) = runtime.run_once(now_sec, 8, 8).await.expect("loop");
    assert_eq!((third.polled, third.delivered), (2, 2), "{third:?}");
    assert!(scan_loop_error(&store, tenant_id).await);
    let (_, fourth) = runtime.run_once(now_sec, 8, 8).await.expect("idle");
    assert_eq!((fourth.polled, fourth.delivered), (0, 0));
    assert_eq!(count_obj(&obj, "tenant/2/certs/").await, 6);
  });
}

#[test]
fn if116_cron_claim_failure_keeps_trigger_dispatching_and_diagnoses_dual_errors() {
  test_rt().block_on(async {
    let fail_cron_claims = Rc::new(Cell::new(0));
    let fail_trig_scans = Rc::new(Cell::new(0));
    let store = FaultyKvStore {
      inner: MemKvStore::new(),
      fail_cron_claims: Rc::clone(&fail_cron_claims),
      fail_trig_scans: Rc::clone(&fail_trig_scans),
      fail_reads: Rc::new(Cell::new(false)),
    };
    let obj = MemObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let runtime =
      WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("worker runtime");
    runtime
      .deploy_json(deploy_body().as_bytes(), 0)
      .await
      .expect("deploy");

    let t7 = TenantId::new(7).expect("tenant");
    let outbox = KvTriggerOutbox::new(store.clone());
    let mut txn = store.begin(None).await.expect("txn");
    outbox
      .enqueue_in_txn(
        &mut txn,
        &OutboxItem {
          event: TriggerEvent {
            event_id: 999,
            source: EngineId::WORKER,
            origin_tenant_id: t7,
            runner_tenant_id: t7,
            trace_id: 1,
            hop_depth: 0,
            truncated: false,
            locator: None,
            source_path: Box::from("manual/if116"),
            event_kind: Box::from("renew"),
            ts: HlcTs::new(1000, 0),
            attempt: 1,
            payload: b"if116-ok".to_vec(),
          },
          tenant_id: t7,
          target_path: FnPath::parse_single(t7, "/ops", None).expect("path"),
          is_alert_rule: false,
          next_attempt_ms: 1000,
          max_attempts: 3,
          base_backoff_ms: 100,
        },
      )
      .expect("enqueue");
    let mut probe_key = vec![b's', 8];
    probe_key.extend_from_slice(&t7.get().to_be_bytes());
    txn
      .commit(&[store.shard_fence(&probe_key).expect("fence")], None)
      .await
      .expect("commit");

    fail_cron_claims.set(3);
    for round in 0..3 {
      let err = runtime.run_once(3600, 8, 8).await.expect_err("cron fail");
      assert!(
        err.contains("cron tick failed") && err.contains("injected cron claim failure"),
        "round {round}: {err}"
      );
      if round == 0 {
        assert_eq!(
          obj
            .get(&ObjKey::parse("tenant/7/certs/evt-999.txt").expect("k"))
            .await
            .expect("evt")
            .data,
          b"if116-ok"
        );
      }
      assert_eq!(count_obj(&obj, "tenant/7/certs/evt-").await, 1);
    }
    let sched_miss = obj
      .get(&ObjKey::parse("tenant/7/certs/sched.txt").expect("k"))
      .await;
    assert!(
      matches!(sched_miss, Err(ObjErr::NotFound)),
      "sched.txt must remain absent while cron claims fail: {sched_miss:?}"
    );

    fail_cron_claims.set(1);
    fail_trig_scans.set(1);
    let dual_err = runtime.run_once(3600, 8, 8).await.expect_err("dual err");
    assert!(
      dual_err.contains("cron tick failed: ") && dual_err.contains("trigger dispatch failed: ")
    );

    let (cron, _) = runtime.run_once(3600, 8, 8).await.expect("recovery");
    assert_eq!(cron.succeeded, 1);
    assert_eq!(
      obj
        .get(&ObjKey::parse("tenant/7/certs/sched.txt").expect("k"))
        .await
        .expect("sched")
        .data,
      b"cron-ok"
    );
  });
}

#[test]
fn if178_host_dynamic_rules_exact_path_batch_delete_and_atomic_bindings() {
  test_rt().block_on(async {
    let fail_reads = Rc::new(Cell::new(false));
    let raw_kv = MemKvStore::new();
    let store = FaultyKvStore {
      inner: raw_kv.clone(),
      fail_cron_claims: Rc::new(Cell::new(0)),
      fail_trig_scans: Rc::new(Cell::new(0)),
      fail_reads: Rc::clone(&fail_reads),
    };
    let admin = TenantPlane::new(raw_kv.clone()).expect("admin");
    admin.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t1_meta = admin
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "t1", None)
      .await
      .expect("t1");
    let t2_meta = admin
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "t2", None)
      .await
      .expect("t2");
    let t1 = TenantId::new(t1_meta.tenant_id).expect("t1");
    let t2 = TenantId::new(t2_meta.tenant_id).expect("t2");

    let obj = CountingObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let host = ServerWorkerHost::new(Rc::clone(&engine), obj.clone(), &[], &[]).expect("host");
    let make_bundle = |tid: TenantId, db_li: &[&str], bucket_li: &[(&str, &str)]| WorkerBundle {
      path: FnPath::parse_single(tid, "ops", Some("v1")).expect("p"),
      compat_date: Box::from("2026-01-01"),
      compat_flag_li: Vec::new(),
      entry: Box::from("index.js"),
      chunk_li: vec![WorkerChunk {
        path: Box::from("index.js"),
        kind: WorkerChunkKind::Esm,
        data: b"export default {}".to_vec(),
      }],
      db_binding_li: db_li
        .iter()
        .map(|n| DbBindingSpec {
          binding: Box::from(*n),
          tenant_id: tid,
          db_name: Box::from("opsdb"),
          read_only: false,
        })
        .collect(),
      bucket_binding_li: bucket_li
        .iter()
        .map(|(b, p)| BucketBindingSpec {
          binding: Box::from(*b),
          tenant_id: tid,
          prefix: Box::from(*p),
          read_only: false,
        })
        .collect(),
      email_binding_li: Vec::new(),
      env_var_li: Vec::new(),
      quota: WorkerQuota::default(),
    };
    host
      .prepare_bundle(&make_bundle(
        t1,
        &["DB1", "DB2"],
        &[("ASSETS", "b1"), ("EXTRA", "b2")],
      ))
      .expect("prep v1");
    host
      .obj_binding("ASSETS")
      .expect("b1")
      .put("warm.txt", b"w", ObjPutOpt::default())
      .await
      .expect("warm");
    let outbox = KvTriggerOutbox::new(raw_kv.clone());
    assert!(
      outbox
        .poll_ready(u64::MAX, 16)
        .await
        .expect("poll")
        .is_empty()
    );

    let s1 = AuthSession {
      tenant_id: t1,
      principal_id: PrincipalId::new(1).expect("p"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let rule = admin
      .register_rule(&RuleArgs {
        caller: &s1,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/ASSETS/*#put",
        target_fn_path: "ops",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("reg");
    engine.tenant_plane().sync_gate_cdc().await.expect("sync 1");
    host
      .obj_binding("ASSETS")
      .expect("b")
      .put("k1", b"1", ObjPutOpt::default())
      .await
      .expect("put1");
    outbox.notify_tenant_committed(t1);
    assert_eq!(outbox.poll_ready(u64::MAX, 16).await.expect("p1").len(), 1);
    admin
      .set_rule_enabled(t1, rule.rule_id, false)
      .await
      .expect("disable");
    engine.tenant_plane().sync_gate_cdc().await.expect("sync 2");
    host
      .obj_binding("ASSETS")
      .expect("b")
      .put("k2", b"2", ObjPutOpt::default())
      .await
      .expect("put2");
    assert_eq!(outbox.poll_ready(u64::MAX, 16).await.expect("p2").len(), 1);
    admin
      .set_rule_enabled(t1, rule.rule_id, true)
      .await
      .expect("enable");
    engine.tenant_plane().sync_gate_cdc().await.expect("sync 3");
    host
      .obj_binding("ASSETS")
      .expect("b")
      .put("k3", b"3", ObjPutOpt::default())
      .await
      .expect("put3");
    assert_eq!(outbox.poll_ready(u64::MAX, 16).await.expect("p3").len(), 2);

    fail_reads.set(true);
    host
      .obj_binding("ASSETS")
      .expect("b")
      .put("k4", b"4", ObjPutOpt::default())
      .await
      .expect("steady");
    host
      .prepare_bundle(&make_bundle(t2, &[], &[("ASSETS", "b")]))
      .expect("prep t2");
    let read_blocked_put = host
      .obj_binding("ASSETS")
      .expect("b")
      .put("a", b"x", ObjPutOpt::default())
      .await;
    assert!(
      matches!(
        &read_blocked_put,
        Err(WorkerErr::Db(msg)) if msg.contains("injected kv read failure")
      ),
      "expected injected kv read failure, got {read_blocked_put:?}"
    );
    fail_reads.set(false);

    let s2 = AuthSession {
      tenant_id: t2,
      principal_id: PrincipalId::new(1).expect("p"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    admin
      .register_rule(&RuleArgs {
        caller: &s2,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/ASSETS/a#put",
        target_fn_path: "ops",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("put rule");
    admin
      .register_rule(&RuleArgs {
        caller: &s2,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::S3,
        source_pattern: "s3/ASSETS/a#delete",
        target_fn_path: "ops",
        max_attempts: 2,
        base_backoff_ms: 50,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("del rule");
    engine
      .tenant_plane()
      .sync_gate_cdc()
      .await
      .expect("sync t2");
    host
      .obj_binding("ASSETS")
      .expect("b")
      .put("a", b"x", ObjPutOpt::default())
      .await
      .expect("put a");
    host
      .obj_binding("ASSETS")
      .expect("b")
      .put("other", b"y", ObjPutOpt::default())
      .await
      .expect("put other");
    let heads_before = obj.head_cnt.get();
    assert_eq!(
      host
        .obj_binding("ASSETS")
        .expect("b")
        .delete_batch(&["a", "b", "a"])
        .await
        .expect("del"),
      1
    );
    assert_eq!(obj.head_cnt.get(), heads_before);
    let t2_events = KvTriggerOutbox::with_tenants(raw_kv, vec![t2])
      .poll_ready(u64::MAX, 16)
      .await
      .expect("t2 ev");
    assert_eq!(t2_events.len(), 2);
    assert!(
      t2_events
        .iter()
        .all(|ev| ev.event.source_path.as_ref() == "s3/ASSETS/a")
    );
    let mut saw_put = false;
    let mut saw_delete = false;
    for ev in &t2_events {
      let decoded = S3EventPayload::decode(&ev.event.payload).expect("decode s3 event payload");
      match ev.event.event_kind.as_ref() {
        "put" => {
          assert_eq!(decoded, S3EventPayload::put(1));
          saw_put = true;
        }
        "delete" => {
          assert_eq!(decoded, S3EventPayload::delete());
          saw_delete = true;
        }
        other => panic!("unexpected event kind: {other}"),
      }
    }
    assert!(saw_put && saw_delete);

    host
      .prepare_bundle(&make_bundle(t1, &["DB1"], &[("ASSETS", "v2")]))
      .expect("prep v2");
    assert!(matches!(
      host.obj_binding("EXTRA"),
      Err(WorkerErr::Obj(msg)) if msg.contains("EXTRA")
    ));
    assert!(matches!(
      host.sql_binding("DB2"),
      Err(WorkerErr::Db(msg)) if msg.contains("DB2")
    ));
    assert!(matches!(
      host.prepare_bundle(&make_bundle(t1, &["DB_NEW"], &[("ASSETS", "../escape")])),
      Err(WorkerErr::InvalidPath(_))
    ));
    assert!(matches!(
      host.sql_binding("DB_NEW"),
      Err(WorkerErr::Db(msg)) if msg.contains("DB_NEW")
    ));
    host
      .obj_binding("ASSETS")
      .expect("v2 retained")
      .put("keep", b"1", ObjPutOpt::default())
      .await
      .expect("keep");
    let kept = obj
      .inner
      .get(&ObjKey::parse(&format!("tenant/{}/v2/keep", t1.get())).expect("k"))
      .await
      .expect("kept object must exist");
    assert_eq!(kept.data, b"1");
  });
}

#[test]
fn if178_trigger_batch_isolates_causal_context_across_orders() {
  test_rt().block_on(async {
    for reverse in [false, true] {
      let store = MemKvStore::new();
      let obj = MemObjStore::new();
      let plane = TenantPlane::new(store.clone()).expect("plane");
      plane.bootstrap_root(EngineMask::ALL).await.expect("root");
      let t1 = TenantId::ROOT;
      let s1 = AuthSession {
        tenant_id: t1,
        principal_id: PrincipalId::new(1).expect("p"),
        engine_id: EngineId::S3,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      plane
        .register_rule(&RuleArgs {
          caller: &s1,
          scope: EventScope::SelfOnly,
          engine_id: EngineId::S3,
          source_pattern: "s3/ASSETS/*#put",
          target_fn_path: "ops",
          max_attempts: 2,
          base_backoff_ms: 50,
          max_depth: 2,
          is_alert_rule: false,
        })
        .await
        .expect("rule");

      let engine = Rc::new(
        EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
          .expect("engine"),
      );
      let runtime = WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("rt");
      runtime
        .deploy_json(deploy_body_no_cron(1).as_bytes(), 0)
        .await
        .expect("deploy");

      let outbox = KvTriggerOutbox::new(store.clone());
      let mk = |id: u64, trace_id: u64, hop_depth: u8, ts_ms: u64| OutboxItem {
        event: TriggerEvent {
          event_id: id,
          source: EngineId::WORKER,
          origin_tenant_id: t1,
          runner_tenant_id: t1,
          trace_id,
          hop_depth,
          truncated: false,
          locator: None,
          source_path: Box::from("manual/ctx"),
          event_kind: Box::from("run"),
          ts: HlcTs::new(ts_ms, 0),
          attempt: 1,
          payload: b"p".to_vec(),
        },
        tenant_id: t1,
        target_path: FnPath::parse_single(t1, "/ops", None).expect("p"),
        is_alert_rule: false,
        next_attempt_ms: 1000,
        max_attempts: 2,
        base_backoff_ms: 50,
      };
      let mut txn = store.begin(None).await.expect("txn");
      let (first, second) = if reverse {
        (mk(1, 202, 2, 1002), mk(2, 101, 0, 1001))
      } else {
        (mk(1, 101, 0, 1001), mk(2, 202, 2, 1002))
      };
      outbox.enqueue_in_txn(&mut txn, &first).expect("e1");
      outbox.enqueue_in_txn(&mut txn, &second).expect("e2");
      txn
        .commit(&[store.shard_fence(b"s").expect("f")], None)
        .await
        .expect("commit");

      let (_, stats) = runtime.run_once(3600, 8, 8).await.expect("run_once");
      assert_eq!(stats.delivered, 2);
      assert!(
        scan_loop_error(&store, t1).await,
        "max_depth=2 item must hit loop breaker"
      );
      let derived = outbox.poll_ready(u64::MAX, 16).await.expect("derived");
      assert_eq!(derived.len(), 1);
      assert_eq!(
        (derived[0].event.trace_id, derived[0].event.hop_depth),
        (101, 1)
      );
    }
  });
}
