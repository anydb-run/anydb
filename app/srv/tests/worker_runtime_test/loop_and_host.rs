use core::{cell::Cell, fmt};
use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::{
  BucketNotifyDecl, BucketNotifyDeclConfig, BucketRegisterCtx, EVENT_OBJECT_CREATED_PUT,
  NotifyTargetKind, S3KeyFilter, ensure_bucket_resource,
};
use anydb_pg_engine::{AnyDbConfig, SessionHandle};
use anydb_rel_sys::ResourceRow;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_rel::{RelRow, RelTxn};
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, NodeId, PrincipalId, SchemaId, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, FnPath, ObjHost, ObjPutOpt, TriggerEvent, TriggerOutcome,
  WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerErr, WorkerHost, WorkerQuota, WorkerResult,
};
use anydb_srv::{
  worker_host::{
    GenericCoreFactory, GenericWorkerHost, HostOpGate, S3EventPayload, ServerWorkerHost,
  },
  worker_runtime::{WorkerCoreFactory, WorkerdRuntime},
};
use anydb_tenant::{RuleArgs, TenantPlane};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hlc_clock::HlcTs;

use super::{
  if231_events::{FailWriteBatchKv, assets_bundle},
  support::{
    CountingObjStore, FaultyKvStore, count_obj, deploy_body, deploy_body_no_cron,
    engine_with_plane, now_ms_sec, pg_identity, s3_loop_body, scan_loop_error, test_rt,
  },
};

fn s3_caller(tid: TenantId) -> AuthSession {
  AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}

pub(super) async fn register_s3_rule(
  plane: &TenantPlane<MemKvStore>,
  tid: TenantId,
  pattern: &str,
) -> u64 {
  plane
    .register_rule(&RuleArgs {
      caller: &s3_caller(tid),
      scope: EventScope::SelfOnly,
      engine_id: EngineId::S3,
      source_pattern: pattern,
      target_fn_path: "ops",
      max_attempts: 2,
      base_backoff_ms: 50,
      max_depth: 2,
      is_alert_rule: false,
    })
    .await
    .expect("rule")
    .rule_id
}

pub(super) async fn put_obj<H: WorkerHost>(host: &H, key: &str, data: &[u8]) -> WorkerResult<()> {
  host
    .obj_binding("ASSETS")
    .expect("ASSETS binding")
    .put(key, data, ObjPutOpt::default())
    .await
    .map(|_| ())
}

// Boots one PG->S3 notification chain over `insert_sql` and runs the four dispatch rounds.
fn run_pg_s3_loop_breaker(insert_sql: &str, want: usize) -> (usize, usize, bool, usize) {
  test_rt().block_on(Box::pin(async {
    let (store, obj) = (MemKvStore::new(), MemObjStore::new());
    let engine = engine_with_plane(store.clone(), &AnyDbConfig::default());
    let runtime = WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8)
      .expect("worker runtime");
    runtime
      .deploy_json(s3_loop_body(2).as_bytes(), 0)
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
    let bucket = ensure_bucket_resource(plane.rel(), &mut rel_txn, tenant_id, "default", "assets", 10)
      .await
      .expect("bucket");
    BucketNotifyDeclConfig {
      bucket: String::from("assets"),
      rule_li: vec![BucketNotifyDecl {
        id: String::from("ops-loop"),
        target_kind: NotifyTargetKind::CloudFunction,
        filter: S3KeyFilter::default(),
        event_li: vec![String::from(EVENT_OBJECT_CREATED_PUT)],
        target_fn_path: String::from("/ops"),
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 3,
      }],
    }
    .register_for_bucket(
        plane.rel(),
        &mut rel_txn,
        &BucketRegisterCtx { caller: &session, owner: tenant_id, namespace: "default", now_ms: 10 },
        (bucket.resource_id, bucket.incarnation),
        &[],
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
    sql.execute(insert_sql).await.expect("insert");

    let now_sec = now_ms_sec().saturating_add(60);
    let (_, first) = runtime.run_once(now_sec, 8, 8).await.expect("pg");
    assert_eq!((first.polled, first.delivered), (want, want), "{first:?}");
    assert!(!scan_loop_error(&store, tenant_id).await);
    let (_, second) = runtime.run_once(now_sec, 8, 8).await.expect("s3");
    assert_eq!((second.polled, second.delivered), (want, want), "{second:?}");
    assert!(!scan_loop_error(&store, tenant_id).await);
    let (_, third) = runtime.run_once(now_sec, 8, 8).await.expect("loop");
    assert_eq!((third.polled, third.delivered), (want, want), "{third:?}");
    let loop_err = scan_loop_error(&store, tenant_id).await;
    assert!(loop_err);
    let (_, fourth) = runtime.run_once(now_sec, 8, 8).await.expect("idle");
    assert_eq!((fourth.polled, fourth.delivered), (0, 0));
    let obj_cnt = count_obj(&obj, "tenant/2/certs/").await;
    assert_eq!(obj_cnt, 3 * want);
    (third.delivered, fourth.delivered, loop_err, obj_cnt)
  }))
}

#[test]
fn cross_engine_pg_to_s3_notification_loop_breaker() {
  let (third, fourth, loop_err, obj_cnt) =
    run_pg_s3_loop_breaker("INSERT INTO cert_item VALUES (1, 'auto.example.com')", 1);
  assert_eq!((third, fourth, loop_err, obj_cnt), (1, 0, true, 3));
}

#[test]
fn cross_engine_pg_to_s3_multi_row_loop_breaker() {
  let (third, fourth, loop_err, obj_cnt) = run_pg_s3_loop_breaker(
    "INSERT INTO cert_item VALUES (1, 'a.example.com'), (2, 'b.example.com')",
    2,
  );
  assert_eq!((third, fourth, loop_err, obj_cnt), (2, 0, true, 6));
}

#[test]
fn if116_cron_claim_failure_keeps_trigger_dispatching_and_diagnoses_dual_errors() {
  test_rt().block_on(Box::pin(async {
    let fail_cron_claims = Rc::new(Cell::new(0));
    let fail_trig_scans = Rc::new(Cell::new(0));
    let store = FaultyKvStore {
      inner: MemKvStore::new(),
      fail_cron_claims: Rc::clone(&fail_cron_claims),
      fail_trig_scans: Rc::clone(&fail_trig_scans),
      fail_reads: Rc::new(Cell::new(false)),
    };
    let obj = MemObjStore::new();
    let engine = engine_with_plane(store.clone(), &AnyDbConfig::default());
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
  }));
}

#[test]
fn if178_host_dynamic_rules_exact_path_batch_delete_and_atomic_bindings() -> Result<(), String> {
  test_rt().block_on(Box::pin(async {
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
    let engine = engine_with_plane(store.clone(), &AnyDbConfig::default());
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
          jurisdiction: Default::default(),
          location_hint: Default::default(),
          default_consistency: Default::default(),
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
    put_obj(&host, "warm.txt", b"w").await.expect("warm");
    let outbox = KvTriggerOutbox::new(raw_kv.clone());
    assert!(
      outbox
        .poll_ready(u64::MAX, 16)
        .await
        .expect("poll")
        .is_empty()
    );

    let rule_id = register_s3_rule(&admin, t1, "s3/ASSETS/*#put").await;
    engine.tenant_plane().sync_gate_cdc().await.expect("sync 1");
    put_obj(&host, "k1", b"1").await.expect("put1");
    outbox.notify_tenant_committed(t1);
    assert_eq!(outbox.poll_ready(u64::MAX, 16).await.expect("p1").len(), 1);
    admin
      .set_rule_enabled(t1, rule_id, false)
      .await
      .expect("disable");
    engine.tenant_plane().sync_gate_cdc().await.expect("sync 2");
    put_obj(&host, "k2", b"2").await.expect("put2");
    assert_eq!(outbox.poll_ready(u64::MAX, 16).await.expect("p2").len(), 1);
    admin
      .set_rule_enabled(t1, rule_id, true)
      .await
      .expect("enable");
    engine.tenant_plane().sync_gate_cdc().await.expect("sync 3");
    put_obj(&host, "k3", b"3").await.expect("put3");
    assert_eq!(outbox.poll_ready(u64::MAX, 16).await.expect("p3").len(), 2);

    fail_reads.set(true);
    put_obj(&host, "k4", b"4").await.expect("steady");
    host
      .prepare_bundle(&make_bundle(t2, &[], &[("ASSETS", "b")]))
      .expect("prep t2");
    let read_blocked_put = put_obj(&host, "a", b"x").await;
    assert!(
      matches!(
        &read_blocked_put,
        Err(WorkerErr::Db(msg)) if msg.contains("injected kv read failure")
      ),
      "expected injected kv read failure, got {read_blocked_put:?}"
    );
    fail_reads.set(false);

    register_s3_rule(&admin, t2, "s3/ASSETS/a#put").await;
    register_s3_rule(&admin, t2, "s3/ASSETS/a#delete").await;
    engine
      .tenant_plane()
      .sync_gate_cdc()
      .await
      .expect("sync t2");
    put_obj(&host, "a", b"x").await.expect("put a");
    put_obj(&host, "other", b"y").await.expect("put other");
    let heads_before = obj.head_cnt.get();
    let binding = host.obj_binding("ASSETS").expect("b");
    let deleted = binding.delete_batch(&["a", "b", "a"]).await.expect("del");
    assert_eq!((deleted, obj.head_cnt.get()), (1, heads_before));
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
    let (mut saw_put, mut saw_delete) = (false, false);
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
        other => return Err(format!("unexpected event kind: {other}")),
      }
    }
    assert!(saw_put && saw_delete);

    host
      .prepare_bundle(&make_bundle(t1, &["DB1"], &[("ASSETS", "v2")]))
      .expect("prep v2");
    assert!(matches!(host.obj_binding("EXTRA"), Err(WorkerErr::Obj(m)) if m.contains("EXTRA")));
    assert!(matches!(host.sql_binding("DB2"), Err(WorkerErr::Db(m)) if m.contains("DB2")));
    // The scoped object adapter rejects traversal as an egress violation.
    let denied = host.prepare_bundle(&make_bundle(t1, &["DB_NEW"], &[("ASSETS", "../escape")]));
    assert!(
      matches!(&denied, Err(WorkerErr::EgressDenied(msg)) if msg.contains("../escape")),
      "expected the object scope to reject traversal, got {denied:?}"
    );
    assert!(matches!(host.sql_binding("DB_NEW"), Err(WorkerErr::Db(m)) if m.contains("DB_NEW")));
    put_obj(&host, "keep", b"1").await.expect("keep");
    let kept = obj
      .inner
      .get(&ObjKey::parse(&format!("tenant/{}/v2/keep", t1.get())).expect("k"))
      .await
      .expect("kept object must exist");
    assert_eq!(kept.data, b"1");
    let other = obj
      .inner
      .get(&ObjKey::parse(&format!("tenant/{t2}/b/other")).expect("tenant 2 key"))
      .await
      .expect("tenant 2 object must survive the rejected update");
    assert_eq!(other.data, b"y");
    assert!(
      host
        .obj_binding("ASSETS")
        .expect("tenant 1 binding")
        .head("other")
        .await
        .expect("tenant 1 lookup")
        .is_none()
    );
    Ok(())
  }))
}

#[test]
fn if178_trigger_batch_isolates_causal_context_across_orders() {
  test_rt().block_on(Box::pin(async {
    for reverse in [false, true] {
      let store = MemKvStore::new();
      let obj = MemObjStore::new();
      let plane = TenantPlane::new(store.clone()).expect("plane");
      plane.bootstrap_root(EngineMask::ALL).await.expect("root");
      let t1 = TenantId::ROOT;
      register_s3_rule(&plane, t1, "s3/ASSETS/*#put").await;

      let engine = engine_with_plane(store.clone(), &AnyDbConfig::default());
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
  }));
}

async fn seed_tenant(plane: &TenantPlane<MemKvStore>, name: &str) -> TenantId {
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, None)
    .await;
  TenantId::new(meta.expect("tenant").tenant_id).expect("tid")
}

async fn if231_outbox(kv: &MemKvStore, tid: TenantId) -> Vec<OutboxItem> {
  let outbox = KvTriggerOutbox::with_tenants(kv.clone(), vec![tid]);
  outbox.poll_ready(u64::MAX, 32).await.expect("poll")
}

// Exact rules emit one put plus one real delete; missing, duplicate, disabled and max-hop paths emit none.
async fn if231_host_event_contract<H: WorkerHost>(
  host: &H,
  plane: &TenantPlane<MemKvStore>,
  kv: &MemKvStore,
  tid: TenantId,
  set: impl Fn(TriggerCtx, u64),
) {
  host.prepare_bundle(&assets_bundle(tid)).expect("bundle");
  let put_rule = register_s3_rule(plane, tid, "s3/ASSETS/a#put").await;
  let del_rule = register_s3_rule(plane, tid, "s3/ASSETS/a#delete").await;
  plane.prepare_tenant(tid).await.expect("prepare");
  let binding = host.obj_binding("ASSETS").expect("binding");
  set(TriggerCtx::new(101), 1001);
  put_obj(host, "a", b"x").await.expect("put a");
  let opt = ObjPutOpt {
    cond: PutCond::if_absent(),
    ..ObjPutOpt::default()
  };
  let res = binding.put("a", b"y", opt).await.expect("absent");
  assert!(res.is_none());
  set(TriggerCtx::new(303), 1002);
  put_obj(host, "a", b"y").await.expect("put on trace 303");
  // A mixed batch delete of one real key plus missing and duplicate keys emits exactly one delete.
  let mixed_key_li = ["a", "absent", "a"];
  let mixed = binding.delete_batch(&mixed_key_li).await.expect("delete");
  assert_eq!(mixed, 1);
  let ev_li = if231_outbox(kv, tid).await;
  let mut got: Vec<(&str, &str, u64, u8, S3EventPayload)> = ev_li
    .iter()
    .map(|ev| {
      (
        ev.event.event_kind.as_ref(),
        ev.event.source_path.as_ref(),
        ev.event.trace_id,
        ev.event.hop_depth,
        S3EventPayload::decode(&ev.event.payload).expect("decode"),
      )
    })
    .collect();
  got.sort_by_key(|row| (row.0, row.2));
  assert_eq!(
    got,
    [
      ("delete", "s3/ASSETS/a", 303, 1, S3EventPayload::delete()),
      ("put", "s3/ASSETS/a", 101, 1, S3EventPayload::put(1)),
      ("put", "s3/ASSETS/a", 303, 1, S3EventPayload::put(1)),
    ]
  );
  // Disabled rules stage no event for writes, deletes, or repeated deletes of absent keys.
  for rule in [put_rule, del_rule] {
    plane.set_rule_enabled(tid, rule, false).await.expect("off");
  }
  put_obj(host, "a", b"z").await.expect("disabled put");
  assert_eq!(binding.delete_batch(&["a"]).await.expect("off"), 1);
  assert_eq!(binding.delete_batch(&["a"]).await.expect("off"), 0);
  assert_eq!(if231_outbox(kv, tid).await.len(), 3);
  // Reaching max_depth stages a trigger-error row and zero derived events.
  plane
    .set_rule_enabled(tid, put_rule, true)
    .await
    .expect("on");
  let deep = TriggerCtx {
    trace_id: 404,
    hop_depth: 2,
  };
  set(deep, 1003);
  put_obj(host, "a", b"deep").await.expect("put at max depth");
  set(TriggerCtx::new(0), 0);
  assert!(scan_loop_error(kv, tid).await);
  assert_eq!(if231_outbox(kv, tid).await.len(), 3);
}

#[test]
fn if231_role_host_events_are_identical_and_trace_isolated() {
  test_rt().block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let engine = engine_with_plane(kv.clone(), &AnyDbConfig::default());
    let tid = seed_tenant(engine.tenant_plane(), "if231_host").await;
    let host =
      ServerWorkerHost::new(Rc::clone(&engine), MemObjStore::new(), &[], &[]).expect("host");
    let set = |ctx: TriggerCtx, ts: u64| host.set_trigger_ctx(ctx, ts);
    if231_host_event_contract(&host, engine.tenant_plane(), &kv, tid, set).await;

    let gkv = MemKvStore::new();
    let gplane = Rc::new(TenantPlane::new(gkv.clone()).expect("plane"));
    let gtid = seed_tenant(&gplane, "if231_generic_host").await;
    let gate = Rc::new(HostOpGate::default());
    let ghost = GenericWorkerHost::new(Rc::clone(&gplane), MemObjStore::new(), gate).expect("host");
    let gset = |ctx: TriggerCtx, ts: u64| ghost.set_trigger_ctx(ctx, ts);
    if231_host_event_contract(&ghost, &gplane, &gkv, gtid, gset).await;
  }));
}

async fn if231_runtime_trace_isolation<F: WorkerCoreFactory>(
  rt: &WorkerdRuntime<MemKvStore, MemObjStore, F>,
  kv: &MemKvStore,
  tid: TenantId,
) {
  rt.deploy_json(deploy_body_no_cron(tid.get()).as_bytes(), 0)
    .await
    .expect("deploy");
  let path = FnPath::parse_single(tid, "ops", None).expect("path");
  let mk = |event_id: u64, trace_id: u64| TriggerEvent {
    event_id,
    source: EngineId::WORKER,
    origin_tenant_id: tid,
    runner_tenant_id: tid,
    trace_id,
    hop_depth: 0,
    truncated: false,
    locator: None,
    source_path: Box::from("manual/if231"),
    event_kind: Box::from("run"),
    ts: HlcTs::new(1000, 0),
    attempt: 1,
    payload: b"p".to_vec(),
  };
  let forward = rt
    .call_trigger_batch(&path, &[mk(1, 101), mk(2, 303)])
    .await;
  assert_eq!(forward, vec![TriggerOutcome::Ack, TriggerOutcome::Ack]);
  let reverse = rt
    .call_trigger_batch(&path, &[mk(3, 303), mk(4, 101)])
    .await;
  assert_eq!(reverse, vec![TriggerOutcome::Ack, TriggerOutcome::Ack]);
  let ev_li = if231_outbox(kv, tid).await;
  let row = |ev: &OutboxItem| {
    let e = &ev.event;
    (e.source_path.as_ref(), e.trace_id, e.hop_depth)
  };
  let mut got: Vec<(&str, u64, u8)> = ev_li.iter().map(row).collect();
  got.sort();
  let want = [
    ("s3/ASSETS/evt-1.txt", 101, 1),
    ("s3/ASSETS/evt-2.txt", 303, 1),
    ("s3/ASSETS/evt-3.txt", 303, 1),
    ("s3/ASSETS/evt-4.txt", 101, 1),
  ];
  assert_eq!(got, want);
}

#[test]
fn if231_runtime_trigger_batches_isolate_traces_for_both_factories() {
  test_rt().block_on(Box::pin(async {
    let (kv, obj) = (MemKvStore::new(), MemObjStore::new());
    let engine = engine_with_plane(kv.clone(), &AnyDbConfig::default());
    let tid = seed_tenant(engine.tenant_plane(), "if231_sql").await;
    register_s3_rule(engine.tenant_plane(), tid, "s3/ASSETS/*#put").await;
    engine
      .tenant_plane()
      .prepare_tenant(tid)
      .await
      .expect("prepare");
    let rt = WorkerdRuntime::new(engine, obj, 64 * 1024 * 1024, 8).expect("sql rt");
    if231_runtime_trace_isolation(&rt, &kv, tid).await;
    let (gkv, gobj) = (MemKvStore::new(), MemObjStore::new());
    let gplane = Rc::new(TenantPlane::new(gkv.clone()).expect("plane"));
    let gtid = seed_tenant(&gplane, "if231_generic").await;
    register_s3_rule(&gplane, gtid, "s3/ASSETS/*#put").await;
    gplane.prepare_tenant(gtid).await.expect("prepare");
    let factory = GenericCoreFactory::new(Rc::clone(&gplane), gobj.clone(), 64 * 1024 * 1024, 8);
    let grt = WorkerdRuntime::from_factory(
      gkv.clone(),
      NodeId::new(1),
      Some(gobj),
      Some(factory),
      false,
      true,
    )
    .expect("generic rt");
    if231_runtime_trace_isolation(&grt, &gkv, gtid).await;
  }));
}

// Outbox write failures must surface as `WorkerErr::Db` instead of a silent object mutation.
fn if231_assert_write_fault<T: fmt::Debug>(res: WorkerResult<T>) {
  assert!(
    matches!(&res, Err(WorkerErr::Db(msg)) if msg.contains("kv write fault")),
    "expected kv write fault, got {res:?}"
  );
}

async fn if231_write_failure<H: WorkerHost>(host: &H, tid: TenantId, fail: &Rc<Cell<bool>>) {
  host.prepare_bundle(&assets_bundle(tid)).expect("bundle");
  put_obj(host, "k", b"1").await.expect("seed put");
  fail.set(true);
  if231_assert_write_fault(put_obj(host, "p", b"2").await);
  let binding = host.obj_binding("ASSETS").expect("binding");
  if231_assert_write_fault(binding.delete_batch(&["k"]).await);
}

#[test]
fn if231_write_batch_failure_surfaces_on_put_and_delete_for_both_hosts() {
  test_rt().block_on(Box::pin(async {
    for colocated in [true, false] {
      let fail = Rc::new(Cell::new(false));
      let kv = FailWriteBatchKv {
        inner: MemKvStore::new(),
        fail: Rc::clone(&fail),
      };
      let admin = TenantPlane::new(kv.inner.clone()).expect("admin");
      let tid = seed_tenant(&admin, "if231_fault").await;
      register_s3_rule(&admin, tid, "s3/ASSETS/*#put").await;
      register_s3_rule(&admin, tid, "s3/ASSETS/*#delete").await;
      if colocated {
        let engine = engine_with_plane(kv.clone(), &AnyDbConfig::default());
        let host =
          ServerWorkerHost::new(Rc::clone(&engine), MemObjStore::new(), &[], &[]).expect("host");
        engine
          .tenant_plane()
          .prepare_tenant(tid)
          .await
          .expect("warm");
        if231_write_failure(&host, tid, &fail).await;
      } else {
        let host =
          GenericWorkerHost::from_kv(kv, MemObjStore::new(), Rc::new(HostOpGate::default()))
            .expect("host");
        host.tenant_plane().prepare_tenant(tid).await.expect("warm");
        if231_write_failure(&host, tid, &fail).await;
      }
    }
  }));
}
