use core::cell::RefCell;
use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_pg_engine::EngineCtx;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq};
use anydb_spi_tenant::{
  ApiTokenIssueReq, AuthSession, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask, EventInput,
  EventScope, TriggerCtx, sys_table_id,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_spi_worker::{FnPath, TriggerEvent, WorkerMethod, WorkerReq};
use anydb_srv::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, DeployReply, deploy_channel, serve_with_report_and_usage},
  },
  worker_deploy::WorkerDeployService,
  worker_runtime::WorkerdRuntime,
};
use anydb_tenant::{ERR_LOOP_DEPTH_EXCEEDED, RuleArgs, TenantPlane};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hio::spawn_local;
use hlc_clock::HlcTs;

use super::support::{
  CaptureSink, SCRIPT_B64, commit_sink, count_obj, decode_outbox_row, decode_trigger_error_row,
  deploy_body, deploy_body_no_cron, deploy_body_with, engine_with_plane, free_port, now_ms_sec,
  pg_identity, probe, rel_table_id_from_key, test_rt, wrangler_deploy_body,
};

#[test]
fn runtime_runs_cron_and_trigger_against_deployed_bundle() {
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = engine_with_plane(store.clone(), &anydb_pg_engine::AnyDbConfig::default());
    let runtime =
      WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("worker runtime");
    assert!(
      !runtime
        .deploy_json(deploy_body().as_bytes(), 0)
        .await
        .expect("deploy")
        .is_empty()
    );

    let outbox = KvTriggerOutbox::new(store.clone());
    let mut txn = store.begin(None).await.expect("txn");
    let t7 = TenantId::new(7).expect("tenant");
    outbox
      .enqueue_in_txn(
        &mut txn,
        &OutboxItem {
          event: TriggerEvent {
            event_id: 42,
            source: EngineId::WORKER,
            origin_tenant_id: t7,
            runner_tenant_id: t7,
            trace_id: 1,
            hop_depth: 0,
            truncated: false,
            locator: None,
            source_path: Box::from("manual/cert"),
            event_kind: Box::from("renew"),
            ts: HlcTs::new(1000, 0),
            attempt: 1,
            payload: b"hello".to_vec(),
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
    probe_key.extend_from_slice(&7_u64.to_be_bytes());
    txn
      .commit(&[store.shard_fence(&probe_key).expect("fence")], None)
      .await
      .expect("commit");

    let (cron, trigger) = runtime.run_once(3600, 8, 8).await.expect("run_once");
    assert_eq!(cron.succeeded, 1);
    assert_eq!(trigger.delivered, 1, "{trigger:?}");
    assert_eq!(
      obj
        .get(&ObjKey::parse("tenant/7/certs/sched.txt").expect("k"))
        .await
        .expect("cron")
        .data,
      b"cron-ok"
    );
    assert_eq!(
      obj
        .get(&ObjKey::parse("tenant/7/certs/evt-42.txt").expect("k"))
        .await
        .expect("trig")
        .data,
      b"hello"
    );

    let fetch = runtime
      .call_fetch(
        7,
        "ops",
        WorkerReq {
          method: WorkerMethod::Get,
          url: Box::from("https://worker.test/"),
          header_li: Vec::new(),
          body: Vec::new(),
        },
      )
      .await
      .expect("fetch");
    assert_eq!(
      (fetch.status, fetch.body.as_slice()),
      (200, b"ok".as_slice())
    );
  }));
}

#[test]
fn admin_http_deploy_persists_bundle_for_worker_runtime() {
  let admin_addr = free_port();
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = engine_with_plane(store.clone(), &anydb_pg_engine::AnyDbConfig::default());
    let plane = Rc::clone(engine.tenant_plane());
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let root_principal = PrincipalId::new(1).expect("root principal");
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: root_principal,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(root_principal),
        label: "worker-deploy-test",
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN),
        resource_id: None,
        expires_ms: None,
      })
      .await
      .expect("issue root token");
    let worker_runtime =
      WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("worker runtime");
    let (deploy_tx, deploy_rx) = deploy_channel();
    let admin_state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      None,
    )
    .with_deploy(deploy_tx)
    .with_auth_plane(plane);
    let stop = Shutdown::new();
    let admin_stop = stop.clone();
    let _admin = spawn_local(async move {
      let _ = serve_with_report_and_usage(admin_addr, admin_state, admin_stop).await;
    });
    let worker_stop = stop.clone();
    let _worker = spawn_local(async move {
      worker_runtime.run(worker_stop, Some(deploy_rx)).await;
    });

    let body = deploy_body();
    let req = format!(
      "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin_addr}\r\nAuthorization: Bearer {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
      issued.token,
      body.len()
    );
    let resp = probe(admin_addr, &req).await.expect("deploy response");
    assert!(
      resp.starts_with("HTTP/1.1 200 OK\r\n")
        && resp.contains("\"ok\":true")
        && resp.contains("\"etag\":\""),
      "{resp}"
    );
    let manifest = WorkerDeployService::new(store, obj)
      .load_current(7, "ops")
      .await
      .expect("load")
      .expect("manifest");
    assert_ne!(manifest.etag, [0_u8; 32]);
    stop.trigger();
  }));
}

#[test]
fn tenant_plane_event_dispatch_and_hop_depth_breaker() {
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = engine_with_plane(store.clone(), &anydb_pg_engine::AnyDbConfig::default());
    let runtime = WorkerdRuntime::new(engine, obj, 64 * 1024 * 1024, 8).expect("worker runtime");
    assert!(
      !runtime
        .deploy_json(
          deploy_body_with(1, SCRIPT_B64, 294, "[\"* * * * *\"]").as_bytes(),
          0
        )
        .await
        .expect("deploy")
        .is_empty()
    );

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let session = AuthSession {
      tenant_id: TenantId::ROOT,
      principal_id: PrincipalId::new(1).expect("p"),
      engine_id: EngineId::PG,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    plane
      .register_rule(&RuleArgs {
        caller: &session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/db#write",
        target_fn_path: "ops",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("rule");
    let event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: b"row".to_vec(),
    };
    let mut sink = CaptureSink::default();
    assert_eq!(
      plane
        .stage_in_txn(
          &mut sink,
          &TriggerCtx::new(77),
          &EventStageReq {
            origin_tenant_id: TenantId::ROOT,
            occurred_ms: 1000,
            occurrence_id: 1,
            input: event.as_ref()
          }
        )
        .expect("stage"),
      1
    );
    assert_eq!(
      rel_table_id_from_key(&sink.puts[0].0),
      Some(sys_table_id::OUTBOX)
    );
    let entry = decode_outbox_row(&sink.puts[0].0, &sink.puts[0].1);
    assert_eq!(entry.hop_depth, 1);
    let env = entry.decode_envelope().expect("env");
    assert_eq!((env.trace_id, env.target_module.as_ref()), (77, "ops"));
    commit_sink(&store, sink).await;

    let (_, trigger) = runtime.run_once(3600, 8, 8).await.expect("run_once");
    assert_eq!(trigger.delivered, 1, "{trigger:?}");

    let mut loop_sink = CaptureSink::default();
    assert_eq!(
      plane
        .stage_in_txn(
          &mut loop_sink,
          &TriggerCtx {
            trace_id: 77,
            hop_depth: 2
          },
          &EventStageReq {
            origin_tenant_id: TenantId::ROOT,
            occurred_ms: 2000,
            occurrence_id: 2,
            input: event.as_ref()
          }
        )
        .expect("loop"),
      0
    );
    let rec = decode_trigger_error_row(&loop_sink.puts[0].0, &loop_sink.puts[0].1);
    assert_eq!((rec.code, rec.hop_depth), (ERR_LOOP_DEPTH_EXCEEDED, 2));
    assert!(rec.message.contains("LOOP_DEPTH_EXCEEDED"));
  }));
}

#[test]
fn sys_tenant_create_subtree_trigger_delivers_worker() {
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = engine_with_plane(store.clone(), &anydb_pg_engine::AnyDbConfig::default());
    let runtime =
      WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("worker runtime");
    runtime
      .deploy_json(deploy_body_no_cron(1).as_bytes(), 0)
      .await
      .expect("deploy");

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let session = AuthSession {
      tenant_id: TenantId::ROOT,
      principal_id: PrincipalId::new(1).expect("p"),
      engine_id: EngineId::SYS,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    plane
      .register_rule(&RuleArgs {
        caller: &session,
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/tenant#create",
        target_fn_path: "ops",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("subtree rule");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await
      .expect("child");
    assert_eq!(child.tenant_id, 2);

    let (cron, trigger) = runtime
      .run_once(now_ms_sec().saturating_add(60), 8, 8)
      .await
      .expect("dispatch");
    assert_eq!(
      (
        cron.polled,
        trigger.polled,
        trigger.delivered,
        trigger.terminal_failed
      ),
      (0, 1, 1, 0)
    );
    assert_eq!(count_obj(&obj, "tenant/1/certs/").await, 1);
  }));
}

#[test]
fn wrangler_artifact_admin_deploy_fetch_and_scheduled() {
  let admin_addr = free_port();
  test_rt().block_on(Box::pin(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = Rc::new(TenantPlane::new(store.clone()).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await
      .expect("child");
    let engine = Rc::new(
      EngineCtx::from_backend_with_plane(store, Rc::clone(&plane), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let worker_runtime = Rc::new(
      WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8)
        .expect("worker runtime"),
    );
    pg_identity(&engine, child.tenant_id).await;
    let root_principal = PrincipalId::new(1).expect("root principal");
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: root_principal,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(root_principal),
        label: "wrangler-deploy-test",
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN),
        resource_id: None,
        expires_ms: None,
      })
      .await
      .expect("issue root token");

    let (deploy_tx, deploy_rx) = deploy_channel();
    let admin_state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      None,
    )
    .with_deploy(deploy_tx)
    .with_auth_plane(plane);
    let stop = Shutdown::new();
    let admin_stop = stop.clone();
    let _admin = spawn_local(async move {
      let _ = serve_with_report_and_usage(admin_addr, admin_state, admin_stop).await;
    });
    let service_runtime = Rc::clone(&worker_runtime);
    let deploy_task = spawn_local(async move {
      for _ in 0..2 {
        let Ok(req) = deploy_rx.recv().await else {
          break;
        };
        let reply = match service_runtime.deploy_json(&req.body, req.now_sec).await {
          Ok(etag) => DeployReply::Ok(etag),
          Err(msg) => DeployReply::Err(msg),
        };
        let _ = req.reply.try_send(reply);
      }
    });
    for body in [
      wrangler_deploy_body(child.tenant_id, "[]"),
      wrangler_deploy_body(child.tenant_id, "[\"* * * * *\"]"),
    ] {
      let req = format!(
        "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin_addr}\r\nAuthorization: Bearer {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
        issued.token,
        body.len()
      );
      let resp = probe(admin_addr, &req).await.expect("deploy");
      assert!(
        resp.starts_with("HTTP/1.1 200 OK\r\n") && resp.contains("\"ok\":true"),
        "{resp}"
      );
    }
    let _ = deploy_task.await;

    let res = worker_runtime
      .call_fetch(
        child.tenant_id,
        "anydb-wrangler-verify",
        WorkerReq {
          method: WorkerMethod::Get,
          url: Box::from("https://worker.test/"),
          header_li: Vec::new(),
          body: Vec::new(),
        },
      )
      .await
      .expect("fetch");
    assert_eq!(
      (res.status, res.body.as_slice()),
      (200, b"wrangler-ok:1".as_slice())
    );
    let (cron, _) = worker_runtime
      .run_once(now_ms_sec().saturating_add(60), 8, 8)
      .await
      .expect("cron");
    assert_eq!(cron.succeeded, 1);
    assert_eq!(
      obj
        .get(&ObjKey::parse(&format!("tenant/{}/certs/sched.txt", child.tenant_id)).expect("k"))
        .await
        .expect("sched")
        .data,
      b"wrangler-cron"
    );
    stop.trigger();
  }));
}
