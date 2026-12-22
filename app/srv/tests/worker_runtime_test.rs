#![cfg(feature = "worker_workerd")]

use std::{
  cell::RefCell,
  net::{SocketAddr, TcpListener},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv_mock::spi::MemKvStore;
use anydb_kv_spi::{KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_net::Shutdown;
use anydb_obj_api::{ObjKey, ObjStore};
use anydb_pg_engine::EngineCtx;
use anydb_srv::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, deploy_channel, serve_with_report_and_usage},
  },
  worker_deploy::WorkerDeployService,
  worker_obj::KvObjStore,
  worker_runtime::WorkerdRuntime,
};
use anydb_worker_spi::{EngineId, FnPath, TenantId, TriggerEvent, WorkerMethod, WorkerReq};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hio::{current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::AsyncReadRent;
use hlc_clock::HlcTs;

const SCRIPT_B64: &str = "ZXhwb3J0IGRlZmF1bHQgewogIGFzeW5jIGZldGNoKCkgeyByZXR1cm4gbmV3IFJlc3BvbnNlKCdvaycpOyB9LAogIGFzeW5jIHNjaGVkdWxlZChjdHJsLCBlbnYpIHsKICAgIGF3YWl0IGVudi5BU1NFVFMucHV0KCdzY2hlZC50eHQnLCAnY3Jvbi1vaycpOwogIH0sCiAgYXN5bmMgdHJpZ2dlcihldmVudCwgZW52KSB7CiAgICBhd2FpdCBlbnYuQVNTRVRTLnB1dCgnZXZ0LScgKyBldmVudC5ldmVudF9pZCArICcudHh0JywgZXZlbnQucGF5bG9hZCk7CiAgICByZXR1cm4geyBzdGF0dXM6ICdhY2snIH07CiAgfSwKfTsK";

fn deploy_body() -> String {
  format!(
    r#"{{
      "manifest": {{
        "schema_ver": 1,
        "tenant_id": 7,
        "name": "ops",
        "entry": "index.js",
        "chunk_li": [{{"path":"index.js","kind":"esm","size":294,"crc32":"8b487e3e","encoding":"identity"}}],
        "bucket_li": [{{"binding":"ASSETS","prefix":"certs","read_only":false}}],
        "cron_li": ["* * * * *"],
        "compat_date": "2026-01-01",
        "etag": ""
      }},
      "chunk_li": [{{"path":"index.js","data_b64":"{SCRIPT_B64}"}}]
    }}"#
  )
}

#[test]
fn runtime_runs_cron_and_trigger_against_deployed_bundle() {
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let store = MemKvStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_runtime::AnyDbConfig::default())
        .expect("engine"),
    );
    let runtime = WorkerdRuntime::new(engine, 64 * 1024 * 1024, 8).expect("worker runtime");
    let etag = runtime
      .deploy_json(deploy_body().as_bytes(), 0)
      .await
      .expect("deploy");
    assert!(!etag.is_empty());

    let outbox = KvTriggerOutbox::new(store.clone());
    let mut txn = store.begin(None).await.expect("txn");
    let item = OutboxItem {
      event: TriggerEvent {
        event_id: 42,
        source: EngineId::WORKER,
        origin_tenant_id: TenantId::ROOT,
        runner_tenant_id: TenantId::ROOT,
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
      tenant_id: 7,
      target_path: FnPath::parse_single(7, "/ops", None).expect("path"),
      is_alert_rule: false,
      next_attempt_ms: 1000,
      max_retry: 3,
      base_backoff_ms: 100,
    };
    outbox.enqueue_in_txn(&mut txn, &item).expect("enqueue");
    txn.commit(None).await.expect("commit");

    let (cron, trigger) = runtime.run_once(3600, 8, 8).await.expect("run_once");
    assert_eq!(cron.succeeded, 1);
    assert_eq!(trigger.delivered, 1);

    let adapter = KvObjStore::new(store.clone());
    let cron_data = adapter
      .get(&ObjKey::parse("tenant/7/certs/sched.txt").expect("key"))
      .await
      .expect("cron object");
    assert_eq!(cron_data, b"cron-ok");
    let evt_data = adapter
      .get(&ObjKey::parse("tenant/7/certs/evt-42.txt").expect("key"))
      .await
      .expect("trigger object");
    assert_eq!(evt_data, b"hello");

    let sql_payload = br#"{"event_id":43,"source_kind":0,"source_path":"pg/public/cert","event_kind":"insert","ts_ms":1000,"ts_logical":0,"attempt":1,"payload":[104,105],"tenant_id":7,"mod_name":"ops","sub_path":"/","version":null,"is_alert_rule":false,"next_attempt_ms":1000,"max_retry":3,"base_backoff_ms":100}"#;
    let sql_key = b"trg/outbox/00000000000000001000/00000000000000000043".to_vec();
    store
      .write_batch(
        &[WriteItem {
          key: sql_key,
          op: WriteOp::Put(sql_payload.to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("sql outbox");
    let (_, trigger_sql) = runtime.run_once(3600, 8, 8).await.expect("sql trigger");
    assert_eq!(trigger_sql.delivered, 1);
    let sql_data = adapter
      .get(&ObjKey::parse("tenant/7/certs/evt-43.txt").expect("key"))
      .await
      .expect("sql trigger object");
    assert_eq!(sql_data, b"hi");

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
    assert_eq!(fetch.status, 200);
    assert_eq!(fetch.body, b"ok");
  });
}

fn free_port() -> SocketAddr {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
  listener.local_addr().expect("addr")
}

async fn raw_request(addr: SocketAddr, request: &str) -> Result<String, String> {
  let mut stream = timeout(
    Duration::from_millis(500),
    TcpStream::connect(current_net_core(), addr),
  )
  .await
  .map_err(|_| String::from("connect timed out"))?
  .map_err(|err| format!("connect failed: {err}"))?;
  let (written, _) = stream.write_all(request.as_bytes().to_vec()).await;
  written.map_err(|err| format!("write failed: {err}"))?;
  let mut body = Vec::new();
  loop {
    let (res, chunk) = timeout(
      Duration::from_millis(500),
      stream.read(vec![0_u8; 16 * 1024]),
    )
    .await
    .map_err(|_| String::from("read timed out"))?;
    let cnt = res.map_err(|err| format!("read failed: {err}"))?;
    if cnt == 0 {
      break;
    }
    body.extend_from_slice(&chunk.as_slice()[..cnt]);
  }
  Ok(String::from_utf8_lossy(&body).into_owned())
}

async fn probe(addr: SocketAddr, request: &str) -> Result<String, String> {
  let deadline = Instant::now() + Duration::from_secs(10);
  loop {
    match raw_request(addr, request).await {
      Ok(response) => return Ok(response),
      Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(20)).await,
      Err(err) => return Err(err),
    }
  }
}

#[test]
fn admin_http_deploy_persists_bundle_for_worker_runtime() {
  let admin_addr = free_port();
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let store = MemKvStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_runtime::AnyDbConfig::default())
        .expect("engine"),
    );
    let worker_runtime =
      WorkerdRuntime::new(engine, 64 * 1024 * 1024, 8).expect("worker runtime");
    let (deploy_tx, deploy_rx) = deploy_channel();
    let admin_state = AdminState::new(
      Rc::new(RefCell::new(MetricsSnapshot::default())),
      None,
      None,
      None,
    )
    .with_deploy(deploy_tx);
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
    let request = format!(
      "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin_addr}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
      body.len()
    );
    let response = probe(admin_addr, &request).await.expect("deploy response");
    assert!(
      response.starts_with("HTTP/1.1 200 OK\r\n"),
      "unexpected response: {response}"
    );
    assert!(response.contains("\"ok\":true"), "{response}");
    assert!(response.contains("\"etag\":\""), "{response}");

    let svc = WorkerDeployService::new(store.clone());
    let manifest = svc
      .load_current(7, "ops")
      .await
      .expect("load current")
      .expect("manifest");
    assert!(!manifest.etag.is_empty());
    stop.trigger();
  });
}
