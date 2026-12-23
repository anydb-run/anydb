#![cfg(feature = "worker_workerd")]

use std::{
  cell::RefCell,
  net::{SocketAddr, TcpListener},
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{OrgId, RoleId, TimeoutCeiling};
use anydb_mock_kv::spi::MemKvStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{BucketNotificationConfig, BucketNotificationRule, EVENT_OBJECT_CREATED_PUT};
use anydb_pg_engine::{CreateRoleSpec, EngineCtx, SessionHandle};
use anydb_rel_sys::{OutboxEntry, TriggerErrorRecord};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec,
  rel_table_id_from_key,
};
use anydb_spi_tenant::{
  AuthSession, CapMask, EventEmitSpi, EventInput, EventScope, SessionIdentity, TriggerCtx,
  sys_table_id,
};
use anydb_spi_proto::{EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_type::{
  DatabaseId, EngineId, EngineMask, PrincipalId, RowCodec, RowRef, RowScratch, SchemaId, TenantId,
};
use anydb_spi_worker::{FnPath, TriggerEvent, WorkerMethod, WorkerReq};
use anydb_srv::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, DeployReply, deploy_channel, serve_with_report_and_usage},
  },
  worker_deploy::WorkerDeployService,
  worker_obj::KvObjStore,
  worker_runtime::WorkerdRuntime,
};
use anydb_tenant::{ERR_LOOP_DEPTH_EXCEEDED, RuleArgs, TenantPlane};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hio::{current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_trait::AsyncReadRent;
use hlc_clock::HlcTs;

const SCRIPT_B64: &str = "ZXhwb3J0IGRlZmF1bHQgewogIGFzeW5jIGZldGNoKCkgeyByZXR1cm4gbmV3IFJlc3BvbnNlKCdvaycpOyB9LAogIGFzeW5jIHNjaGVkdWxlZChjdHJsLCBlbnYpIHsKICAgIGF3YWl0IGVudi5BU1NFVFMucHV0KCdzY2hlZC50eHQnLCAnY3Jvbi1vaycpOwogIH0sCiAgYXN5bmMgdHJpZ2dlcihldmVudCwgZW52KSB7CiAgICBhd2FpdCBlbnYuQVNTRVRTLnB1dCgnZXZ0LScgKyBldmVudC5ldmVudF9pZCArICcudHh0JywgZXZlbnQucGF5bG9hZCk7CiAgICByZXR1cm4geyBzdGF0dXM6ICdhY2snIH07CiAgfSwKfTsK";
const WRANGLER_BUNDLE: &[u8] = include_bytes!("fixtures/wrangler_verify.js");

fn b64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let first = u32::from(chunk[0]);
    let second = u32::from(*chunk.get(1).unwrap_or(&0));
    let third = u32::from(*chunk.get(2).unwrap_or(&0));
    let triple = (first << 16) | (second << 8) | third;
    out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
    if chunk.len() > 1 {
      out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
    } else {
      out.push('=');
    }
    if chunk.len() > 2 {
      out.push(TABLE[(triple & 0x3f) as usize] as char);
    } else {
      out.push('=');
    }
  }
  out
}

fn wrangler_deploy_body(tenant_id: u64, cron_li: &str) -> String {
  let b64 = b64_encode(WRANGLER_BUNDLE);
  format!(
    r#"{{
      "manifest": {{
        "schema_ver": 1,
        "tenant_id": {tenant_id},
        "name": "anydb-wrangler-verify",
        "entry": "index.js",
        "chunk_li": [{{"path":"index.js","kind":"esm","size":{},"crc32":"","encoding":"identity"}}],
        "binding_li": [{{"binding":"OPS","db_name":"opsdb","read_only":false}}],
        "bucket_li": [{{"binding":"ASSETS","prefix":"certs","read_only":false}}],
        "cron_li": {cron_li},
        "compat_date": "2026-01-01",
        "compat_flag_li": ["nodejs_compat"],
        "etag": ""
      }},
      "chunk_li": [{{"path":"index.js","data_b64":"{b64}"}}]
    }}"#,
    WRANGLER_BUNDLE.len()
  )
}

async fn pg_identity(engine: &Rc<EngineCtx<MemKvStore>>, tenant_id: u64) -> SessionIdentity {
  let org_id = OrgId::new(tenant_id);
  let tenant_name = format!("tenant-{tenant_id}");
  engine
    .ensure_org_id(org_id, &tenant_name, TimeoutCeiling::default())
    .await
    .expect("org");
  let db = engine
    .ensure_database(org_id, "opsdb", RoleId::new(1))
    .await
    .expect("database");
  let role = engine
    .create_role(CreateRoleSpec::login(
      org_id,
      db.db_id,
      "anydb_worker",
      true,
      CapMask::ALL,
      None,
    ))
    .await
    .expect("role");
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(tenant_id).unwrap_or(TenantId::ROOT),
    tenant_name: Box::from(tenant_name),
    db_id: DatabaseId::new(db.db_id.get()),
    db_name: Box::from("opsdb"),
    principal_id: PrincipalId::new(role.role_id.get())
      .unwrap_or_else(|| PrincipalId::new(1).expect("pid")),
    principal_name: Box::from("anydb_worker"),
    is_superuser: true,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

fn deploy_body_for(tenant_id: u64) -> String {
  format!(
    r#"{{
      "manifest": {{
        "schema_ver": 1,
        "tenant_id": {tenant_id},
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

fn deploy_body() -> String {
  deploy_body_for(7)
}

fn deploy_body_no_cron(tenant_id: u64) -> String {
  deploy_body_for(tenant_id).replace("\"cron_li\": [\"* * * * *\"]", "\"cron_li\": []")
}

type StagedRow = (Vec<u8>, Vec<u8>);

#[derive(Default)]
struct CaptureSink {
  puts: Vec<StagedRow>,
}

impl EventTxnSink for CaptureSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.puts.push((key, value));
    Ok(())
  }

  fn delete(&mut self, _key: Vec<u8>) -> ProtoResult<()> {
    Ok(())
  }
}

async fn commit_sink(store: &MemKvStore, sink: CaptureSink) {
  let mut txn = store.begin(None).await.expect("txn");
  for (key, val) in sink.puts {
    txn.put(key, val).expect("stage put");
  }
  txn.commit(None).await.expect("commit");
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
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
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
        origin_tenant_id: TenantId::new(7).expect("tenant"),
        runner_tenant_id: TenantId::new(7).expect("tenant"),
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
      tenant_id: TenantId::new(7).expect("tenant"),
      target_path: FnPath::parse_single(TenantId::new(7).expect("tenant"), "/ops", None)
        .expect("path"),
      is_alert_rule: false,
      next_attempt_ms: 1000,
      max_retry: 3,
      base_backoff_ms: 100,
    };
    outbox.enqueue_in_txn(&mut txn, &item).expect("enqueue");
    txn.commit(None).await.expect("commit");

    let (cron, trigger) = runtime.run_once(3600, 8, 8).await.expect("run_once");
    assert_eq!(cron.succeeded, 1);
    assert_eq!(trigger.delivered, 1, "{trigger:?}");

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
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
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

#[test]
fn tenant_plane_event_dispatch_and_hop_depth_breaker() {
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let store = MemKvStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let runtime = WorkerdRuntime::new(engine, 64 * 1024 * 1024, 8).expect("worker runtime");
    let etag = runtime
      .deploy_json(deploy_body_for(1).as_bytes(), 0)
      .await
      .expect("deploy");
    assert!(!etag.is_empty());

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let session = AuthSession {
      tenant_id: TenantId::ROOT,
      principal_id: PrincipalId::new(1).expect("principal"),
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
        max_retry: 3,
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
    let staged = plane
      .stage_in_txn(
        &mut sink,
        &TriggerCtx::new(77),
        &EventStageReq {
          origin_tenant_id: TenantId::ROOT,
          occurred_ms: 1000,
          input: &event,
        },
      )
      .expect("stage");
    assert_eq!(staged, 1);
    let key = &sink.puts[0].0;
    assert_eq!(key.len(), 35);
    assert_eq!(key[0], b's');
    assert_eq!(key[1], 8);
    assert_eq!(
      u64::from_be_bytes(key[2..10].try_into().expect("tenant bytes")),
      TenantId::ROOT.get()
    );
    assert_eq!(rel_table_id_from_key(key), Some(sys_table_id::OUTBOX));
    assert_eq!(key[18], b'r');
    let entry = decode_outbox_row(&sink.puts[0].1);
    assert_eq!(entry.hop_depth, 1);
    let env = entry.decode_envelope().expect("outbox envelope");
    assert_eq!(env.trace_id, 77);
    assert_eq!(env.target_module, "ops");
    commit_sink(&store, sink).await;

    let (_cron, trigger) = runtime.run_once(3600, 8, 8).await.expect("run_once");
    assert_eq!(trigger.delivered, 1, "{trigger:?}");

    let mut loop_sink = CaptureSink::default();
    let staged_loop = plane
      .stage_in_txn(
        &mut loop_sink,
        &TriggerCtx {
          trace_id: 77,
          hop_depth: 2,
        },
        &EventStageReq {
          origin_tenant_id: TenantId::ROOT,
          occurred_ms: 2000,
          input: &event,
        },
      )
      .expect("stage loop");
    assert_eq!(staged_loop, 0);
    assert_eq!(loop_sink.puts.len(), 1);
    let table_id = rel_table_id_from_key(&loop_sink.puts[0].0).expect("error table id");
    assert_eq!(table_id, sys_table_id::TRIGGER_ERROR);
    let rec = decode_trigger_error_row(&loop_sink.puts[0].1);
    assert_eq!(rec.code, ERR_LOOP_DEPTH_EXCEEDED);
    assert_eq!(rec.hop_depth, 2);
    assert!(rec.message.contains("LOOP_DEPTH_EXCEEDED"));
  });
}

fn prefix_upper(prefix: &[u8]) -> Option<Vec<u8>> {
  let mut end = prefix.to_vec();
  for byte in end.iter_mut().rev() {
    if *byte < u8::MAX {
      *byte += 1;
      return Some(end);
    }
  }
  None
}

fn decode_outbox_row(raw: &[u8]) -> OutboxEntry {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], &mut scratch)
    .expect("decode outbox srow");
  let mut col_id_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (col_id, datum) in decoded.iter() {
    col_id_li.push(col_id);
    datum_li.push(datum);
  }
  let row_ref = RowRef::new(&col_id_li, &datum_li);
  OutboxEntry::decode(&row_ref).expect("decode OutboxEntry")
}

fn decode_trigger_error_row(raw: &[u8]) -> TriggerErrorRecord {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], raw, &[], &mut scratch)
    .expect("decode srow");
  let mut col_id_li = Vec::with_capacity(decoded.len());
  let mut datum_li = Vec::with_capacity(decoded.len());
  for (col_id, datum) in decoded.iter() {
    col_id_li.push(col_id);
    datum_li.push(datum);
  }
  let row_ref = RowRef::new(&col_id_li, &datum_li);
  TriggerErrorRecord::decode(&row_ref).expect("decode TriggerErrorRecord")
}

fn now_ms_sec() -> i64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|dur| i64::try_from(dur.as_secs()).unwrap_or(i64::MAX))
    .unwrap_or(0)
}

async fn count_obj(store: &MemKvStore, scope: &str) -> usize {
  let start = format!("sys/worker/obj/obj/{scope}").into_bytes();
  let end = prefix_upper(&start).unwrap_or_default();
  store
    .scan(&KeyRange::forward(start, end, 64), None, None)
    .await
    .expect("scan objects")
    .len()
}

async fn scan_loop_error(store: &MemKvStore, tenant: TenantId) -> bool {
  let plane = TenantPlane::new(store.clone()).expect("plane");
  let txn = plane
    .rel()
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      TriggerErrorRecord::TABLE,
    )
    .await
    .expect("begin error scan");
  let shard = ShardKey::from_u64(tenant.get());
  let range = RowRange::all_in_shard(shard, 64);
  let mut scan = txn
    .scan(TriggerErrorRecord::TABLE, &range)
    .await
    .expect("scan errors");
  let mut batch = RowBatch::new();
  while scan.next_batch(&mut batch, 16).await.expect("next") > 0 {
    for raw in batch.iter() {
      let rec = decode_trigger_error_row(raw.val);
      if rec.code == ERR_LOOP_DEPTH_EXCEEDED {
        assert_eq!(rec.hop_depth, 2);
        assert!(rec.message.contains("LOOP_DEPTH_EXCEEDED"));
        let _ = txn.rollback().await;
        return true;
      }
    }
  }
  let _ = txn.rollback().await;
  false
}

#[test]
fn sys_tenant_create_subtree_trigger_delivers_worker() {
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let store = MemKvStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let runtime = WorkerdRuntime::new(engine, 64 * 1024 * 1024, 8).expect("worker runtime");
    runtime
      .deploy_json(deploy_body_no_cron(1).as_bytes(), 0)
      .await
      .expect("deploy");

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let session = AuthSession {
      tenant_id: TenantId::ROOT,
      principal_id: PrincipalId::new(1).expect("principal"),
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
        max_retry: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("subtree rule");

    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await
      .expect("child tenant");
    assert_eq!(child.tenant_id, 2);

    let now_sec = now_ms_sec().saturating_add(60);
    let (cron, trigger) = runtime.run_once(now_sec, 8, 8).await.expect("dispatch");
    assert_eq!(cron.polled, 0);
    assert_eq!(trigger.polled, 1, "{trigger:?}");
    assert_eq!(trigger.delivered, 1, "{trigger:?}");
    assert_eq!(trigger.terminal_failed, 0);
    assert_eq!(count_obj(&store, "tenant/1/certs/").await, 1);
  });
}

#[test]
fn cross_engine_pg_to_s3_notification_loop_breaker() {
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let store = MemKvStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let runtime =
      WorkerdRuntime::new(Rc::clone(&engine), 64 * 1024 * 1024, 8).expect("worker runtime");
    runtime
      .deploy_json(deploy_body_no_cron(2).as_bytes(), 0)
      .await
      .expect("deploy");

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await
      .expect("child tenant");
    let tenant_id = TenantId::new(child.tenant_id).expect("child tenant id");
    let session = AuthSession {
      tenant_id,
      principal_id: PrincipalId::new(1).expect("principal"),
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
        max_retry: 3,
        base_backoff_ms: 100,
        max_depth: 2,
      }],
    };
    notify_cfg
      .register(&plane, &session, tenant_id)
      .await
      .expect("put bucket notification");

    let identity = pg_identity(&engine, child.tenant_id).await;
    let mut sql = SessionHandle::new(Rc::clone(&engine), identity, true);
    sql
      .execute("CREATE TABLE cert_item (id INT PRIMARY KEY, domain TEXT)")
      .await
      .expect("create table");
    sql
      .execute(
        "CREATE TRIGGER t_ops AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops')",
      )
      .await
      .expect("create trigger");
    sql
      .execute("INSERT INTO cert_item VALUES (1, 'auto.example.com')")
      .await
      .expect("insert");

    let now_sec = now_ms_sec().saturating_add(60);
    let (_, first) = runtime.run_once(now_sec, 8, 8).await.expect("pg dispatch");
    assert_eq!(first.polled, 1, "{first:?}");
    assert_eq!(first.delivered, 1, "{first:?}");
    assert_eq!(count_obj(&store, "tenant/2/certs/").await, 1);
    assert!(!scan_loop_error(&store, tenant_id).await);

    let (_, second) = runtime.run_once(now_sec, 8, 8).await.expect("s3 dispatch");
    assert_eq!(second.delivered, 1, "{second:?}");
    assert_eq!(count_obj(&store, "tenant/2/certs/").await, 2);
    assert!(!scan_loop_error(&store, tenant_id).await);

    let (_, third) = runtime.run_once(now_sec, 8, 8).await.expect("loop stopped");
    assert_eq!(third.delivered, 1, "{third:?}");
    assert_eq!(count_obj(&store, "tenant/2/certs/").await, 3);
    assert!(scan_loop_error(&store, tenant_id).await);

    let (_, fourth) = runtime.run_once(now_sec, 8, 8).await.expect("idle");
    assert_eq!(fourth.polled, 0, "{fourth:?}");
    assert_eq!(fourth.delivered, 0);
  });
}

#[test]
fn wrangler_artifact_admin_deploy_fetch_and_scheduled() {
  let admin_addr = free_port();
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let store = MemKvStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
    let worker_runtime = Rc::new(
      WorkerdRuntime::new(Rc::clone(&engine), 64 * 1024 * 1024, 8).expect("worker runtime"),
    );
    pg_identity(&engine, 2).await;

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

    let body = wrangler_deploy_body(2, "[]");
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

    let res = worker_runtime
      .call_fetch(
        2,
        "anydb-wrangler-verify",
        WorkerReq {
          method: WorkerMethod::Get,
          url: Box::from("https://worker.test/"),
          header_li: Vec::new(),
          body: Vec::new(),
        },
      )
      .await
      .expect("wrangler fetch");
    assert_eq!(res.status, 200);
    assert_eq!(res.body, b"wrangler-ok:1");

    let body = wrangler_deploy_body(2, "[\"* * * * *\"]");
    let request = format!(
      "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin_addr}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
      body.len()
    );
    let response = probe(admin_addr, &request).await.expect("cron deploy response");
    assert!(
      response.starts_with("HTTP/1.1 200 OK\r\n"),
      "unexpected response: {response}"
    );
    let _ = deploy_task.await;

    let now_sec = now_ms_sec().saturating_add(60);
    let (cron, _) = worker_runtime.run_once(now_sec, 8, 8).await.expect("cron run");
    assert_eq!(cron.succeeded, 1, "{cron:?}");
    let adapter = KvObjStore::new(store.clone());
    let sched = adapter
      .get(&ObjKey::parse("tenant/2/certs/sched.txt").expect("key"))
      .await
      .expect("scheduled object");
    assert_eq!(sched, b"wrangler-cron");
    stop.trigger();
  });
}
