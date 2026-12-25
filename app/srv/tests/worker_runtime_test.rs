#![cfg(feature = "worker_workerd")]

use core::{
  cell::{Cell, RefCell},
  slice::from_ref,
  time::Duration,
};
use std::{
  net::{SocketAddr, TcpListener},
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{OrgId, RoleId, TimeoutCeiling};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  BucketNotificationConfig, BucketNotificationRule, BucketRegisterCtx, EVENT_OBJECT_CREATED_PUT,
  ensure_bucket_resource,
};
use anydb_pg_engine::{CreateRoleSpec, EngineCtx, SessionHandle};
use anydb_rel_sys::{OutboxEntry, ResourceRow, TriggerErrorRecord};
use anydb_spi_cron::{CronAction, CronJobMeta};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, SpiRowCodec};
use anydb_spi_tenant::{
  AuthSession, CapMask, EventInput, EventScope, SessionIdentity, TriggerCtx, sys_table_id,
};
use anydb_spi_type::{
  DatabaseId, DeadlineMs, EngineId, EngineMask, Epoch, JobId, NodeId, PrincipalId, RowCodec,
  RowScratch, SchemaId, TableId, TenantId,
};
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, FnPath, ObjHost, ObjPutOpt, TriggerEvent, TriggerOutcome,
  WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerHost, WorkerMethod, WorkerQuota, WorkerReq,
};
use anydb_srv::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, DeployReply, deploy_channel, serve_with_report_and_usage},
  },
  worker_deploy::WorkerDeployService,
  worker_host::ServerWorkerHost,
  worker_runtime::WorkerdRuntime,
};
use anydb_tenant::{ERR_LOOP_DEPTH_EXCEEDED, RuleArgs, TenantPlane};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hio::{current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_sync::Notify;
use hio_trait::AsyncReadRent;
use hlc_clock::HlcTs;

const SCRIPT_B64: &str = "ZXhwb3J0IGRlZmF1bHQgewogIGFzeW5jIGZldGNoKCkgeyByZXR1cm4gbmV3IFJlc3BvbnNlKCdvaycpOyB9LAogIGFzeW5jIHNjaGVkdWxlZChjdHJsLCBlbnYpIHsKICAgIGF3YWl0IGVudi5BU1NFVFMucHV0KCdzY2hlZC50eHQnLCAnY3Jvbi1vaycpOwogIH0sCiAgYXN5bmMgdHJpZ2dlcihldmVudCwgZW52KSB7CiAgICBhd2FpdCBlbnYuQVNTRVRTLnB1dCgnZXZ0LScgKyBldmVudC5ldmVudF9pZCArICcudHh0JywgZXZlbnQucGF5bG9hZCk7CiAgICByZXR1cm4geyBzdGF0dXM6ICdhY2snIH07CiAgfSwKfTsK";
const SUSPEND_FETCH_B64: &str = "ZXhwb3J0IGRlZmF1bHQgewogIGFzeW5jIGZldGNoKHJlcSwgZW52KSB7CiAgICBhd2FpdCBlbnYuQVNTRVRTLnB1dCgnZmV0Y2gudHh0JywgJ2ZldGNoLW9rJyk7CiAgICByZXR1cm4gbmV3IFJlc3BvbnNlKCdvaycpOwogIH0sCiAgYXN5bmMgc2NoZWR1bGVkKGN0cmwsIGVudikgewogICAgYXdhaXQgZW52LkFTU0VUUy5wdXQoJ3NjaGVkLnR4dCcsICdjcm9uLW9rJyk7CiAgfSwKICBhc3luYyB0cmlnZ2VyKGV2ZW50LCBlbnYpIHsKICAgIGF3YWl0IGVudi5BU1NFVFMucHV0KCdldnQtJyArIGV2ZW50LmV2ZW50X2lkICsgJy50eHQnLCBldmVudC5wYXlsb2FkKTsKICAgIHJldHVybiB7IHN0YXR1czogJ2FjaycgfTsKICB9LAp9Owo=";
const WRANGLER_BUNDLE: &[u8] = include_bytes!("fixtures/wrangler_verify.js");

fn b64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let triple = (u32::from(chunk[0]) << 16)
      | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
      | u32::from(*chunk.get(2).unwrap_or(&0));
    out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
    out.push(if chunk.len() > 1 {
      TABLE[((triple >> 6) & 0x3f) as usize] as char
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      TABLE[(triple & 0x3f) as usize] as char
    } else {
      '='
    });
  }
  out
}

fn wrangler_deploy_body(tenant_id: u64, cron_li: &str) -> String {
  let b64 = b64_encode(WRANGLER_BUNDLE);
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"anydb-wrangler-verify\",\
     \"entry\":\"index.js\",\"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"binding_li\":[{{\"binding\":\"OPS\",\"db_name\":\"opsdb\",\"read_only\":false}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":{cron_li},\"compat_date\":\"2026-01-01\",\"compat_flag_li\":[\"nodejs_compat\"],\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}",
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

fn deploy_body_with(tenant_id: u64, b64: &str, size: usize, cron_li: &str) -> String {
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{size},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":{cron_li},\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}"
  )
}

fn deploy_body() -> String {
  deploy_body_with(7, SCRIPT_B64, 294, "[\"* * * * *\"]")
}

fn deploy_body_no_cron(tenant_id: u64) -> String {
  deploy_body_with(tenant_id, SCRIPT_B64, 294, "[]")
}

type CapturedPut = (Vec<u8>, Vec<u8>);

#[derive(Default)]
struct CaptureSink {
  puts: Vec<CapturedPut>,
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

fn rel_table_id_from_key(key: &[u8]) -> Option<TableId> {
  let off = match key.first().copied()? {
    b's' => 2usize.checked_add(usize::from(*key.get(1)?))?,
    b't' => 1,
    _ => return None,
  };
  Some(TableId::new(u64::from_be_bytes(
    key.get(off..off + 8)?.try_into().ok()?,
  )))
}

async fn commit_sink(store: &MemKvStore, sink: CaptureSink) {
  let fences: Vec<_> = sink
    .puts
    .iter()
    .map(|(k, _)| store.shard_fence(k).expect("fence"))
    .collect();
  let mut txn = store.begin(None).await.expect("txn");
  for (key, val) in sink.puts {
    txn.put(key, val).expect("put");
  }
  txn.commit(&fences, None).await.expect("commit");
}

fn free_port() -> SocketAddr {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind")
    .local_addr()
    .expect("addr")
}
fn test_rt() -> hio::Runtime {
  hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime")
}
fn decode_outbox_row(raw: &[u8]) -> OutboxEntry {
  OutboxEntry::decode(
    &SpiRowCodec
      .decode_row(&[], raw, &[], &mut RowScratch::new())
      .expect("srow"),
  )
  .expect("OutboxEntry")
}
fn decode_trigger_error_row(raw: &[u8]) -> TriggerErrorRecord {
  TriggerErrorRecord::decode(
    &SpiRowCodec
      .decode_row(&[], raw, &[], &mut RowScratch::new())
      .expect("srow"),
  )
  .expect("TriggerErrorRecord")
}
fn now_ms_sec() -> i64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
    .unwrap_or(0)
}
async fn count_obj(obj: &MemObjStore, scope: &str) -> usize {
  obj
    .list_page(&ListPageReq {
      prefix: Box::from(scope),
      start_after: None,
      limit: 64,
    })
    .await
    .expect("list")
    .item_li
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
    .expect("begin");
  let mut scan = txn
    .scan(
      TriggerErrorRecord::TABLE,
      &RowRange::all_in_shard(ShardKey::from_u64(tenant.get()), 64),
    )
    .await
    .expect("scan");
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

async fn raw_request(addr: SocketAddr, request: &str) -> Result<String, String> {
  let mut stream = timeout(
    Duration::from_millis(500),
    TcpStream::connect(current_net_core(), addr),
  )
  .await
  .map_err(|_| String::from("connect timed out"))?
  .map_err(|e| format!("connect failed: {e}"))?;
  let (written, _) = stream.write_all(request.as_bytes().to_vec()).await;
  written.map_err(|e| format!("write failed: {e}"))?;
  let mut body = Vec::new();
  loop {
    let (res, chunk) = timeout(
      Duration::from_millis(500),
      stream.read(vec![0_u8; 16 * 1024]),
    )
    .await
    .map_err(|_| String::from("read timed out"))?;
    let cnt = res.map_err(|e| format!("read failed: {e}"))?;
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
      Ok(r) => return Ok(r),
      Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(20)).await,
      Err(err) => return Err(err),
    }
  }
}

#[test]
fn runtime_runs_cron_and_trigger_against_deployed_bundle() {
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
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
  });
}

#[test]
fn admin_http_deploy_persists_bundle_for_worker_runtime() {
  let admin_addr = free_port();
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = Rc::new(EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default()).expect("engine"));
    let worker_runtime = WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("worker runtime");
    let (deploy_tx, deploy_rx) = deploy_channel();
    let admin_state = AdminState::new(Rc::new(RefCell::new(MetricsSnapshot::default())), None, None, None)
      .with_deploy(deploy_tx)
      .with_admin_token("test-admin-token");
    let stop = Shutdown::new();
    let admin_stop = stop.clone();
    let _admin = spawn_local(async move { let _ = serve_with_report_and_usage(admin_addr, admin_state, admin_stop).await; });
    let worker_stop = stop.clone();
    let _worker = spawn_local(async move { worker_runtime.run(worker_stop, Some(deploy_rx)).await; });

    let body = deploy_body();
    let req = format!("POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin_addr}\r\nAuthorization: Bearer test-admin-token\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    let resp = probe(admin_addr, &req).await.expect("deploy response");
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n") && resp.contains("\"ok\":true") && resp.contains("\"etag\":\""), "{resp}");
    let manifest = WorkerDeployService::new(store, obj).load_current(7, "ops").await.expect("load").expect("manifest");
    assert!(!manifest.etag.is_empty());
    stop.trigger();
  });
}

#[test]
fn tenant_plane_event_dispatch_and_hop_depth_breaker() {
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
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
            input: &event
          }
        )
        .expect("stage"),
      1
    );
    assert_eq!(
      rel_table_id_from_key(&sink.puts[0].0),
      Some(sys_table_id::OUTBOX)
    );
    let entry = decode_outbox_row(&sink.puts[0].1);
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
            input: &event
          }
        )
        .expect("loop"),
      0
    );
    let rec = decode_trigger_error_row(&loop_sink.puts[0].1);
    assert_eq!((rec.code, rec.hop_depth), (ERR_LOOP_DEPTH_EXCEEDED, 2));
    assert!(rec.message.contains("LOOP_DEPTH_EXCEEDED"));
  });
}

#[test]
fn sys_tenant_create_subtree_trigger_delivers_worker() {
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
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
  });
}

#[test]
fn cross_engine_pg_to_s3_notification_loop_breaker() {
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = Rc::new(EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default()).expect("engine"));
    let runtime = WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8).expect("worker runtime");
    runtime.deploy_json(deploy_body_no_cron(2).as_bytes(), 0).await.expect("deploy");

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane.create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None).await.expect("child");
    let tenant_id = TenantId::new(child.tenant_id).expect("tid");
    let session = AuthSession { tenant_id, principal_id: PrincipalId::new(1).expect("p"), engine_id: EngineId::PG, cap_mask: CapMask::ALL, trigger_ctx: TriggerCtx::new(0), is_system: false };
    let notify_cfg = BucketNotificationConfig {
      bucket: String::from("ASSETS"),
      rule_li: vec![BucketNotificationRule { id: String::from("ops-loop"), prefix: String::new(), event_li: vec![String::from(EVENT_OBJECT_CREATED_PUT)], target_fn_path: String::from("/ops"), max_attempts: 3, base_backoff_ms: 100, max_depth: 2 }],
    };
    let mut rel_txn = plane.rel().begin(tenant_id, DatabaseId::new(1), SchemaId::new(1), ResourceRow::TABLE).await.expect("begin");
    ensure_bucket_resource(plane.rel(), &mut rel_txn, tenant_id, "default", "ASSETS", 10).await.expect("bucket");
    notify_cfg.register(plane.rel(), &mut rel_txn, &BucketRegisterCtx { caller: &session, owner: tenant_id, namespace: "default", now_ms: 10 }).await.expect("notify");
    rel_txn.commit().await.expect("commit");

    let identity = pg_identity(&engine, child.tenant_id).await;
    let mut sql = SessionHandle::new(Rc::clone(&engine), identity, true);
    sql.execute("CREATE TABLE cert_item (id INT PRIMARY KEY, domain TEXT)").await.expect("create");
    sql.execute("CREATE TRIGGER t_ops AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops')").await.expect("trig");
    sql.execute("INSERT INTO cert_item VALUES (1, 'auto.example.com')").await.expect("insert");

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
fn wrangler_artifact_admin_deploy_fetch_and_scheduled() {
  let admin_addr = free_port();
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane.create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None).await.expect("child");
    let engine = Rc::new(EngineCtx::from_backend(store, &anydb_pg_engine::AnyDbConfig::default()).expect("engine"));
    let worker_runtime = Rc::new(WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8).expect("worker runtime"));
    pg_identity(&engine, child.tenant_id).await;

    let (deploy_tx, deploy_rx) = deploy_channel();
    let admin_state = AdminState::new(Rc::new(RefCell::new(MetricsSnapshot::default())), None, None, None)
      .with_deploy(deploy_tx)
      .with_admin_token("test-admin-token");
    let stop = Shutdown::new();
    let admin_stop = stop.clone();
    let _admin = spawn_local(async move { let _ = serve_with_report_and_usage(admin_addr, admin_state, admin_stop).await; });
    let service_runtime = Rc::clone(&worker_runtime);
    let deploy_task = spawn_local(async move {
      for _ in 0..2 {
        let Ok(req) = deploy_rx.recv().await else { break; };
        let reply = match service_runtime.deploy_json(&req.body, req.now_sec).await {
          Ok(etag) => DeployReply::Ok(etag),
          Err(msg) => DeployReply::Err(msg),
        };
        let _ = req.reply.try_send(reply);
      }
    });
    for body in [wrangler_deploy_body(child.tenant_id, "[]"), wrangler_deploy_body(child.tenant_id, "[\"* * * * *\"]")] {
      let req = format!("POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin_addr}\r\nAuthorization: Bearer test-admin-token\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
      let resp = probe(admin_addr, &req).await.expect("deploy");
      assert!(resp.starts_with("HTTP/1.1 200 OK\r\n") && resp.contains("\"ok\":true"), "{resp}");
    }
    let _ = deploy_task.await;

    let res = worker_runtime.call_fetch(child.tenant_id, "anydb-wrangler-verify", WorkerReq { method: WorkerMethod::Get, url: Box::from("https://worker.test/"), header_li: Vec::new(), body: Vec::new() }).await.expect("fetch");
    assert_eq!((res.status, res.body.as_slice()), (200, b"wrangler-ok:1".as_slice()));
    let (cron, _) = worker_runtime.run_once(now_ms_sec().saturating_add(60), 8, 8).await.expect("cron");
    assert_eq!(cron.succeeded, 1);
    assert_eq!(obj.get(&ObjKey::parse(&format!("tenant/{}/certs/sched.txt", child.tenant_id)).expect("k")).await.expect("sched").data, b"wrangler-cron");
    stop.trigger();
  });
}

#[derive(Clone)]
struct FaultyKvStore {
  inner: MemKvStore,
  fail_cron_claims: Rc<Cell<u8>>,
  fail_trig_scans: Rc<Cell<u8>>,
  fail_reads: Rc<Cell<bool>>,
}
struct FaultyTxn {
  inner: <MemKvStore as KvStore>::Txn,
  fail_cron_claims: Rc<Cell<u8>>,
  fail_trig_scans: Rc<Cell<u8>>,
  fail_reads: Rc<Cell<bool>>,
  writes_cron_run: bool,
}
fn is_cron_run_key(key: &[u8]) -> bool {
  key.len() >= 18
    && key[0] == b's'
    && key[1] == 8
    && key[10..18] == sys_table_id::CRON_RUN.get().to_be_bytes()
}
fn is_outbox_key(key: &[u8]) -> bool {
  key.len() >= 18
    && key[0] == b's'
    && key[1] == 8
    && key[10..18] == sys_table_id::OUTBOX.get().to_be_bytes()
}

impl KvTxn for FaultyTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
    self.inner.get(key, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if is_outbox_key(&range.start) && self.fail_trig_scans.get() > 0 {
      self.fail_trig_scans.set(self.fail_trig_scans.get() - 1);
      return Err(KvErr::Unavailable(Box::from(
        "injected trigger queue failure",
      )));
    }
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if is_outbox_key(&range.start) && self.fail_trig_scans.get() > 0 {
      self.fail_trig_scans.set(self.fail_trig_scans.get() - 1);
      return Err(KvErr::Unavailable(Box::from(
        "injected trigger queue failure",
      )));
    }
    self.inner.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.writes_cron_run |= is_cron_run_key(&key);
    self.inner.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes_cron_run |= is_cron_run_key(&key);
    self.inner.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.writes_cron_run |= is_cron_run_key(&key);
    self.inner.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes_cron_run |= is_cron_run_key(&key);
    self.inner.delete_cond(key, cond)
  }
  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }
  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }
  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }
  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.writes_cron_run && self.fail_cron_claims.get() > 0 {
      self.fail_cron_claims.set(self.fail_cron_claims.get() - 1);
      return Err(KvErr::Unavailable(Box::from("injected cron claim failure")));
    }
    self.inner.commit(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultyKvStore {
  type Txn = FaultyTxn;
  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }
  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
    self.inner.get(key, read_ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }
  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if is_outbox_key(&range.start) && self.fail_trig_scans.get() > 0 {
      self.fail_trig_scans.set(self.fail_trig_scans.get() - 1);
      return Err(KvErr::Unavailable(Box::from(
        "injected trigger queue failure",
      )));
    }
    self.inner.scan(range, read_ts, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }
  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }
  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(FaultyTxn {
      inner: self.inner.begin(deadline).await?,
      fail_cron_claims: Rc::clone(&self.fail_cron_claims),
      fail_trig_scans: Rc::clone(&self.fail_trig_scans),
      fail_reads: Rc::clone(&self.fail_reads),
      writes_cron_run: false,
    })
  }
}

impl CdcSource for FaultyKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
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
    assert!(
      obj
        .get(&ObjKey::parse("tenant/7/certs/sched.txt").expect("k"))
        .await
        .is_err()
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

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  head_cnt: Rc<Cell<u64>>,
  park_tenant_put: Rc<Cell<bool>>,
  park_entered: Rc<Notify>,
  park_release: Rc<Notify>,
}
impl CountingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      head_cnt: Rc::new(Cell::new(0)),
      park_tenant_put: Rc::new(Cell::new(false)),
      park_entered: Rc::new(Notify::new()),
      park_release: Rc::new(Notify::new()),
    }
  }
}
impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("tenant/") && self.park_tenant_put.replace(false) {
      self.park_entered.notify_one();
      self.park_release.notified().await;
    }
    self.inner.put(key, data, cond).await
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.head_cnt.set(self.head_cnt.get() + 1);
    self.inner.head(key).await
  }
  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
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

    // Register wildcard rule via separate control plane, sync CDC, disable, re-enable.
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

    // Steady-state writes incur zero full tenant reloads even if cold reads are injected to fail.
    fail_reads.set(true);
    host
      .obj_binding("ASSETS")
      .expect("b")
      .put("k4", b"4", ObjPutOpt::default())
      .await
      .expect("steady");
    // Unwarmed tenant t2 cold refresh failure must fail loudly, not silently cache 0 rules.
    host
      .prepare_bundle(&make_bundle(t2, &[], &[("ASSETS", "b")]))
      .expect("prep t2");
    assert!(
      host
        .obj_binding("ASSETS")
        .expect("b")
        .put("a", b"x", ObjPutOpt::default())
        .await
        .is_err()
    );
    fail_reads.set(false);

    // Exact rule `s3/ASSETS/a#put` + `#delete`, zero `#` suffix, and batch delete only for actual deletes.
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

    // Atomic binding replacement and failure rollback + tenant isolation.
    host
      .prepare_bundle(&make_bundle(t1, &["DB1"], &[("ASSETS", "v2")]))
      .expect("prep v2");
    assert!(host.obj_binding("EXTRA").is_err());
    assert!(host.sql_binding("DB2").is_err());
    assert!(
      host
        .prepare_bundle(&make_bundle(t1, &["DB_NEW"], &[("ASSETS", "../escape")]))
        .is_err()
    );
    assert!(host.sql_binding("DB_NEW").is_err());
    host
      .obj_binding("ASSETS")
      .expect("v2 retained")
      .put("keep", b"1", ObjPutOpt::default())
      .await
      .expect("keep");
    assert!(
      obj
        .inner
        .get(&ObjKey::parse(&format!("tenant/{}/v2/keep", t1.get())).expect("k"))
        .await
        .is_ok()
    );
  });
}

#[test]
fn if175_runtime_idle_zero_discovery_early_wake_and_handoff() {
  test_rt().block_on(async {
    let store = MemKvStore::new().with_owner(NodeId::new(1));
    let obj = MemObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default())
        .expect("engine"),
    );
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

    // Enqueue future item (now + 30s), then enqueue an immediate earlier item and wake promptly.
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
    let mut delivered = false;
    for _ in 0..40 {
      if obj
        .get(&ObjKey::parse("tenant/7/certs/evt-802.txt").expect("k"))
        .await
        .is_ok()
      {
        delivered = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(delivered, "earlier event must wake timer immediately");

    // Handoff to NodeId(2) -> old runtime performs zero claims.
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
    wake.notify_one();
    sleep(Duration::from_millis(80)).await;
    assert!(
      obj
        .get(&ObjKey::parse("tenant/7/certs/evt-803.txt").expect("k"))
        .await
        .is_err()
    );

    stop.trigger();
    let _ = task.await;
  });
}

#[test]
fn if179_cancel_fetch_trigger_and_scheduled_restores_core_100_rounds() {
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = CountingObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store, &anydb_pg_engine::AnyDbConfig::default()).expect("engine"),
    );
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
      trace_id: 1,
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

#[test]
fn cross_engine_pg_to_s3_multi_row_loop_breaker() {
  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = MemObjStore::new();
    let engine = Rc::new(EngineCtx::from_backend(store.clone(), &anydb_pg_engine::AnyDbConfig::default()).expect("engine"));
    let runtime = WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8).expect("worker runtime");
    runtime.deploy_json(deploy_body_no_cron(2).as_bytes(), 0).await.expect("deploy");

    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane.create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None).await.expect("child");
    let tenant_id = TenantId::new(child.tenant_id).expect("tid");
    let session = AuthSession { tenant_id, principal_id: PrincipalId::new(1).expect("p"), engine_id: EngineId::PG, cap_mask: CapMask::ALL, trigger_ctx: TriggerCtx::new(0), is_system: false };
    let notify_cfg = BucketNotificationConfig {
      bucket: String::from("ASSETS"),
      rule_li: vec![BucketNotificationRule { id: String::from("ops-loop"), prefix: String::new(), event_li: vec![String::from(EVENT_OBJECT_CREATED_PUT)], target_fn_path: String::from("/ops"), max_attempts: 3, base_backoff_ms: 100, max_depth: 2 }],
    };
    let mut rel_txn = plane.rel().begin(tenant_id, DatabaseId::new(1), SchemaId::new(1), ResourceRow::TABLE).await.expect("begin");
    ensure_bucket_resource(plane.rel(), &mut rel_txn, tenant_id, "default", "ASSETS", 10).await.expect("bucket");
    notify_cfg.register(plane.rel(), &mut rel_txn, &BucketRegisterCtx { caller: &session, owner: tenant_id, namespace: "default", now_ms: 10 }).await.expect("notify");
    rel_txn.commit().await.expect("commit");

    let identity = pg_identity(&engine, child.tenant_id).await;
    let mut sql = SessionHandle::new(Rc::clone(&engine), identity, true);
    sql.execute("CREATE TABLE cert_item (id INT PRIMARY KEY, domain TEXT)").await.expect("create");
    sql.execute("CREATE TRIGGER t_ops AFTER INSERT ON cert_item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops')").await.expect("trig");
    sql.execute("INSERT INTO cert_item VALUES (1, 'a.example.com'), (2, 'b.example.com')").await.expect("insert");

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
fn if179_retiring_cancelled_waiter_busy_contention_and_rebuild_state_machine() {
  use core::{
    pin::pin,
    task::{Context, Poll, Waker},
  };

  test_rt().block_on(async {
    let store = MemKvStore::new();
    let obj = CountingObjStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store, &anydb_pg_engine::AnyDbConfig::default()).expect("engine"),
    );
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

    // 1. Park host op inside call_fetch #1 and cancel it -> CoreSlot enters Retiring with active_cnt == 1.
    obj.park_tenant_put.set(true);
    let _ = hio::select(
      runtime.call_fetch(7, "ops", req()),
      obj.park_entered.notified(),
    )
    .await;
    assert_eq!(runtime.core_diag(), (1, 1));

    // 2. Start call_fetch #2 while CoreSlot is Retiring; it enters wait_idle() (CoreSlot::Busy)
    //    and is then cancelled -> RetiringSlotGuard must restore CoreSlot::Retiring.
    {
      let mut fut2 = pin!(runtime.call_fetch(7, "ops", req()));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut2.as_mut().poll(&mut cx), Poll::Pending));
      // While fut2 holds CoreSlot::Busy waiting on gate.wait_idle(), concurrent call_fetch #3 fails cleanly.
      let busy_err = runtime
        .call_fetch(7, "ops", req())
        .await
        .expect_err("busy slot must reject concurrent borrower");
      assert!(busy_err.contains("worker core unavailable"), "{busy_err}");
    }
    assert_eq!(runtime.core_diag(), (1, 1));

    // 3. Release host op and await call_fetch #4 -> drains old core, builds fresh core (build_cnt == 2),
    //    peak_live_core_cnt <= 1, and pending active_cnt returns to 0.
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
  });
}

#[test]
fn if179_build_core_failure_resets_slot_to_empty_and_recovers() {
  use core::{
    pin::pin,
    task::{Context, Poll, Waker},
  };

  const HANG_SCRIPT: &[u8] = b"export default {\n  async fetch(req, env) {\n    if (new URL(req.url).pathname === '/hang') {\n      await new Promise((r) => setTimeout(r, 5000));\n    }\n    await env.ASSETS.put('fetch.txt', 'fetch-ok');\n    return new Response('ok');\n  },\n};\n";

  let req = |path: &str| WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from(format!("https://worker.test{path}")),
    header_li: Vec::new(),
    body: Vec::new(),
  };

  let rt = test_rt();
  let obj = CountingObjStore::new();
  let runtime = rt.block_on(async {
    let store = MemKvStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store, &anydb_pg_engine::AnyDbConfig::default()).expect("engine"),
    );
    let runtime = WorkerdRuntime::new(engine, obj.clone(), 64 * 1024 * 1024, 8).expect("rt");
    let hang_b64 = b64_encode(HANG_SCRIPT);
    runtime
      .deploy_json(
        deploy_body_with(7, &hang_b64, HANG_SCRIPT.len(), "[]").as_bytes(),
        0,
      )
      .await
      .expect("deploy");

    // 1. Retiring branch: park host op, cancel call_fetch, then finish host op so Retiring has active_cnt == 0.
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
  });

  // Outside `rt.block_on`, `HioFetchHost::new` fails because no hio driver is active.
  // Retiring -> wait_idle() (immediately Ready) -> drop old core -> build_core() fails -> must reset Busy to Empty.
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

  // Second attempt while still failing must hit build_core again (Empty), NOT "worker core unavailable" (Busy).
  let err2 = poll_outside_rt("/").expect_err("slot must be Empty, not stuck in Busy");
  assert!(
    err2.contains("HioFetchHost requires active hio runtime"),
    "{err2}"
  );
  assert_eq!(runtime.core_diag(), (1, 0));

  // Recover hio runtime: next call rebuilds the core and succeeds, then enters Empty via /hang cancellation.
  rt.block_on(async {
    let res = runtime
      .call_fetch(7, "ops", req("/"))
      .await
      .expect("recovery after Retiring build_core failure");
    assert_eq!((res.status, res.body.as_slice()), (200, b"ok".as_slice()));
    assert_eq!(runtime.core_diag(), (2, 0));

    // 2. Empty branch: suspend in JS timer with active_cnt == 0 and drop future -> CoreSlot::Empty.
    {
      let mut hang_fut = pin!(runtime.call_fetch(7, "ops", req("/hang")));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(hang_fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert_eq!(runtime.core_diag(), (2, 0));
  });

  // Outside `rt.block_on`: Empty -> build_core() fails twice without getting stuck in Busy.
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

  // Recover hio runtime: next call rebuilds the core and executes normally.
  rt.block_on(async {
    let res = runtime
      .call_fetch(7, "ops", req("/"))
      .await
      .expect("recovery after Empty build_core failure");
    assert_eq!((res.status, res.body.as_slice()), (200, b"ok".as_slice()));
    assert_eq!(runtime.core_diag(), (3, 0));
    assert!(runtime.peak_live_core_cnt() <= 1);
  });
}
