#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
pub(super) mod client;

#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use core::time::Duration;
#[cfg(not(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
)))]
use std::fs;
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream},
  thread::Builder as ThreadBuilder,
};
#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use std::{
  thread::sleep as std_sleep,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use anydb_cron_sched::KvCronStore;
#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use anydb_spi_cron::{CronAction, CronEngineKind, CronErr, CronJobMeta, CronRunStatus, CronStore};
#[cfg(feature = "worker_workerd")]
use anydb_spi_kv::{KvStore, KvTxn};
#[cfg(feature = "worker_workerd")]
use anydb_spi_obj::{ObjKey, ObjStore};
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use anydb_spi_type::EngineId;
#[cfg(feature = "worker_workerd")]
use anydb_spi_type::TenantId;
#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use anydb_spi_type::{JobId, TenantId as CronTenantId};
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use anydb_srv::role::{NodeRole, ResolvedRoles};
#[cfg(feature = "worker_workerd")]
use anydb_srv::server::run_generic_topology_until_unpinned;
#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use anydb_srv::server::run_topology_until_unpinned;
#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use anydb_worker_trigger::TriggerErr;
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use anydb_worker_trigger::{KvTriggerOutbox, TriggerOutbox};
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use hio_chan::mpmc;

#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use self::client::Client;
#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use crate::common::startup_error;
use crate::common::{
  TestResult, http_req, join_thread, start_storage_node, test_ctx, unique_dir,
  with_isolated_test_env,
};
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use crate::common::{free_tcp_port, node_cfg, wait_healthz};
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use crate::common::{test_err, test_some};

#[cfg(feature = "worker_workerd")]
pub(super) fn deploy_worker_http(admin: SocketAddr, body: &str, tok: &str) -> TestResult<String> {
  let req = format!(
    "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
    body.len()
  );
  let resp = test_ctx(http_req(admin, &req), "deploy http")?;
  assert!(
    resp.starts_with("HTTP/1.1 200 OK") && resp.contains("\"ok\":true"),
    "{resp}"
  );
  Ok(resp)
}

#[cfg(feature = "worker_workerd")]
pub(super) fn b64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let first = u32::from(chunk[0]);
    let second = match chunk.get(1) {
      Some(byte) => u32::from(*byte),
      None => 0,
    };
    let third = match chunk.get(2) {
      Some(byte) => u32::from(*byte),
      None => 0,
    };
    let triple = (first << 16) | (second << 8) | third;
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

#[cfg(feature = "worker_workerd")]
fn worker_bundle_json(tenant_id: u64, cron_li: &str) -> String {
  const JS_CODE: &[u8] = b"export default {\n  async scheduled(ctrl, env) {\n    await env.ASSETS.put('sched.txt', 'cron-ok');\n  },\n  async trigger(event, env) {\n    await env.ASSETS.put('pure.txt', 'worker-ok:' + event.payload);\n    return { status: 'ack' };\n  },\n};\n";
  let js_b64 = b64_encode(JS_CODE);
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":{cron_li},\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{js_b64}\"}}]}}",
    JS_CODE.len()
  )
}

#[cfg(feature = "worker_workerd")]
fn extract_deploy_etag(resp: &str) -> TestResult<&str> {
  let Some(start) = resp.find("\"etag\":\"") else {
    return Err(test_err(
      "deploy etag",
      "deploy response must carry an etag field",
    ));
  };
  let rest = &resp[start + 8..];
  let Some(end) = rest.find('"') else {
    return Err(test_err("deploy etag", "deploy etag must be terminated"));
  };
  let etag = &rest[..end];
  assert!(!etag.is_empty(), "deploy etag must not be empty: {resp}");
  Ok(etag)
}

#[cfg(feature = "worker_workerd")]
fn worker_version_bundle_json(tenant_id: u64, tag: &str) -> String {
  let js = format!(
    "export default {{\n  async trigger(event, env) {{\n    await env.ASSETS.put('pure-{tag}.txt', 'worker-{tag}:' + event.payload);\n    return {{ status: 'ack' }};\n  }},\n}};\n"
  );
  let js_b64 = b64_encode(js.as_bytes());
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{js_b64}\"}}]}}",
    js.len()
  )
}

#[test]
fn if123_disabled_worker_exposes_zero_deploy_channel() -> TestResult {
  with_isolated_test_env(
    "assembly::if123_disabled_worker_exposes_zero_deploy_channel",
    || -> TestResult {
      let dir = unique_dir("disabled_worker")?;
      let (_kv_addr, _obj_addr, admin, st_stop, st_h, tok) = start_storage_node(&dir)?;
      let body = "{}";
      let req = format!(
        "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
      );
      let resp = test_ctx(http_req(admin, &req), "deploy disabled")?;
      assert!(resp.starts_with("HTTP/1.1 503"), "{resp}");
      assert!(resp.contains("worker feature disabled"), "{resp}");
      drop(st_stop);
      join_thread(st_h, "join storage")??;
      let _ = fs::remove_dir_all(&dir);
      Ok(())
    },
  )
}

#[cfg(all(feature = "role-sql", feature = "role-cron"))]
fn is_transient_lock_err(msg: &str) -> bool {
  msg.contains("key locked") || msg.contains("transaction conflict")
}

#[cfg(all(feature = "role-sql", feature = "role-cron"))]
#[test]
fn if122_sql_plus_cron_without_workerd_claims_enqueues_and_rejects_unexecutable_action()
-> TestResult {
  let storage_dir = unique_dir("if122_store")?;
  let (kv_addr, _obj_addr, _admin, st_stop, st_h, _tok) = start_storage_node(&storage_dir)?;

  let seed_dir = unique_dir("if122_seed")?;
  let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::Cron])?;
  cli_cfg.engine.shared.node_id = Some(98);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.node.peer_listen = None;
  cli_cfg.node.kv_peer_li = vec![kv_addr];
  let cli_roles = ResolvedRoles {
    cron: true,
    ..ResolvedRoles::default()
  };

  let job_ok = test_some(JobId::new(101), "job ok")?;
  let job_bad = test_some(JobId::new(102), "job bad")?;
  let job_idle = test_some(JobId::new(103), "job idle")?;

  // 1. SQL + Cron node (no worker role) claims due WorkerFn once, writes outbox, and marks EngineCmd Failed.
  let mut client = Client::new("rt seed")?;
  let kv = client.kv(&cli_cfg, cli_roles, 98, None)?;
  let cron_store = KvCronStore::new(kv);
  let now_sec = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_secs() as i64);
  client
    .rt
    .block_on(Box::pin(cron_store.upsert_job(CronJobMeta {
      job_id: job_ok,
      tenant_id: CronTenantId::ROOT,
      username: Box::from(""),
      name: Box::from("if122-sql-cron-ok"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::WorkerFn {
        target: Box::from("ops/__scheduled"),
        payload: b"if122-sql-payload".to_vec(),
      },
      enabled: true,
      next_fire_sec: now_sec.saturating_sub(60),
    })))?;
  client
    .rt
    .block_on(Box::pin(cron_store.upsert_job(CronJobMeta {
      job_id: job_bad,
      tenant_id: CronTenantId::ROOT,
      username: Box::from(""),
      name: Box::from("if122-sql-cron-bad"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::EngineCmd {
        engine: CronEngineKind::Pg,
        db_name: Box::from("postgres"),
        cmd: Box::from("SELECT 1"),
      },
      enabled: true,
      next_fire_sec: now_sec.saturating_sub(60),
    })))?;
  client.drain(cron_store)?;

  let sql_dir = unique_dir("if122_sql_cron")?;
  let pg_port = free_tcp_port()?;
  let pg_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), pg_port);
  let mut sql_cfg = node_cfg(&sql_dir, vec![NodeRole::Sql, NodeRole::Cron])?;
  sql_cfg.engine.shared.node_id = Some(95);
  sql_cfg.engine.shared.data_dir = None;
  sql_cfg.engine.shared.worker_core_cnt = 2;
  sql_cfg.node.peer_listen = None;
  sql_cfg.node.kv_peer_li = vec![kv_addr];
  if let Some(pg) = sql_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = true;
    pg.plain_listen = pg_listen;
  }
  let sql_admin = sql_cfg.admin_listen;
  let (sql_stop, sql_rx) = mpmc::null_async();
  let sql_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_topology_until_unpinned(sql_cfg, sql_rx))?;
  let (sql_stop, sql_h) = wait_healthz(sql_admin, (sql_stop, sql_h))?;
  if let Err(err) = TcpStream::connect(pg_listen) {
    let cause = startup_error((sql_stop, sql_h), err.into());
    return Err(test_err(
      "PG listener",
      format!("{pg_listen} unavailable: {cause}"),
    ));
  }

  let mut client = Client::new("rt sample")?;
  let kv = client.kv(&cli_cfg, cli_roles, 98, None)?;
  let cron_store = KvCronStore::new(kv.clone());
  let outbox = KvTriggerOutbox::new(kv);
  let mut done = false;
  for _ in 0..80 {
    let ok_runs = match client.rt.block_on(Box::pin(cron_store.list_run(
      CronTenantId::ROOT,
      job_ok,
      None,
      10,
    ))) {
      Ok(r) => r,
      Err(CronErr::KeyLocked) => continue,
      Err(CronErr::Store(m)) if is_transient_lock_err(&m) => continue,
      Err(e) => return Err(test_err("list_run ok err", e)),
    };
    let bad_runs = match client.rt.block_on(Box::pin(cron_store.list_run(
      CronTenantId::ROOT,
      job_bad,
      None,
      10,
    ))) {
      Ok(r) => r,
      Err(CronErr::KeyLocked) => continue,
      Err(CronErr::Store(m)) if is_transient_lock_err(&m) => continue,
      Err(e) => return Err(test_err("list_run bad err", e)),
    };
    let out_items = match client
      .rt
      .block_on(Box::pin(outbox.poll_ready(u64::MAX, 10)))
    {
      Ok(it) => it,
      Err(TriggerErr::Store(m)) if is_transient_lock_err(&m) => continue,
      Err(e) => return Err(test_err("poll_ready err", e)),
    };
    let out_matched = out_items
      .iter()
      .any(|it| it.event.payload == b"if122-sql-payload");
    if ok_runs.iter().any(|r| r.status == CronRunStatus::Succeeded)
      && bad_runs.iter().any(|r| r.status == CronRunStatus::Failed)
      && out_matched
    {
      done = true;
      break;
    }
    if !out_matched {
      outbox.refresh_tenants();
    }
    client
      .rt
      .block_on(Box::pin(hio_exec::sleep(Duration::from_millis(50))));
  }
  assert!(
    done,
    "sql+cron node must claim WorkerFn once into outbox and mark unexecutable EngineCmd failed"
  );
  client.drain((outbox, cron_store))?;

  drop(sql_stop);
  join_thread(sql_h, "join sql")??;

  // Verify exact single run & single outbox delivery after background node drained.
  let mut client = Client::new("rt verify")?;
  let kv = client.kv(&cli_cfg, cli_roles, 98, None)?;
  let cron_store = KvCronStore::new(kv.clone());
  let ok_runs = client.rt.block_on(Box::pin(cron_store.list_run(
    CronTenantId::ROOT,
    job_ok,
    None,
    10,
  )))?;
  assert_eq!(
    ok_runs.len(),
    1,
    "expected exactly 1 run for due job: {ok_runs:?}"
  );
  assert_eq!(ok_runs[0].status, CronRunStatus::Succeeded);

  let bad_runs = client.rt.block_on(Box::pin(cron_store.list_run(
    CronTenantId::ROOT,
    job_bad,
    None,
    10,
  )))?;
  assert_eq!(
    bad_runs.len(),
    1,
    "expected 1 run for bad job: {bad_runs:?}"
  );
  assert_eq!(bad_runs[0].status, CronRunStatus::Failed);

  let items = client
    .rt
    .block_on(Box::pin(KvTriggerOutbox::new(kv).poll_ready(u64::MAX, 10)))?;
  let matched: Vec<_> = items
    .iter()
    .filter(|it| it.event.payload == b"if122-sql-payload")
    .collect();
  assert_eq!(
    matched.len(),
    1,
    "expected exactly 1 outbox item: {matched:?}"
  );
  assert_eq!(matched[0].event.source_path.as_ref(), "cron/schedule");

  // 2. SQL without Cron role must perform 0 cron polls.
  let now_sec = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_secs() as i64);
  client
    .rt
    .block_on(Box::pin(cron_store.upsert_job(CronJobMeta {
      job_id: job_idle,
      tenant_id: CronTenantId::ROOT,
      username: Box::from(""),
      name: Box::from("if122-sql-no-cron"),
      expr: Box::from("* * * * *"),
      tz_offset_sec: 0,
      action: CronAction::WorkerFn {
        target: Box::from("ops/__scheduled"),
        payload: b"idle".to_vec(),
      },
      enabled: true,
      next_fire_sec: now_sec.saturating_sub(60),
    })))?;
  client.drain(cron_store)?;

  let nocron_dir = unique_dir("if122_sql_nocron")?;
  let nocron_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
  let mut nocron_cfg = node_cfg(&nocron_dir, vec![NodeRole::Sql])?;
  nocron_cfg.engine.shared.node_id = Some(94);
  nocron_cfg.engine.shared.data_dir = None;
  nocron_cfg.node.peer_listen = None;
  nocron_cfg.node.kv_peer_li = vec![kv_addr];
  if let Some(pg) = nocron_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = true;
    pg.plain_listen = nocron_pg;
  }
  let nocron_admin = nocron_cfg.admin_listen;
  let (nc_stop, nc_rx) = mpmc::null_async();
  let nc_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_topology_until_unpinned(nocron_cfg, nc_rx))?;
  let (nc_stop, nc_h) = wait_healthz(nocron_admin, (nc_stop, nc_h))?;
  std_sleep(Duration::from_millis(500));
  drop(nc_stop);
  join_thread(nc_h, "join sql nocron")??;

  let mut client = Client::new("rt verify nocron")?;
  let kv = client.kv(&cli_cfg, cli_roles, 98, None)?;
  let runs = client.rt.block_on(Box::pin(KvCronStore::new(kv).list_run(
    CronTenantId::ROOT,
    job_idle,
    None,
    10,
  )))?;
  assert!(
    runs.is_empty(),
    "sql without cron role must not poll cron jobs: {runs:?}"
  );
  client.drain(())?;

  drop(st_stop);
  join_thread(st_h, "join storage")??;
  for d in [storage_dir, seed_dir, sql_dir, nocron_dir] {
    let _ = fs::remove_dir_all(&d);
  }
  Ok(())
}

#[cfg(feature = "worker_workerd")]
#[test]
fn if123_pure_worker_without_sql_deploys_executes_and_drains() -> TestResult {
  with_isolated_test_env(
    "assembly::if123_pure_worker_without_sql_deploys_executes_and_drains",
    || -> TestResult {
      use std::io::ErrorKind;

      use anydb_spi_worker::{FnPath, TriggerEvent};
      use anydb_worker_trigger::OutboxItem;
      use hlc_clock::HlcTs;

      let storage_dir = unique_dir("if123_pure_store")?;
      let (kv_addr, obj_addr, _admin, st_stop, st_h, tok) = start_storage_node(&storage_dir)?;

      let w_dir = unique_dir("if123_pure_worker")?;
      let unused_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
      let mut w_cfg = node_cfg(&w_dir, vec![NodeRole::Worker])?;
      w_cfg.engine.shared.node_id = Some(92);
      w_cfg.engine.shared.data_dir = None;
      w_cfg.node.peer_listen = None;
      w_cfg.node.kv_peer_li = vec![kv_addr];
      w_cfg.node.obj_peer_li = vec![obj_addr];
      let w_admin = w_cfg.admin_listen;
      let (w_stop, w_rx) = mpmc::null_async();
      let w_h = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || run_generic_topology_until_unpinned(w_cfg, w_rx))?;
      let (w_stop, w_h) = wait_healthz(w_admin, (w_stop, w_h))?;
      let err = match TcpStream::connect(unused_pg) {
        Ok(_) => {
          return Err(test_err("pure worker node", "must open 0 PG listeners"));
        }
        Err(err) => err,
      };
      assert_eq!(err.kind(), ErrorKind::ConnectionRefused);

      let deploy_v1 = deploy_worker_http(w_admin, &worker_version_bundle_json(7, "v1"), &tok)?;
      let etag1 = extract_deploy_etag(&deploy_v1)?.to_owned();
      let deploy_v2 = deploy_worker_http(w_admin, &worker_version_bundle_json(7, "v2"), &tok)?;
      let etag2 = extract_deploy_etag(&deploy_v2)?.to_owned();
      assert_ne!(etag1, etag2, "each deploy must mint a distinct etag");

      let seed_dir = unique_dir("if123_pure_seed")?;
      let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3])?;
      cli_cfg.engine.shared.node_id = Some(91);
      cli_cfg.engine.shared.data_dir = None;
      cli_cfg.node.peer_listen = None;
      cli_cfg.node.kv_peer_li = vec![kv_addr];
      cli_cfg.node.obj_peer_li = vec![obj_addr];
      cli_cfg.node.s3_listen = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        free_tcp_port()?,
      ));
      let cli_roles = ResolvedRoles {
        s3: true,
        ..ResolvedRoles::default()
      };

      let mut client = Client::new("rt trigger")?;
      let obj = client.obj(&cli_cfg, cli_roles)?;
      let kv = client.kv(&cli_cfg, cli_roles, 91, Some(obj.clone()))?;
      let t7 = test_some(TenantId::new(7), "tenant")?;
      let mut txn = test_ctx(client.rt.block_on(Box::pin(kv.begin(None))), "txn")?;
      let outbox = KvTriggerOutbox::new(kv.clone());
      let specs = [
        (77_u64, b"r1".as_slice(), Some(etag1.as_str())),
        (78, b"r2".as_slice(), None),
      ];
      for (event_id, payload, version) in specs {
        outbox.enqueue_in_txn(
          &mut txn,
          &OutboxItem {
            event: TriggerEvent {
              event_id,
              source: EngineId::WORKER,
              origin_tenant_id: t7,
              runner_tenant_id: t7,
              trace_id: event_id,
              hop_depth: 0,
              truncated: false,
              locator: None,
              source_path: Box::from("manual/if123"),
              event_kind: Box::from("test"),
              ts: HlcTs::new(1_000, 0),
              attempt: 1,
              payload: payload.to_vec(),
            },
            tenant_id: t7,
            target_path: FnPath::parse_single(t7, "ops", version)?,
            is_alert_rule: false,
            next_attempt_ms: 1_000,
            max_attempts: 3,
            base_backoff_ms: 100,
          },
        )?;
      }
      let mut probe = vec![b's', 8];
      probe.extend_from_slice(&7_u64.to_be_bytes());
      let fence = client
        .rt
        .block_on(Box::pin(async { kv.shard_fence(&probe) }))?;
      client.rt.block_on(Box::pin(txn.commit(&[fence], None)))?;

      let key_v1 = test_ctx(ObjKey::parse("tenant/7/certs/pure-v1.txt"), "key v1")?;
      let key_v2 = test_ctx(ObjKey::parse("tenant/7/certs/pure-v2.txt"), "key v2")?;
      let mut executed = false;
      for _ in 0..80 {
        let got_v1 = client.rt.block_on(Box::pin(obj.get(&key_v1)));
        let got_v2 = client.rt.block_on(Box::pin(obj.get(&key_v2)));
        let pending = client
          .rt
          .block_on(Box::pin(outbox.poll_ready(u64::MAX, 10)));
        let ok_v1 = matches!(got_v1, Ok(d) if d.data == b"worker-v1:r1");
        let ok_v2 = matches!(got_v2, Ok(d) if d.data == b"worker-v2:r2");
        if ok_v1 && ok_v2 && matches!(pending, Ok(ref it) if it.is_empty()) {
          executed = true;
          break;
        }
        outbox.refresh_tenants();
        client
          .rt
          .block_on(Box::pin(hio_exec::sleep(Duration::from_millis(50))));
      }
      assert!(
        executed,
        "pure role-worker must run pinned v1 and current v2 bundles and ack both requests"
      );
      let pending = client
        .rt
        .block_on(Box::pin(outbox.poll_ready(u64::MAX, 10)))?;
      assert!(
        pending.is_empty(),
        "no unfinished trigger requests before shutdown: {pending:?}"
      );
      let metrics = http_req(
        w_admin,
        &format!("GET /metrics HTTP/1.1\r\nHost: {w_admin}\r\nConnection: close\r\n\r\n"),
      )?;
      assert!(metrics.starts_with("HTTP/1.1 200"), "{metrics}");
      assert!(
        metrics.contains("anydb_conn{state=\"active\"} 0")
          && metrics.contains("anydb_conn{state=\"idle\"} 0"),
        "every connection gauge must read zero before shutdown:\n{metrics}"
      );

      drop(w_stop);
      join_thread(w_h, "join worker")??;
      let deploy_req = format!(
        "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: 2\r\nConnection: close\r\n\r\n{{}}"
      );
      for req in [
        "GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".to_owned(),
        deploy_req,
      ] {
        let err = match http_req(w_admin, &req) {
          Ok(_) => {
            return Err(test_err("admin listener", "must stop after shutdown"));
          }
          Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::ConnectionRefused);
      }
      let pending = client
        .rt
        .block_on(Box::pin(outbox.poll_ready(u64::MAX, 10)))?;
      assert!(
        pending.is_empty(),
        "no unfinished trigger requests after shutdown: {pending:?}"
      );
      client.drain((outbox, kv, obj))?;

      drop(st_stop);
      join_thread(st_h, "join storage")??;
      for d in [storage_dir, w_dir, seed_dir] {
        let _ = fs::remove_dir_all(&d);
      }
      Ok(())
    },
  )
}

#[cfg(all(
  feature = "worker_workerd",
  feature = "role-sql",
  feature = "role-cron"
))]
#[test]
fn if122_if123_sql_cron_worker_colocated_deploys_and_runs_scheduled() -> TestResult {
  with_isolated_test_env(
    "assembly::if122_if123_sql_cron_worker_colocated_deploys_and_runs_scheduled",
    || -> TestResult {
      let storage_dir = unique_dir("if122_coloc_store")?;
      let (kv_addr, obj_addr, _admin, st_stop, st_h, tok) = start_storage_node(&storage_dir)?;

      let sql_dir = unique_dir("if122_coloc_sql")?;
      let pg_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
      let mut cfg = node_cfg(
        &sql_dir,
        vec![NodeRole::Sql, NodeRole::Cron, NodeRole::Worker],
      )?;
      cfg.engine.shared.node_id = Some(90);
      cfg.engine.shared.data_dir = None;
      cfg.engine.shared.worker_core_cnt = 2;
      cfg.node.peer_listen = None;
      cfg.node.kv_peer_li = vec![kv_addr];
      cfg.node.obj_peer_li = vec![obj_addr];
      if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
        pg.enabled = true;
        pg.plain_listen = pg_listen;
      }
      let admin = cfg.admin_listen;
      let (stop_tx, stop_rx) = mpmc::null_async();
      let h = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || run_topology_until_unpinned(cfg, stop_rx))?;
      let (stop_tx, h) = wait_healthz(admin, (stop_tx, h))?;
      if let Err(err) = TcpStream::connect(pg_listen) {
        let cause = startup_error((stop_tx, h), err.into());
        return Err(test_err(
          "PG listener",
          format!("{pg_listen} unavailable: {cause}"),
        ));
      }

      deploy_worker_http(admin, &worker_bundle_json(7, "[]"), &tok)?;

      let seed_dir = unique_dir("if122_coloc_chk")?;
      let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3])?;
      cli_cfg.engine.shared.node_id = Some(89);
      cli_cfg.engine.shared.data_dir = None;
      cli_cfg.node.peer_listen = None;
      cli_cfg.node.kv_peer_li = vec![kv_addr];
      cli_cfg.node.obj_peer_li = vec![obj_addr];
      cli_cfg.node.s3_listen = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        free_tcp_port()?,
      ));
      let cli_roles = ResolvedRoles {
        s3: true,
        ..ResolvedRoles::default()
      };
      let job_coloc = test_some(JobId::new(201), "job coloc")?;
      let tid7 = test_some(CronTenantId::new(7), "tenant")?;

      let mut client = Client::new("rt check")?;
      let obj = client.obj(&cli_cfg, cli_roles)?;
      let kv = client.kv(&cli_cfg, cli_roles, 89, Some(obj.clone()))?;
      let cron_store = KvCronStore::new(kv);
      let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
      client
        .rt
        .block_on(Box::pin(cron_store.upsert_job(CronJobMeta {
          job_id: job_coloc,
          tenant_id: tid7,
          username: Box::from(""),
          name: Box::from("if122-coloc-job"),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::WorkerFn {
            target: Box::from("ops/__scheduled"),
            payload: Vec::new(),
          },
          enabled: true,
          next_fire_sec: now_sec.saturating_sub(60),
        })))?;

      let key = test_ctx(ObjKey::parse("tenant/7/certs/sched.txt"), "sched key")?;
      let mut ran = false;
      let mut runs = Vec::new();
      for _ in 0..80 {
        if !ran {
          ran = matches!(client.rt.block_on(Box::pin(obj.get(&key))), Ok(data) if data.data == b"cron-ok");
        }
        if ran {
          // The handler writes the object before the scheduler commits the final run status.
          runs = client
            .rt
            .block_on(Box::pin(cron_store.list_run(tid7, job_coloc, None, 10)))?;
          assert_eq!(
            runs.len(),
            1,
            "expected exactly 1 run on multi-core colocated node: {runs:?}"
          );
          if runs[0].status != CronRunStatus::Running {
            break;
          }
        }
        client
          .rt
          .block_on(Box::pin(hio_exec::sleep(Duration::from_millis(50))));
      }
      assert!(
        ran,
        "colocated sql+cron+worker must execute scheduled handler"
      );
      assert_eq!(runs[0].status, CronRunStatus::Succeeded);
      client.drain((cron_store, obj))?;

      drop(stop_tx);
      join_thread(h, "join coloc node")??;
      drop(st_stop);
      join_thread(st_h, "join storage")??;
      for d in [storage_dir, sql_dir, seed_dir] {
        let _ = fs::remove_dir_all(&d);
      }
      Ok(())
    },
  )
}
