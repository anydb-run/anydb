#[cfg(all(
  feature = "role-sql",
  feature = "role-cron",
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-consensus"
))]
use core::time::Duration;
#[cfg(not(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
)))]
use std::fs;
#[cfg(feature = "worker_workerd")]
use std::net::SocketAddr;
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream},
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use anydb_cron_sched::KvCronStore;
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use anydb_net::Shutdown;
#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronRunStatus, CronStore};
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
#[cfg(feature = "worker_workerd")]
use anydb_srv::server::run_generic_topology_until_unpinned;
#[cfg(all(feature = "role-sql", feature = "role-cron"))]
use anydb_srv::server::run_topology_until_unpinned;
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use anydb_srv::{
  role::{NodeRole, ResolvedRoles},
  server::node_kv::boot_node_kv,
};
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use anydb_worker_trigger::{KvTriggerOutbox, TriggerErr, TriggerOutbox};
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use hio_chan::mpmc;

use crate::common::{admin_token, http_req, start_storage_node, unique_dir, with_admin_token_env};
#[cfg(any(
  feature = "worker_workerd",
  all(feature = "role-sql", feature = "role-cron")
))]
use crate::common::{free_tcp_port, node_cfg, wait_healthz};

#[cfg(feature = "worker_workerd")]
fn deploy_worker_http(admin: SocketAddr, body: &str) -> String {
  let tok = admin_token();
  let req = format!(
    "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
    body.len()
  );
  let resp = http_req(admin, &req).expect("deploy http");
  assert!(
    resp.starts_with("HTTP/1.1 200 OK") && resp.contains("\"ok\":true"),
    "{resp}"
  );
  resp
}

#[cfg(feature = "worker_workerd")]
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

#[test]
fn if123_disabled_worker_exposes_zero_deploy_channel() {
  with_admin_token_env(
    "assembly::if123_disabled_worker_exposes_zero_deploy_channel",
    || {
      let dir = unique_dir("disabled_worker");
      let (_kv_addr, _obj_addr, admin, st_stop, st_h) = start_storage_node(&dir);
      let body = "{}";
      let tok = admin_token();
      let req = format!(
        "POST /api/v1/worker/deploy HTTP/1.1\r\nHost: {admin}\r\nAuthorization: Bearer {tok}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
      );
      let resp = http_req(admin, &req).expect("deploy disabled");
      assert!(resp.starts_with("HTTP/1.1 503"), "{resp}");
      assert!(resp.contains("worker feature disabled"), "{resp}");
      drop(st_stop);
      st_h.join().unwrap().unwrap();
      let _ = fs::remove_dir_all(&dir);
    },
  );
}

#[cfg(all(feature = "role-sql", feature = "role-cron"))]
fn is_transient_lock_err(msg: &str) -> bool {
  msg.contains("key locked") || msg.contains("transaction conflict")
}

#[cfg(all(feature = "role-sql", feature = "role-cron"))]
#[test]
fn if122_sql_plus_cron_without_workerd_claims_enqueues_and_rejects_unexecutable_action() {
  let storage_dir = unique_dir("if122_store");
  let (kv_addr, _obj_addr, _admin, st_stop, st_h) = start_storage_node(&storage_dir);

  let seed_dir = unique_dir("if122_seed");
  let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::Cron]);
  cli_cfg.engine.node_id = Some(98);
  cli_cfg.engine.data_dir = None;
  cli_cfg.node.peer_listen = None;
  cli_cfg.node.kv_peer_li = vec![kv_addr];
  let cli_roles = ResolvedRoles {
    cron: true,
    ..ResolvedRoles::default()
  };

  let job_ok = JobId::new(101).unwrap();
  let job_bad = JobId::new(102).unwrap();
  let job_idle = JobId::new(103).unwrap();

  // 1. SQL + Cron node (no worker role) claims due WorkerFn once, writes outbox, and marks DbCmd Failed.
  hio::Runtime::new().expect("rt seed").block_on(async {
    let stop = Shutdown::new();
    let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 98, 0, None, &stop)
      .await
      .expect("kv");
    let kv = kv_opt.expect("kv");
    let cron_store = KvCronStore::new(kv);
    let now_sec = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_secs() as i64;
    cron_store
      .upsert_job(CronJobMeta {
        job_id: job_ok,
        tenant_id: CronTenantId::ROOT,
        name: Box::from("if122-sql-cron-ok"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::WorkerFn {
          target: Box::from("ops/__scheduled"),
          payload: b"if122-sql-payload".to_vec(),
        },
        enabled: true,
        next_fire_sec: now_sec.saturating_sub(60),
      })
      .await
      .expect("upsert ok job");
    cron_store
      .upsert_job(CronJobMeta {
        job_id: job_bad,
        tenant_id: CronTenantId::ROOT,
        name: Box::from("if122-sql-cron-bad"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::DbCmd {
          db_name: Box::from("postgres"),
          cmd: Box::from("SELECT 1"),
        },
        enabled: true,
        next_fire_sec: now_sec.saturating_sub(60),
      })
      .await
      .expect("upsert bad job");
    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
  });

  let sql_dir = unique_dir("if122_sql_cron");
  let pg_port = free_tcp_port();
  let pg_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), pg_port);
  let mut sql_cfg = node_cfg(&sql_dir, vec![NodeRole::Sql, NodeRole::Cron]);
  sql_cfg.engine.node_id = Some(95);
  sql_cfg.engine.data_dir = None;
  sql_cfg.engine.worker_core_cnt = 2;
  sql_cfg.node.peer_listen = None;
  sql_cfg.node.kv_peer_li = vec![kv_addr];
  sql_cfg.engine.plain_listen = Some(pg_listen);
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
    .spawn(move || run_topology_until_unpinned(sql_cfg, sql_rx))
    .expect("spawn sql+cron");
  wait_healthz(sql_admin);
  let _ = TcpStream::connect(pg_listen).expect("PG listener must be active on sql+cron node");

  hio::Runtime::new().expect("rt sample").block_on(async {
    let stop = Shutdown::new();
    let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 98, 0, None, &stop)
      .await
      .expect("kv");
    let kv = kv_opt.expect("kv");
    let cron_store = KvCronStore::new(kv.clone());
    let outbox = KvTriggerOutbox::new(kv);
    let mut done = false;
    for _ in 0..80 {
      let ok_runs = match cron_store
        .list_run(CronTenantId::ROOT, job_ok, None, 10)
        .await
      {
        Ok(r) => r,
        Err(CronErr::KeyLocked) => continue,
        Err(CronErr::Store(m)) if is_transient_lock_err(&m) => continue,
        Err(e) => panic!("list_run ok err: {e}"),
      };
      let bad_runs = match cron_store
        .list_run(CronTenantId::ROOT, job_bad, None, 10)
        .await
      {
        Ok(r) => r,
        Err(CronErr::KeyLocked) => continue,
        Err(CronErr::Store(m)) if is_transient_lock_err(&m) => continue,
        Err(e) => panic!("list_run bad err: {e}"),
      };
      let out_items = match outbox.poll_ready(u64::MAX, 10).await {
        Ok(it) => it,
        Err(TriggerErr::Store(m)) if is_transient_lock_err(&m) => continue,
        Err(e) => panic!("poll_ready err: {e}"),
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
      hio_exec::sleep(Duration::from_millis(50)).await;
    }
    assert!(
      done,
      "sql+cron node must claim WorkerFn once into outbox and mark unexecutable DbCmd failed"
    );
    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
  });

  drop(sql_stop);
  sql_h.join().unwrap().unwrap();

  // Verify exact single run & single outbox delivery after background node drained.
  hio::Runtime::new().expect("rt verify").block_on(async {
    let stop = Shutdown::new();
    let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 98, 0, None, &stop)
      .await
      .expect("kv");
    let kv = kv_opt.expect("kv");
    let cron_store = KvCronStore::new(kv.clone());
    let ok_runs = cron_store
      .list_run(CronTenantId::ROOT, job_ok, None, 10)
      .await
      .expect("ok runs");
    assert_eq!(
      ok_runs.len(),
      1,
      "expected exactly 1 run for due job: {ok_runs:?}"
    );
    assert_eq!(ok_runs[0].status, CronRunStatus::Succeeded);

    let bad_runs = cron_store
      .list_run(CronTenantId::ROOT, job_bad, None, 10)
      .await
      .expect("bad runs");
    assert_eq!(
      bad_runs.len(),
      1,
      "expected 1 run for bad job: {bad_runs:?}"
    );
    assert_eq!(bad_runs[0].status, CronRunStatus::Failed);

    let items = KvTriggerOutbox::new(kv)
      .poll_ready(u64::MAX, 10)
      .await
      .expect("outbox");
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
      .unwrap()
      .as_secs() as i64;
    cron_store
      .upsert_job(CronJobMeta {
        job_id: job_idle,
        tenant_id: CronTenantId::ROOT,
        name: Box::from("if122-sql-no-cron"),
        expr: Box::from("* * * * *"),
        tz_offset_sec: 0,
        action: CronAction::WorkerFn {
          target: Box::from("ops/__scheduled"),
          payload: b"idle".to_vec(),
        },
        enabled: true,
        next_fire_sec: now_sec.saturating_sub(60),
      })
      .await
      .expect("upsert idle job");
    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
  });

  let nocron_dir = unique_dir("if122_sql_nocron");
  let nocron_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
  let mut nocron_cfg = node_cfg(&nocron_dir, vec![NodeRole::Sql]);
  nocron_cfg.engine.node_id = Some(94);
  nocron_cfg.engine.data_dir = None;
  nocron_cfg.node.peer_listen = None;
  nocron_cfg.node.kv_peer_li = vec![kv_addr];
  nocron_cfg.engine.plain_listen = Some(nocron_pg);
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
    .spawn(move || run_topology_until_unpinned(nocron_cfg, nc_rx))
    .expect("spawn sql nocron");
  wait_healthz(nocron_admin);
  std_sleep(Duration::from_millis(500));
  drop(nc_stop);
  nc_h.join().unwrap().unwrap();

  hio::Runtime::new()
    .expect("rt verify nocron")
    .block_on(async {
      let stop = Shutdown::new();
      let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 98, 0, None, &stop)
        .await
        .expect("kv");
      let kv = kv_opt.expect("kv");
      let runs = KvCronStore::new(kv)
        .list_run(CronTenantId::ROOT, job_idle, None, 10)
        .await
        .expect("list idle");
      assert!(
        runs.is_empty(),
        "sql without cron role must not poll cron jobs: {runs:?}"
      );
      stop.trigger();
      for h in kv_hs {
        let _ = h.await;
      }
    });

  drop(st_stop);
  st_h.join().unwrap().unwrap();
  for d in [storage_dir, seed_dir, sql_dir, nocron_dir] {
    let _ = fs::remove_dir_all(&d);
  }
}

#[cfg(feature = "worker_workerd")]
#[test]
fn if123_pure_worker_without_sql_deploys_executes_and_drains() {
  with_admin_token_env(
    "assembly::if123_pure_worker_without_sql_deploys_executes_and_drains",
    || {
      use std::io::ErrorKind;

      use anydb_spi_worker::{FnPath, TriggerEvent};
      use anydb_srv::server::node::boot_node_obj;
      use anydb_worker_trigger::OutboxItem;
      use hlc_clock::HlcTs;

      let storage_dir = unique_dir("if123_pure_store");
      let (kv_addr, obj_addr, _admin, st_stop, st_h) = start_storage_node(&storage_dir);

      let w_dir = unique_dir("if123_pure_worker");
      let unused_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
      let mut w_cfg = node_cfg(&w_dir, vec![NodeRole::Worker]);
      w_cfg.engine.node_id = Some(92);
      w_cfg.engine.data_dir = None;
      w_cfg.node.peer_listen = None;
      w_cfg.node.kv_peer_li = vec![kv_addr];
      w_cfg.node.obj_peer_li = vec![obj_addr];
      w_cfg.engine.plain_listen = Some(unused_pg);
      let w_admin = w_cfg.admin_listen;
      let (w_stop, w_rx) = mpmc::null_async();
      let w_h = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(w_cfg, w_rx))
        .expect("spawn pure worker");
      wait_healthz(w_admin);
      let err =
        TcpStream::connect(unused_pg).expect_err("pure worker node must open 0 PG listeners");
      assert_eq!(err.kind(), ErrorKind::ConnectionRefused);

      let deploy_resp = deploy_worker_http(w_admin, &worker_bundle_json(7, "[]"));
      assert!(deploy_resp.contains("\"etag\":\""), "{deploy_resp}");

      let seed_dir = unique_dir("if123_pure_seed");
      let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3]);
      cli_cfg.engine.node_id = Some(91);
      cli_cfg.engine.data_dir = None;
      cli_cfg.node.peer_listen = None;
      cli_cfg.node.kv_peer_li = vec![kv_addr];
      cli_cfg.node.obj_peer_li = vec![obj_addr];
      cli_cfg.node.s3_listen = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        free_tcp_port(),
      ));
      let cli_roles = ResolvedRoles {
        s3: true,
        ..ResolvedRoles::default()
      };

      hio::Runtime::new().expect("rt trigger").block_on(async {
        let stop = Shutdown::new();
        let (obj_opt, _) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop)
          .await
          .expect("obj");
        let obj = obj_opt.expect("obj store");
        let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 91, 0, Some(obj.clone()), &stop)
          .await
          .expect("kv");
        let kv = kv_opt.expect("kv");

        let t7 = TenantId::new(7).unwrap();
        let mut txn = kv.begin(None).await.expect("txn");
        let outbox = KvTriggerOutbox::new(kv.clone());
        outbox
          .enqueue_in_txn(
            &mut txn,
            &OutboxItem {
              event: TriggerEvent {
                event_id: 77,
                source: EngineId::WORKER,
                origin_tenant_id: t7,
                runner_tenant_id: t7,
                trace_id: 77,
                hop_depth: 0,
                truncated: false,
                locator: None,
                source_path: Box::from("manual/if123"),
                event_kind: Box::from("test"),
                ts: HlcTs::new(1_000, 0),
                attempt: 1,
                payload: b"v1".to_vec(),
              },
              tenant_id: t7,
              target_path: FnPath::parse_single(t7, "ops", None).unwrap(),
              is_alert_rule: false,
              next_attempt_ms: 1_000,
              max_attempts: 3,
              base_backoff_ms: 100,
            },
          )
          .expect("enqueue");
        let mut probe = vec![b's', 8];
        probe.extend_from_slice(&7_u64.to_be_bytes());
        let fence = kv.shard_fence(&probe).expect("fence");
        txn.commit(&[fence], None).await.expect("commit");

        let key = ObjKey::parse("tenant/7/certs/pure.txt").unwrap();
        let mut executed = false;
        for _ in 0..80 {
          if let Ok(data) = obj.get(&key).await
            && data.data == b"worker-ok:v1"
          {
            executed = true;
            break;
          }
          hio_exec::sleep(Duration::from_millis(50)).await;
        }
        assert!(
          executed,
          "pure role-worker without role-sql must execute JS worker bundle"
        );
        stop.trigger();
        for h in kv_hs {
          let _ = h.await;
        }
      });

      drop(w_stop);
      w_h.join().unwrap().unwrap();
      let err = http_req(
        w_admin,
        "GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
      )
      .expect_err("admin HTTP listener must stop after shutdown");
      assert_eq!(err.kind(), ErrorKind::ConnectionRefused);

      drop(st_stop);
      st_h.join().unwrap().unwrap();
      for d in [storage_dir, w_dir, seed_dir] {
        let _ = fs::remove_dir_all(&d);
      }
    },
  );
}

#[cfg(all(
  feature = "worker_workerd",
  feature = "role-sql",
  feature = "role-cron"
))]
#[test]
fn if122_if123_sql_cron_worker_colocated_deploys_and_runs_scheduled() {
  with_admin_token_env(
    "assembly::if122_if123_sql_cron_worker_colocated_deploys_and_runs_scheduled",
    || {
      use anydb_spi_obj::{ObjKey, ObjStore};
      use anydb_srv::server::node::boot_node_obj;

      let storage_dir = unique_dir("if122_coloc_store");
      let (kv_addr, obj_addr, _admin, st_stop, st_h) = start_storage_node(&storage_dir);

      let sql_dir = unique_dir("if122_coloc_sql");
      let pg_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
      let mut cfg = node_cfg(
        &sql_dir,
        vec![NodeRole::Sql, NodeRole::Cron, NodeRole::Worker],
      );
      cfg.engine.node_id = Some(90);
      cfg.engine.data_dir = None;
      cfg.engine.worker_core_cnt = 2;
      cfg.node.peer_listen = None;
      cfg.node.kv_peer_li = vec![kv_addr];
      cfg.node.obj_peer_li = vec![obj_addr];
      cfg.engine.plain_listen = Some(pg_listen);
      if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
        pg.enabled = true;
        pg.plain_listen = pg_listen;
      }
      let admin = cfg.admin_listen;
      let (stop_tx, stop_rx) = mpmc::null_async();
      let h = ThreadBuilder::new()
        .spawn(move || run_topology_until_unpinned(cfg, stop_rx))
        .expect("spawn colocated sql+cron+worker");
      wait_healthz(admin);
      let _ = TcpStream::connect(pg_listen).expect("PG listener must bind on unified node");

      deploy_worker_http(admin, &worker_bundle_json(7, "[]"));

      let seed_dir = unique_dir("if122_coloc_chk");
      let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3]);
      cli_cfg.engine.node_id = Some(89);
      cli_cfg.engine.data_dir = None;
      cli_cfg.node.peer_listen = None;
      cli_cfg.node.kv_peer_li = vec![kv_addr];
      cli_cfg.node.obj_peer_li = vec![obj_addr];
      cli_cfg.node.s3_listen = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        free_tcp_port(),
      ));
      let cli_roles = ResolvedRoles {
        s3: true,
        ..ResolvedRoles::default()
      };
      let job_coloc = JobId::new(201).unwrap();
      let tid7 = CronTenantId::new(7).unwrap();

      hio::Runtime::new().expect("rt check").block_on(async {
        let stop = Shutdown::new();
        let (obj_opt, _) = boot_node_obj(&cli_cfg, cli_roles, 0, &stop)
          .await
          .expect("obj");
        let obj = obj_opt.expect("obj");
        let (kv_opt, kv_hs) = boot_node_kv(&cli_cfg, cli_roles, 89, 0, Some(obj.clone()), &stop)
          .await
          .expect("kv");
        let kv = kv_opt.expect("kv");
        let cron_store = KvCronStore::new(kv);
        let now_sec = SystemTime::now()
          .duration_since(UNIX_EPOCH)
          .unwrap()
          .as_secs() as i64;
        cron_store
          .upsert_job(CronJobMeta {
            job_id: job_coloc,
            tenant_id: tid7,
            name: Box::from("if122-coloc-job"),
            expr: Box::from("* * * * *"),
            tz_offset_sec: 0,
            action: CronAction::WorkerFn {
              target: Box::from("ops/__scheduled"),
              payload: Vec::new(),
            },
            enabled: true,
            next_fire_sec: now_sec.saturating_sub(60),
          })
          .await
          .expect("upsert coloc cron");

        let key = ObjKey::parse("tenant/7/certs/sched.txt").unwrap();
        let mut ran = false;
        for _ in 0..80 {
          if let Ok(data) = obj.get(&key).await
            && data.data == b"cron-ok"
          {
            ran = true;
            break;
          }
          hio_exec::sleep(Duration::from_millis(50)).await;
        }
        assert!(
          ran,
          "colocated sql+cron+worker must execute scheduled handler"
        );
        let runs = cron_store
          .list_run(tid7, job_coloc, None, 10)
          .await
          .expect("list coloc runs");
        assert_eq!(
          runs.len(),
          1,
          "expected exactly 1 run on multi-core colocated node: {runs:?}"
        );
        assert_eq!(runs[0].status, CronRunStatus::Succeeded);
        stop.trigger();
        for kh in kv_hs {
          let _ = kh.await;
        }
      });

      drop(stop_tx);
      h.join().unwrap().unwrap();
      drop(st_stop);
      st_h.join().unwrap().unwrap();
      for d in [storage_dir, sql_dir, seed_dir] {
        let _ = fs::remove_dir_all(&d);
      }
    },
  );
}
