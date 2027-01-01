#![cfg(all(feature = "role-sql", feature = "role-cron"))]
//! End-to-end integration tests for [`anydb_srv::server::cron_router`] (`CR1_05`):
//! cross-engine `CronDispatchRouter` wiring `PgCronExecutor`, `WorkerCronExecutor`,
//! and `TriggerOutboxExecutor` across scheduled SQL DML, table triggers, `worker:///path`,
//! delayed one-shot `at` jobs, trigger outbox staging, and `cron.job_run_details`.

use core::error::Error;
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_cron_sched::{KvCronStore, ShardCronSched};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_cron::{CronAction, CronJobMeta, CronService};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{AuthSession, CapMask, EventScope, TenantPlaneSpi, TriggerCtx};
use anydb_spi_type::{EngineId, NodeId, PrincipalId, TenantId};
use anydb_srv::server::cron_router::{CronRouterOpts, OutboxOnlyWorkerInvoker, build_cron_router};
use anydb_tenant::RuleArgs;
use anydb_worker_trigger::{KvTriggerOutbox, SysErrorSink, TriggerOutbox};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "pg_tenant_support/mod.rs"]
mod support;

type Row = Vec<Option<Vec<u8>>>;
type TestResult = Result<(), Box<dyn Error>>;

fn now_unix_sec() -> Result<i64, Box<dyn Error>> {
  let dur = SystemTime::now().duration_since(UNIX_EPOCH)?;
  Ok(i64::try_from(dur.as_secs())?)
}

async fn exec<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<Vec<Row>, Box<dyn Error>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({}): {sql}", diag.message, diag.sqlstate))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(rows)
}

fn cell(rows: &[Row], row: usize, col: usize) -> Result<String, Box<dyn Error>> {
  let raw = rows
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .ok_or_else(|| format!("missing cell ({row}, {col})"))?;
  Ok(String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn cr1_05_cron_dispatch_router_pg_triggers_delayed_oneshot_and_outbox() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _cluster) = support::engine_parts(&cfg)?;
    let engine = Rc::new(engine);
    let (org, db, role) = engine
      .seed("cr105_org", "cr105_db", "alice", TimeoutCeiling::default())
      .await?;
    let tenant = TenantId::new(org.tenant_id).ok_or("org tenant id must be non-zero")?;
    let identity = try_auth_lookup(org, db, role)?.identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity);

    // 1. Set up tables and BEFORE/AFTER triggers where the AFTER trigger schedules
    //    both a delayed one-shot `at <unix_sec>` PG job and a `worker:///path` job.
    exec(
      &mut sess,
      "CREATE TABLE events (id int PRIMARY KEY, tag text NOT NULL);",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TABLE audit (phase text NOT NULL, event_id int NOT NULL, tag text NOT NULL);",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TABLE delayed_log (note text NOT NULL);",
    )
    .await?;

    let wall_now = now_unix_sec()?;
    let target_min_epoch = (wall_now / 60) + 2;
    let first_fire_sec = target_min_epoch * 60;
    let first_tick_sec = first_fire_sec + 5;
    let delayed_due_sec = first_fire_sec + 180;
    let hourly_expr = format!("{} * * * *", target_min_epoch % 60);
    let worker_hourly_expr = format!("{} * * * *", (target_min_epoch + 3) % 60);
    exec(
      &mut sess,
      "CREATE FUNCTION before_events_trig() RETURNS trigger AS $$
       BEGIN
         NEW.tag := NEW.tag || '_before';
         INSERT INTO audit VALUES ('before', NEW.id, NEW.tag);
         RETURN NEW;
       END;
       $$ LANGUAGE plpgsql;",
    )
    .await?;
    exec(
      &mut sess,
      &format!(
        "CREATE FUNCTION after_events_trig() RETURNS trigger AS $$
         BEGIN
           INSERT INTO audit VALUES ('after', NEW.id, NEW.tag);
           PERFORM cron.schedule(
             'delayed_once_pg',
             'at {delayed_due_sec}',
             'INSERT INTO delayed_log VALUES (''fired_at_due'')'
           );
           PERFORM cron.schedule(
             'worker_followup',
             '{worker_hourly_expr}',
             'worker:///ops/notify'
           );
           RETURN NULL;
         END;
         $$ LANGUAGE plpgsql;"
      ),
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_before_events BEFORE INSERT ON events
       FOR EACH ROW EXECUTE FUNCTION before_events_trig();",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_after_events AFTER INSERT ON events
       FOR EACH ROW EXECUTE FUNCTION after_events_trig();",
    )
    .await?;

    // 2. Register a TenantPlane trigger rule for `TriggerEvent` matching `cron/orders#tick`.
    let caller = AuthSession {
      tenant_id: tenant,
      principal_id: PrincipalId::new(1).ok_or("principal id")?,
      engine_id: EngineId::WORKER,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    engine
      .tenant_plane()
      .register_rule(&RuleArgs {
        caller: &caller,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::WORKER,
        source_pattern: "cron/orders#tick",
        target_fn_path: "ops/orders",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await?;

    // 3. Schedule PG DML job via SQL and two TriggerEvent jobs (rule-staged & direct outbox)
    //    using an hourly minute slot so they fire once in round 1 and do not collide with round 2.
    let pg_sched_rows = exec(
      &mut sess,
      &format!(
        "SELECT cron.schedule('pg_insert_job', '{hourly_expr}', 'INSERT INTO events VALUES (1, ''cron'')');"
      ),
    )
    .await?;
    let pg_job_id: u64 = cell(&pg_sched_rows, 0, 0)?.parse()?;

    let store = KvCronStore::new(engine.backend.clone());
    let rule_trig_job_id = store
      .schedule(CronJobMeta::cron_req_direct(
        tenant,
        "rule_trigger_job",
        &hourly_expr,
        CronAction::TriggerEvent {
          topic: Box::from("cron/orders#tick"),
          payload: b"rule-payload".to_vec(),
        },
        wall_now,
      ))
      .await
      .map_err(|e| e.to_string())?;
    let direct_trig_job_id = store
      .schedule(CronJobMeta::cron_req_direct(
        tenant,
        "direct_trigger_job",
        &hourly_expr,
        CronAction::TriggerEvent {
          topic: Box::from("ops/direct"),
          payload: b"direct-payload".to_vec(),
        },
        wall_now,
      ))
      .await
      .map_err(|e| e.to_string())?;

    // 4. Assemble unified CronDispatchRouter and run first tick before `delayed_due_sec`.
    let outbox = KvTriggerOutbox::new(engine.backend.clone());
    let router = build_cron_router(
      CronRouterOpts::<_, OutboxOnlyWorkerInvoker>::new(engine.backend.clone())
        .with_pg_engine(Some(Rc::clone(&engine)))
        .with_outbox_hub(Some(outbox.hub())),
    );
    let sched = ShardCronSched::routed(
      NodeId::new(1),
      store.clone(),
      router,
      SysErrorSink::new(engine.backend.clone()),
    );

    let first_stats = sched
      .tick(first_tick_sec, 16)
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(first_stats.polled, 3);
    assert_eq!(first_stats.succeeded, 3);
    assert_eq!(first_stats.failed, 0);

    // Verify PG table insert + BEFORE/AFTER trigger audit rows.
    let ev_rows = exec(&mut sess, "SELECT id, tag FROM events ORDER BY id;").await?;
    assert_eq!(ev_rows.len(), 1);
    assert_eq!(cell(&ev_rows, 0, 0)?, "1");
    assert_eq!(cell(&ev_rows, 0, 1)?, "cron_before");

    let audit_rows = exec(
      &mut sess,
      "SELECT phase, event_id, tag FROM audit ORDER BY phase DESC;",
    )
    .await?;
    assert_eq!(audit_rows.len(), 2);
    assert_eq!(cell(&audit_rows, 0, 0)?, "before");
    assert_eq!(cell(&audit_rows, 0, 2)?, "cron_before");
    assert_eq!(cell(&audit_rows, 1, 0)?, "after");
    assert_eq!(cell(&audit_rows, 1, 2)?, "cron_before");

    // Verify delayed one-shot job has NOT fired before `delayed_due_sec`.
    let delayed_before = exec(&mut sess, "SELECT note FROM delayed_log;").await?;
    assert!(delayed_before.is_empty());

    // Verify all 5 scheduled jobs (1 initial SQL job, 2 KvCronStore trigger jobs,
    // and 2 trigger-scheduled follow-up jobs) appear in `cron.job` for superuser `alice`.
    let cron_jobs = exec(
      &mut sess,
      "SELECT jobid, jobname, schedule, command FROM cron.job ORDER BY jobid;",
    )
    .await?;
    assert_eq!(cron_jobs.len(), 5);
    let find_job = |name: &str| -> Result<(u64, String, String), Box<dyn Error>> {
      let row = cron_jobs
        .iter()
        .find(|r| r.get(1).and_then(|v| v.as_deref()) == Some(name.as_bytes()))
        .ok_or_else(|| format!("missing cron.job row for {name}"))?;
      let jobid: u64 =
        String::from_utf8_lossy(row[0].as_deref().ok_or("missing jobid")?).parse()?;
      let schedule =
        String::from_utf8_lossy(row[2].as_deref().ok_or("missing schedule")?).into_owned();
      let command =
        String::from_utf8_lossy(row[3].as_deref().ok_or("missing command")?).into_owned();
      Ok((jobid, schedule, command))
    };

    let (pg_id, pg_sched, pg_cmd) = find_job("pg_insert_job")?;
    assert_eq!(pg_id, pg_job_id);
    assert_eq!(pg_sched, hourly_expr);
    assert_eq!(pg_cmd, "INSERT INTO events VALUES (1, 'cron')");

    let (rule_id, rule_sched, rule_cmd) = find_job("rule_trigger_job")?;
    assert_eq!(rule_id, rule_trig_job_id.get());
    assert_eq!(rule_sched, hourly_expr);
    assert_eq!(rule_cmd, "cron/orders#tick");

    let (direct_id, direct_sched, direct_cmd) = find_job("direct_trigger_job")?;
    assert_eq!(direct_id, direct_trig_job_id.get());
    assert_eq!(direct_sched, hourly_expr);
    assert_eq!(direct_cmd, "ops/direct");

    let delayed_due_expr = format!("at {delayed_due_sec}");
    let (delayed_job_id, delayed_sched, delayed_cmd) = find_job("delayed_once_pg")?;
    assert_eq!(delayed_sched, delayed_due_expr);
    assert_eq!(delayed_cmd, "INSERT INTO delayed_log VALUES ('fired_at_due')");

    let (worker_job_id, worker_sched, worker_cmd) = find_job("worker_followup")?;
    assert_eq!(worker_sched, worker_hourly_expr);
    assert_eq!(worker_cmd, "worker:///ops/notify");

    // Verify TriggerEvent jobs wrote both rule-staged (`ops/orders`) and direct (`ops/direct`) outbox items.
    let outbox_items = outbox.poll_ready(u64::MAX, 16).await?;
    assert!(
      outbox_items
        .iter()
        .any(|it| it.target_path.module.as_ref() == "ops/orders"
          && it.event.payload == b"rule-payload"),
      "rule-matched TriggerEvent missing from outbox: {outbox_items:?}"
    );
    assert!(
      outbox_items
        .iter()
        .any(|it| it.target_path.module.as_ref() == "ops/direct"
          && it.event.payload == b"direct-payload"),
      "direct TriggerEvent missing from outbox: {outbox_items:?}"
    );

    // 5. Advance clock to `delayed_due_sec`: delayed one-shot PG job AND worker_followup become due.
    let second_tick_sec = delayed_due_sec;
    let second_stats = sched
      .tick(second_tick_sec, 16)
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(second_stats.polled, 2);
    assert_eq!(second_stats.succeeded, 2);
    assert_eq!(second_stats.failed, 0);

    // Delayed one-shot PG SQL executed and wrote `delayed_log`.
    let delayed_after = exec(&mut sess, "SELECT note FROM delayed_log;").await?;
    assert_eq!(delayed_after.len(), 1);
    assert_eq!(cell(&delayed_after, 0, 0)?, "fired_at_due");

    // `worker:///ops/notify` was enqueued into outbox.
    let outbox_after = outbox.poll_ready(u64::MAX, 16).await?;
    assert!(
      outbox_after
        .iter()
        .any(|it| it.target_path.module.as_ref() == "ops/notify"),
      "worker:///ops/notify missing from outbox: {outbox_after:?}"
    );

    // Verify `cron.job_run_details` records `succeeded` for PG, delayed one-shot, worker, and trigger jobs.
    for (jid, expected_msg) in [
      (pg_job_id, "INSERT 0 1"),
      (delayed_job_id, "INSERT 0 1"),
      (worker_job_id, "worker queued"),
      (rule_trig_job_id.get(), "trigger staged"),
      (direct_trig_job_id.get(), "trigger queued"),
    ] {
      let runs = exec(
        &mut sess,
        &format!(
          "SELECT status, return_message FROM cron.job_run_details WHERE jobid = {jid} ORDER BY runid;"
        ),
      )
      .await?;
      assert!(
        !runs.is_empty(),
        "missing cron.job_run_details for jobid={jid}"
      );
      assert_eq!(cell(&runs, 0, 0)?, "succeeded");
      assert_eq!(cell(&runs, 0, 1)?, expected_msg);
    }

    // One-shot `at` job must not execute a second time on a subsequent tick.
    let _ = sched
      .tick(delayed_due_sec + 120, 16)
      .await
      .map_err(|e| e.to_string())?;
    let delayed_final = exec(&mut sess, "SELECT note FROM delayed_log;").await?;
    assert_eq!(delayed_final.len(), 1);
    let delayed_runs = exec(
      &mut sess,
      &format!("SELECT status FROM cron.job_run_details WHERE jobid = {delayed_job_id};"),
    )
    .await?;
    assert_eq!(delayed_runs.len(), 1);

    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cr1_05_cron_router_sql_action_succeeds_without_worker_role() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, _cluster) = support::engine_parts(&cfg)?;
    let engine = Rc::new(engine);
    let (org, db, role) = engine
      .seed(
        "cr105_no_worker_org",
        "cr105_no_worker_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let identity = try_auth_lookup(org, db, role)?.identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity);

    exec(
      &mut sess,
      "CREATE TABLE cron_sql_only (note text NOT NULL);",
    )
    .await?;
    let wall_now = now_unix_sec()?;
    let target_min_epoch = (wall_now / 60) + 2;
    let first_tick_sec = target_min_epoch * 60 + 5;
    let hourly_expr = format!("{} * * * *", target_min_epoch % 60);
    let rows = exec(
      &mut sess,
      &format!(
        "SELECT cron.schedule('sql_only_job', '{hourly_expr}', 'INSERT INTO cron_sql_only VALUES (''no_worker'')');"
      ),
    )
    .await?;
    let job_id: u64 = cell(&rows, 0, 0)?.parse()?;

    let store = KvCronStore::new(engine.backend.clone());
    let router = build_cron_router(
      CronRouterOpts::<_, OutboxOnlyWorkerInvoker>::new(engine.backend.clone())
        .with_pg_engine(Some(Rc::clone(&engine))),
    );
    let sched = ShardCronSched::routed(
      NodeId::new(1),
      store,
      router,
      SysErrorSink::new(engine.backend.clone()),
    );
    let stats = sched
      .tick(first_tick_sec, 16)
      .await
      .map_err(|e| e.to_string())?;
    assert_eq!(stats.polled, 1);
    assert_eq!(stats.succeeded, 1);
    assert_eq!(stats.failed, 0);

    let inserted = exec(&mut sess, "SELECT note FROM cron_sql_only;").await?;
    assert_eq!(inserted.len(), 1);
    assert_eq!(cell(&inserted, 0, 0)?, "no_worker");

    let runs = exec(
      &mut sess,
      &format!(
        "SELECT status, return_message FROM cron.job_run_details WHERE jobid = {job_id};"
      ),
    )
    .await?;
    assert_eq!(runs.len(), 1);
    assert_eq!(cell(&runs, 0, 0)?, "succeeded");
    assert_eq!(cell(&runs, 0, 1)?, "INSERT 0 1");

    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

trait CronMetaExt {
  fn cron_req_direct(
    tenant_id: TenantId,
    name: &str,
    expr: &str,
    action: CronAction,
    now_sec: i64,
  ) -> anydb_spi_cron::CronScheduleReq;
}

impl CronMetaExt for CronJobMeta {
  fn cron_req_direct(
    tenant_id: TenantId,
    name: &str,
    expr: &str,
    action: CronAction,
    now_sec: i64,
  ) -> anydb_spi_cron::CronScheduleReq {
    anydb_spi_cron::CronScheduleReq {
      tenant_id,
      username: Box::from(""),
      name: Some(Box::from(name)),
      expr: Box::from(expr),
      tz_offset_sec: 0,
      action,
      active: true,
      now_sec,
    }
  }
}

#[cfg(feature = "worker_workerd")]
mod workerd_e2e {
  use core::error::Error;
  use std::rc::Rc;

  use anydb_base::TimeoutCeiling;
  use anydb_cron_sched::KvCronStore;
  use anydb_mock_kv::spi::MemKvStore;
  use anydb_mock_obj::MemObjStore;
  use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
  use anydb_spi_cron::{CronAction, CronJobMeta, CronService};
  use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore};
  use anydb_spi_type::{EngineMask, TenantId};
  use anydb_srv::worker_runtime::WorkerdRuntime;
  use anydb_tenant::TenantPlane;
  use hio::Runtime;

  use super::{CronMetaExt, TestResult, cell, exec, now_unix_sec};

  const WORKER_SCRIPT: &[u8] = br#"export default {
    async scheduled(ctrl, env) {
      await env.ASSETS.put('sched.txt', 'cron-ok');
    },
    async trigger(event, env) {
      await env.ASSETS.put('evt-' + event.event_id + '.txt', event.payload);
      return { status: 'ack' };
    },
  };"#;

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

  fn deploy_json(tenant_id: u64) -> String {
    let b64 = b64_encode(WORKER_SCRIPT);
    format!(
      "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
       \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
       \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
       \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
       \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}",
      WORKER_SCRIPT.len()
    )
  }

  #[test]
  fn cr1_05_workerd_runtime_dispatches_pg_worker_and_trigger_events_end_to_end() -> TestResult {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let store = MemKvStore::new();
      let obj = MemObjStore::new();
      let plane = Rc::new(TenantPlane::new(store.clone())?);
      plane.bootstrap_root(EngineMask::ALL).await?;
      let engine = Rc::new(EngineCtx::from_backend_with_plane(
        store.clone(),
        plane,
        &AnyDbConfig::default(),
      )?);
      let (org, db, role) = engine
        .seed("cr105_w_org", "cr105_w_db", "alice", TimeoutCeiling::default())
        .await?;
      let tenant = TenantId::new(org.tenant_id).ok_or("org tenant id must be non-zero")?;
      let identity = try_auth_lookup(org, db, role)?.identity;
      let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity);

      let runtime = WorkerdRuntime::new(Rc::clone(&engine), obj.clone(), 64 * 1024 * 1024, 8)?;
      let etag = runtime.deploy_json(deploy_json(tenant.get()).as_bytes(), 0).await?;
      assert!(!etag.is_empty());

      let wall_now = now_unix_sec()?;
      let target_min_epoch = (wall_now / 60) + 2;
      let first_fire_sec = target_min_epoch * 60;
      let first_tick_sec = first_fire_sec + 5;
      let delayed_due_sec = first_fire_sec + 180;
      let hourly_expr = format!("{} * * * *", target_min_epoch % 60);
      exec(
        &mut sess,
        "CREATE TABLE work_items (id int PRIMARY KEY, note text NOT NULL);",
      )
      .await?;
      exec(&mut sess, "CREATE TABLE work_delayed (note text NOT NULL);").await?;
      exec(
        &mut sess,
        &format!(
          "CREATE FUNCTION work_after_trig() RETURNS trigger AS $$
           BEGIN
             PERFORM cron.schedule(
               'work_delayed_once',
               'at {delayed_due_sec}',
               'INSERT INTO work_delayed VALUES (''due_ok'')'
             );
             RETURN NULL;
           END;
           $$ LANGUAGE plpgsql;"
        ),
      )
      .await?;
      exec(
        &mut sess,
        "CREATE TRIGGER trg_work_cron AFTER INSERT ON work_items
         FOR EACH ROW EXECUTE FUNCTION work_after_trig();",
      )
      .await?;
      exec(
        &mut sess,
        "CREATE TRIGGER trg_work_invoke AFTER INSERT ON work_items
         FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops');",
      )
      .await?;

      let pg_rows = exec(
        &mut sess,
        &format!(
          "SELECT cron.schedule('pg_work_job', '{hourly_expr}', 'INSERT INTO work_items VALUES (1, ''ok'')');"
        ),
      )
      .await?;
      let pg_job_id: u64 = cell(&pg_rows, 0, 0)?.parse()?;

      let worker_rows = exec(
        &mut sess,
        &format!(
          "SELECT cron.schedule('worker_uri_job', '{hourly_expr}', 'worker:///ops');"
        ),
      )
      .await?;
      let worker_job_id: u64 = cell(&worker_rows, 0, 0)?.parse()?;

      let cron_store = KvCronStore::new(store);
      let trig_job_id = cron_store
        .schedule(CronJobMeta::cron_req_direct(
          tenant,
          "cron_trig_job",
          &hourly_expr,
          CronAction::TriggerEvent {
            topic: Box::from("ops"),
            payload: b"trig-ok".to_vec(),
          },
          wall_now,
        ))
        .await
        .map_err(|e| e.to_string())?;

      let (cron_stats, trig_stats) = runtime.run_once(first_tick_sec, 16, 16).await?;
      assert_eq!(cron_stats.polled, 3);
      assert_eq!(cron_stats.succeeded, 3);
      assert_eq!(cron_stats.failed, 0);
      assert_eq!(trig_stats.delivered, 2, "{trig_stats:?}");

      // Verify `worker:///ops` scheduled handler wrote `sched.txt`.
      let sched_key = ObjKey::parse(&format!("tenant/{}/certs/sched.txt", tenant.get()))?;
      assert_eq!(obj.get(&sched_key).await?.data, b"cron-ok");

      // Verify both `anydb.invoke('/ops')` and `TriggerEvent` executed worker `trigger()`.
      let listed = obj
        .list_page(&ListPageReq {
          prefix: Box::from(format!("tenant/{}/certs/evt-", tenant.get())),
          start_after: None,
          limit: 16,
        })
        .await?;
      assert_eq!(listed.item_li.len(), 2);

      // Delayed one-shot job must not run before `delayed_due_sec`.
      assert!(exec(&mut sess, "SELECT note FROM work_delayed;").await?.is_empty());

      let (due_cron, _) = runtime.run_once(delayed_due_sec, 16, 16).await?;
      assert_eq!(due_cron.polled, 1);
      assert_eq!(due_cron.succeeded, 1);
      assert_eq!(due_cron.failed, 0);
      let delayed_rows = exec(&mut sess, "SELECT note FROM work_delayed;").await?;
      assert_eq!(delayed_rows.len(), 1);
      assert_eq!(cell(&delayed_rows, 0, 0)?, "due_ok");

      let delayed_job_rows = exec(
        &mut sess,
        "SELECT jobid FROM cron.job WHERE jobname = 'work_delayed_once';",
      )
      .await?;
      let delayed_job_id: u64 = cell(&delayed_job_rows, 0, 0)?.parse()?;

      for (jid, expected_msg) in [
        (pg_job_id, "INSERT 0 1"),
        (delayed_job_id, "INSERT 0 1"),
        (worker_job_id, "worker ok"),
        (trig_job_id.get(), "trigger queued"),
      ] {
        let runs = exec(
          &mut sess,
          &format!(
            "SELECT status, return_message FROM cron.job_run_details WHERE jobid = {jid} ORDER BY runid;"
          ),
        )
        .await?;
        assert_eq!(runs.len(), 1, "expected 1 run for jobid={jid}");
        assert_eq!(cell(&runs, 0, 0)?, "succeeded");
        assert_eq!(cell(&runs, 0, 1)?, expected_msg);
      }

      Ok::<(), Box<dyn Error>>(())
    }))?;
    Ok(())
  }
}
