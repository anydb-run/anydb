//! CR1_04 regression tests: `$1` parameterized cron calls, trigger and `SqlTxn`
//! atomicity with real `JobId`, `PgCronExecutor`/`PgCronSqlSession` DML triggers,
//! `pg_available_extensions`/`CREATE EXTENSION IF NOT EXISTS pg_cron` idempotency,
//! and `DELETE FROM cron.job_run_details`.

use anydb_base::{Oid, TimeoutBudget};
use anydb_catalog::DatabaseMeta;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{engine::PgRoleRecord, own_output};
use anydb_pg_proto::{BindReq, FormatCode, SqlSessionSpi};
use anydb_spi_cron::CronEngineExecutor;
use anydb_spi_tenant::TenantMeta;
use hio_sync::AbortSource;

use super::*;

type SingleSessionOut = Result<
  (
    Rc<support::MockEngine>,
    MockKvCluster,
    AnyDbConfig,
    TenantMeta,
    DatabaseMeta,
    PgRoleRecord,
    support::MockSession,
  ),
  Box<dyn error::Error>,
>;

async fn setup_single_session(org_name: &str, db_name: &str, username: &str) -> SingleSessionOut {
  let cfg = AnyDbConfig::default();
  let (engine, cluster) = support::engine_parts(&cfg)?;
  let engine = Rc::new(engine);
  let (org, db, role) = engine
    .seed(org_name, db_name, username, TimeoutCeiling::default())
    .await?;
  let identity = try_auth_lookup(org.clone(), db.clone(), role.clone())?.identity;
  let sess = EmbedSqlSession::new(Rc::clone(&engine), identity);
  Ok((engine, cluster, cfg, org, db, role, sess))
}

#[test]
fn cr1_04_parameterized_schedule_and_unschedule() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, _cluster, _cfg, _org, _db, _role, mut sess) =
      setup_single_session("cr104_param_org", "cr104_param_db", "alice").await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();

    // Extended protocol `$1/$2/$3` bind parameters on `cron.schedule`.
    sess
      .parse(
        "stmt_sched_p",
        "SELECT cron.schedule($1, $2, $3);",
        &[Oid(25), Oid(25), Oid(25)],
        budget,
        &token,
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let param_fmt = [FormatCode::Text, FormatCode::Text, FormatCode::Text];
    let result_fmt = [FormatCode::Text];
    let params: [Option<&[u8]>; 3] = [Some(b"param_job"), Some(b"*/5 * * * *"), Some(b"SELECT 42")];
    sess
      .bind(BindReq {
        portal: "portal_sched_p",
        stmt: "stmt_sched_p",
        param_format_li: &param_fmt,
        param_val_li: &params,
        result_format_li: &result_fmt,
      })
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let out = sess
      .execute_portal("portal_sched_p", 0, budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let job_id_1: u64 = cell(&own_output(out), 0, 0).parse()?;
    assert!(job_id_1 >= 1);
    sess
      .close_portal("portal_sched_p")
      .await
      .map_err(|d| d.message.to_string())?;

    // SQL `PREPARE / EXECUTE` `$1` parameterized form as well.
    exec(
      &mut sess,
      "PREPARE p_sched (text, text, text) AS SELECT cron.schedule($1, $2, $3);",
    )
    .await?;
    let out_2 = exec(
      &mut sess,
      "EXECUTE p_sched('prep_job', '0 * * * *', 'SELECT 99');",
    )
    .await?;
    let job_id_2: u64 = cell(&out_2, 0, 0).parse()?;
    assert_ne!(job_id_1, job_id_2);

    let jobs = exec(
      &mut sess,
      "SELECT jobid, jobname, schedule, command FROM cron.job ORDER BY jobid;",
    )
    .await?;
    assert_eq!(jobs.row_li.len(), 2);
    assert_eq!(cell(&jobs, 0, 0).parse::<u64>()?, job_id_1);
    assert_eq!(cell(&jobs, 0, 1), "param_job");
    assert_eq!(cell(&jobs, 0, 2), "*/5 * * * *");
    assert_eq!(cell(&jobs, 0, 3), "SELECT 42");
    assert_eq!(cell(&jobs, 1, 0).parse::<u64>()?, job_id_2);
    assert_eq!(cell(&jobs, 1, 1), "prep_job");

    // Parameterized `cron.unschedule($1)`.
    sess
      .parse(
        "stmt_unsched_p",
        "SELECT cron.unschedule($1);",
        &[Oid(20)],
        budget,
        &token,
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let id_text = job_id_1.to_string();
    let unsched_params = [Some(id_text.as_bytes())];
    sess
      .bind(BindReq {
        portal: "portal_unsched_p",
        stmt: "stmt_unsched_p",
        param_format_li: &[FormatCode::Text],
        param_val_li: &unsched_params,
        result_format_li: &[FormatCode::Text],
      })
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let unsched_out = sess
      .execute_portal("portal_unsched_p", 0, budget, &token)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    assert_eq!(cell(&own_output(unsched_out), 0, 0), "t");
    sess
      .close_portal("portal_unsched_p")
      .await
      .map_err(|d| d.message.to_string())?;

    let remaining = exec(&mut sess, "SELECT jobname FROM cron.job;").await?;
    assert_eq!(remaining.row_li.len(), 1);
    assert_eq!(cell(&remaining, 0, 0), "prep_job");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cr1_04_trigger_and_txn_atomicity_with_real_job_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, _cluster, _cfg, _org, _db, _role, mut sess) =
      setup_single_session("cr104_txn_org", "cr104_txn_db", "alice").await?;

    // 1. Explicit `BEGIN; SELECT cron.schedule(...); ROLLBACK;` must undo the job.
    exec(&mut sess, "BEGIN;").await?;
    let rb_res = exec(
      &mut sess,
      "SELECT cron.schedule('txn_rb_job', '* * * * *', 'SELECT 1');",
    )
    .await?;
    let rb_jid: u64 = cell(&rb_res, 0, 0).parse()?;
    let seen_in_txn = exec(
      &mut sess,
      &format!("SELECT jobname FROM cron.job WHERE jobid = {rb_jid};"),
    )
    .await?;
    assert_eq!(seen_in_txn.row_li.len(), 1);
    assert_eq!(cell(&seen_in_txn, 0, 0), "txn_rb_job");
    exec(&mut sess, "ROLLBACK;").await?;

    let after_rb = exec(&mut sess, "SELECT jobid FROM cron.job;").await?;
    assert!(
      after_rb.row_li.is_empty(),
      "ROLLBACK must undo scheduled cron job"
    );

    // 2. Seed one job first so subsequent job IDs cannot accidentally match placeholder `1`.
    let seed = exec(
      &mut sess,
      "SELECT cron.schedule('seed_job', '* * * * *', 'SELECT 0');",
    )
    .await?;
    let seed_id: u64 = cell(&seed, 0, 0).parse()?;

    // 3. Tier-2 `DO` block must see real distinct JobId and persist only on COMMIT.
    exec(
      &mut sess,
      "CREATE TABLE do_log (jid bigint NOT NULL, cnt bigint NOT NULL);",
    )
    .await?;
    exec(&mut sess, "BEGIN;").await?;
    exec(
      &mut sess,
      "DO $$
       DECLARE jid bigint; cnt bigint;
       BEGIN
         jid := cron.schedule('do_job', '* * * * *', 'SELECT 10');
         SELECT count(*) INTO cnt FROM cron.job WHERE jobid = jid;
         INSERT INTO do_log VALUES (jid, cnt);
       END
       $$;",
    )
    .await?;
    let do_rows = exec(&mut sess, "SELECT jid, cnt FROM do_log;").await?;
    assert_eq!(do_rows.row_li.len(), 1);
    let do_jid: u64 = cell(&do_rows, 0, 0).parse()?;
    assert!(
      do_jid > seed_id,
      "DO block must receive real JobId > {seed_id}, got {do_jid}"
    );
    assert_eq!(cell(&do_rows, 0, 1).parse::<i64>()?, 1);
    exec(&mut sess, "ROLLBACK;").await?;

    let jobs_after_do_rb = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname = 'do_job';",
    )
    .await?;
    assert!(jobs_after_do_rb.row_li.is_empty());

    // 4. Trigger with `PERFORM cron.schedule(...)` and `jid := cron.schedule(...)`,
    //    verifying `SELECT ... FROM cron.job` inside the same trigger and txn atomicity.
    exec(&mut sess, "CREATE TABLE items (id int PRIMARY KEY);").await?;
    exec(
      &mut sess,
      "CREATE TABLE trig_log (item_id int NOT NULL, jid bigint NOT NULL, seen_cnt bigint NOT NULL);",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION items_schedule_trig() RETURNS trigger AS $$
       DECLARE jid bigint; cnt bigint;
       BEGIN
         PERFORM cron.schedule('trig_perf_' || NEW.id, '* * * * *', 'SELECT 1');
         jid := cron.schedule('trig_job_' || NEW.id, '*/2 * * * *', 'SELECT 2');
         SELECT count(*) INTO cnt FROM cron.job WHERE jobid = jid;
         INSERT INTO trig_log VALUES (NEW.id, jid, cnt);
         RETURN NEW;
       END;
       $$ LANGUAGE plpgsql;",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER trg_items_sched AFTER INSERT ON items
       FOR EACH ROW EXECUTE FUNCTION items_schedule_trig();",
    )
    .await?;

    // Trigger inside explicit ROLLBACK transaction must undo both data and cron jobs.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "INSERT INTO items VALUES (10);").await?;
    let log_in_rb = exec(
      &mut sess,
      "SELECT item_id, jid, seen_cnt FROM trig_log WHERE item_id = 10;",
    )
    .await?;
    assert_eq!(log_in_rb.row_li.len(), 1);
    let trig_rb_jid: u64 = cell(&log_in_rb, 0, 1).parse()?;
    assert!(trig_rb_jid > seed_id + 1);
    assert_eq!(cell(&log_in_rb, 0, 2).parse::<i64>()?, 1);
    exec(&mut sess, "ROLLBACK;").await?;

    let trig_jobs_rb = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname LIKE 'trig_%';",
    )
    .await?;
    assert!(
      trig_jobs_rb.row_li.is_empty(),
      "ROLLBACK must undo trigger-scheduled cron jobs"
    );

    // Trigger inside explicit COMMIT transaction must persist data + real cron jobs.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "INSERT INTO items VALUES (20);").await?;
    exec(&mut sess, "COMMIT;").await?;

    let log_commit = exec(
      &mut sess,
      "SELECT item_id, jid, seen_cnt FROM trig_log WHERE item_id = 20;",
    )
    .await?;
    assert_eq!(log_commit.row_li.len(), 1);
    let committed_jid: u64 = cell(&log_commit, 0, 1).parse()?;
    assert!(committed_jid > seed_id + 1);
    assert_eq!(cell(&log_commit, 0, 2).parse::<i64>()?, 1);

    let committed_jobs = exec(
      &mut sess,
      &format!("SELECT jobid, jobname FROM cron.job WHERE jobid = {committed_jid};"),
    )
    .await?;
    assert_eq!(committed_jobs.row_li.len(), 1);
    assert_eq!(cell(&committed_jobs, 0, 1), "trig_job_20");

    // 5. DML `INSERT ... SELECT cron.schedule(...)` must receive real JobId, not `1`.
    let dml_ins = exec(
      &mut sess,
      "INSERT INTO do_log SELECT cron.schedule('dml_sel_job', '* * * * *', 'SELECT 7'), 1 RETURNING jid;",
    )
    .await?;
    let dml_jid: u64 = cell(&dml_ins, 0, 0).parse()?;
    assert!(dml_jid > committed_jid);
    let check_dml = exec(
      &mut sess,
      &format!("SELECT jobname FROM cron.job WHERE jobid = {dml_jid};"),
    )
    .await?;
    assert_eq!(cell(&check_dml, 0, 0), "dml_sel_job");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cr1_04_pg_cron_executor_dml_fires_before_and_after_triggers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, cluster, cfg, org, _db, _role, mut sess) =
      setup_single_session("cr104_exec_org", "cr104_exec_db", "alice").await?;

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
      "CREATE FUNCTION after_events_trig() RETURNS trigger AS $$
       BEGIN
         INSERT INTO audit VALUES ('after', NEW.id, NEW.tag);
         RETURN NULL;
       END;
       $$ LANGUAGE plpgsql;",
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

    let sched = exec(
      &mut sess,
      "SELECT cron.schedule('dml_trig_job', '* * * * *', 'INSERT INTO events VALUES (7, ''cron'')');",
    )
    .await?;
    let job_id_raw: u64 = cell(&sched, 0, 0).parse()?;
    let tenant = TenantId::new(org.tenant_id).ok_or("org tenant id must be non-zero")?;
    let job_id = JobId::new(job_id_raw).ok_or("job id must be non-zero")?;

    let store = KvCronStore::new(cluster.scoped(support::resolve_keyspace(&cluster, &cfg)?));
    let job = store
      .get_job(tenant, job_id)
      .await
      .map_err(|err| err.to_string())?
      .ok_or("scheduled job missing in KvCronStore")?;

    let executor = engine.cron_executor(tenant);
    let outcome = executor
      .execute(&job, job.next_fire_sec)
      .await
      .map_err(|err| err.to_string())?;
    assert!(outcome.job_pid > 0);
    assert_eq!(outcome.return_message.as_ref(), "INSERT 0 1");

    let event_rows = exec(&mut sess, "SELECT id, tag FROM events ORDER BY id;").await?;
    assert_eq!(event_rows.row_li.len(), 1);
    assert_eq!(cell(&event_rows, 0, 0), "7");
    assert_eq!(cell(&event_rows, 0, 1), "cron_before");

    let audit_rows = exec(&mut sess, "SELECT phase, event_id, tag FROM audit ORDER BY phase DESC;").await?;
    assert_eq!(audit_rows.row_li.len(), 2);
    assert_eq!(cell(&audit_rows, 0, 0), "before");
    assert_eq!(cell(&audit_rows, 0, 1), "7");
    assert_eq!(cell(&audit_rows, 0, 2), "cron_before");
    assert_eq!(cell(&audit_rows, 1, 0), "after");
    assert_eq!(cell(&audit_rows, 1, 1), "7");
    assert_eq!(cell(&audit_rows, 1, 2), "cron_before");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cr1_04_pg_available_extensions_create_idempotent_and_delete_job_run_details() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster) = support::engine_parts(&cfg)?;
    let engine = Rc::new(engine);
    let (org, db, role_alice) = engine
      .seed(
        "cr104_ext_org",
        "cr104_ext_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let role_bob = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "bob",
        false,
        CapMask::default(),
        None,
      ))
      .await?;
    let mut sess_alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role_alice)?.identity,
    );
    let mut sess_bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, role_bob)?.identity,
    );

    // 1. Check `pg_available_extensions` and idempotent `CREATE EXTENSION IF NOT EXISTS pg_cron`.
    let avail = exec(
      &mut sess_alice,
      "SELECT name, default_version, installed_version FROM pg_available_extensions WHERE name = 'pg_cron';",
    )
    .await?;
    assert_eq!(avail.row_li.len(), 1);
    assert_eq!(cell(&avail, 0, 0), "pg_cron");
    assert_eq!(cell(&avail, 0, 1), "1.6");
    assert_eq!(cell(&avail, 0, 2), "1.6");

    exec(&mut sess_alice, "CREATE EXTENSION IF NOT EXISTS pg_cron;").await?;
    exec(&mut sess_alice, "CREATE EXTENSION IF NOT EXISTS pg_cron;").await?;

    // 2. Populate completed, failed, and active running rows via `KvCronStore`.
    let sched = exec(
      &mut sess_alice,
      "SELECT cron.schedule('cleanup_job', '* * * * *', 'SELECT 1');",
    )
    .await?;
    let job_id_raw: u64 = cell(&sched, 0, 0).parse()?;
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant required")?;
    let job_id = JobId::new(job_id_raw).ok_or("non-zero job_id required")?;
    let store = KvCronStore::new(cluster.scoped(support::resolve_keyspace(&cluster, &cfg)?));
    let meta = store
      .get_job(tenant, job_id)
      .await
      .map_err(|e| e.to_string())?
      .ok_or("job missing")?;
    let base_fire = meta.next_fire_sec;

    let claim_ok = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id,
        fire_sec: base_fire,
        next_fire_sec: base_fire + 60,
        now_ms: u64::try_from(base_fire * 1000)?,
        lease_ms: 60_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .map_err(|e| e.to_string())?
      .ok_or("first claim missing")?;
    store
      .complete_run(&claim_ok, base_fire + 1, CronRunStatus::Succeeded, None)
      .await
      .map_err(|e| e.to_string())?;

    let claim_fail = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id,
        fire_sec: base_fire + 60,
        next_fire_sec: base_fire + 120,
        now_ms: u64::try_from((base_fire + 60) * 1000)?,
        lease_ms: 60_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .map_err(|e| e.to_string())?
      .ok_or("second claim missing")?;
    store
      .complete_run(
        &claim_fail,
        base_fire + 62,
        CronRunStatus::Failed,
        Some("boom".into()),
      )
      .await
      .map_err(|e| e.to_string())?;

    let _claim_running = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id,
        fire_sec: base_fire + 120,
        next_fire_sec: base_fire + 180,
        now_ms: u64::try_from((base_fire + 120) * 1000)?,
        lease_ms: 60_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(1),
      })
      .await
      .map_err(|e| e.to_string())?
      .ok_or("running claim missing")?;

    // Non-owner `bob` deleting from `cron.job_run_details` must not remove `alice`'s runs.
    let bob_del = exec(&mut sess_bob, "DELETE FROM cron.job_run_details;").await?;
    assert_eq!(bob_del.tag, "DELETE 0");
    let count_all = exec(
      &mut sess_alice,
      "SELECT count(*) FROM cron.job_run_details;",
    )
    .await?;
    assert_eq!(cell(&count_all, 0, 0).parse::<i64>()?, 3);

    // Explicit `ROLLBACK` must preserve deleted run history atomically.
    exec(&mut sess_alice, "BEGIN;").await?;
    let rb_del = exec(
      &mut sess_alice,
      &format!("DELETE FROM cron.job_run_details WHERE jobid = {job_id_raw};"),
    )
    .await?;
    assert_eq!(rb_del.tag, "DELETE 2");
    let in_tx_left = exec(
      &mut sess_alice,
      "SELECT status FROM cron.job_run_details;",
    )
    .await?;
    assert_eq!(in_tx_left.row_li.len(), 1);
    assert_eq!(cell(&in_tx_left, 0, 0), "running");
    exec(&mut sess_alice, "ROLLBACK;").await?;

    let after_rb = exec(
      &mut sess_alice,
      "SELECT count(*) FROM cron.job_run_details;",
    )
    .await?;
    assert_eq!(cell(&after_rb, 0, 0).parse::<i64>()?, 3);

    // Filtered `DELETE`, `PREPARE/EXECUTE ($1) ... RETURNING`, extended `$1` bind, and full `DELETE`.
    exec(
      &mut sess_alice,
      "PREPARE del_runs_ret (bigint) AS DELETE FROM cron.job_run_details WHERE jobid = $1 AND status = 'failed' RETURNING jobid, status;",
    )
    .await?;
    let del_failed = exec(
      &mut sess_alice,
      &format!("EXECUTE del_runs_ret({job_id_raw});"),
    )
    .await?;
    assert_eq!(del_failed.tag, "DELETE 1");
    assert_eq!(del_failed.row_li.len(), 1);
    assert_eq!(cell(&del_failed, 0, 0).parse::<u64>()?, job_id_raw);
    assert_eq!(cell(&del_failed, 0, 1), "failed");

    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::empty();
    sess_alice
      .parse(
        "stmt_del_ext",
        "DELETE FROM cron.job_run_details WHERE jobid = $1;",
        &[],
        budget,
        &token,
      )
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let jid_str = job_id_raw.to_string();
    let del_params = [Some(jid_str.as_bytes())];
    sess_alice
      .bind(BindReq {
        portal: "portal_del_ext",
        stmt: "stmt_del_ext",
        param_format_li: &[FormatCode::Text],
        param_val_li: &del_params,
        result_format_li: &[FormatCode::Text],
      })
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
    let del_ext_out = own_output(
      sess_alice
        .execute_portal("portal_del_ext", 0, budget, &token)
        .await
        .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?,
    );
    assert_eq!(del_ext_out.tag, "DELETE 1");
    sess_alice
      .close_portal("portal_del_ext")
      .await
      .map_err(|d| d.message.to_string())?;

    let final_runs = exec(
      &mut sess_alice,
      "SELECT status FROM cron.job_run_details;",
    )
    .await?;
    assert_eq!(final_runs.row_li.len(), 1);
    assert_eq!(cell(&final_runs, 0, 0), "running");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cr1_04_trigger_savepoint_rollback_replay_persists_cron_job() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, _cluster, _cfg, _org, _db, _role, mut sess) =
      setup_single_session("cr104_trig_sp_org", "cr104_trig_sp_db", "alice").await?;

    exec(&mut sess, "CREATE SEQUENCE trig_sp_seq START 1;").await?;
    exec(&mut sess, "CREATE SEQUENCE trig_when_seq START 10;").await?;
    exec(
      &mut sess,
      "CREATE TABLE sp_items (id int PRIMARY KEY, seq_num bigint DEFAULT 0);",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION a_sp_cron_trig() RETURNS trigger AS $$
       BEGIN
         PERFORM cron.schedule('trig_sp_job_' || NEW.id, '* * * * *', 'SELECT 1');
         NEW.seq_num := nextval('trig_sp_seq');
         RETURN NEW;
       END;
       $$ LANGUAGE plpgsql;",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE FUNCTION b_sp_when_trig() RETURNS trigger AS $$
       BEGIN
         RETURN NEW;
       END;
       $$ LANGUAGE plpgsql;",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER a_trg_sp_cron BEFORE INSERT ON sp_items
       FOR EACH ROW EXECUTE FUNCTION a_sp_cron_trig();",
    )
    .await?;
    exec(
      &mut sess,
      "CREATE TRIGGER b_trg_sp_when BEFORE INSERT ON sp_items
       FOR EACH ROW WHEN (nextval('trig_when_seq') > 0)
       EXECUTE FUNCTION b_sp_when_trig();",
    )
    .await?;

    exec(&mut sess, "INSERT INTO sp_items (id) VALUES (1);").await?;

    let item_rows = exec(&mut sess, "SELECT id, seq_num FROM sp_items;").await?;
    assert_eq!(item_rows.row_li.len(), 1);
    assert_eq!(cell(&item_rows, 0, 0), "1");
    assert_eq!(cell(&item_rows, 0, 1).parse::<i64>()?, 1);

    let cron_rows = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname = 'trig_sp_job_1';",
    )
    .await?;
    assert_eq!(
      cron_rows.row_li.len(),
      1,
      "cron job scheduled before SequenceRefill savepoint rollback must persist after replay"
    );

    // Nested PL/pgSQL EXCEPTION savepoint rollback must preserve outer scheduled
    // job while undoing only the inner rolled-back cron job.
    exec(
      &mut sess,
      "DO $$
       BEGIN
         PERFORM cron.schedule('outer_sp_job', '* * * * *', 'SELECT 1');
         BEGIN
           PERFORM cron.schedule('inner_rolled_job', '* * * * *', 'SELECT 2');
           RAISE EXCEPTION 'inner_abort';
         EXCEPTION WHEN OTHERS THEN
           NULL;
         END;
       END;
       $$;",
    )
    .await?;

    let nested_rows = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname IN ('outer_sp_job', 'inner_rolled_job') ORDER BY jobname;",
    )
    .await?;
    assert_eq!(nested_rows.row_li.len(), 1);
    assert_eq!(cell(&nested_rows, 0, 0), "outer_sp_job");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
