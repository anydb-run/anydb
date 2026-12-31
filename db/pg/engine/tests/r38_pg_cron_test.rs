//! End-to-end integration tests for `pg_cron`-compatible functions and system views:
//! `cron.schedule`, `cron.schedule_in_database`, `cron.unschedule`, `cron.job`,
//! `cron.job_run_details`, `worker:///path` syntax, expression validation, and tenant isolation.

use std::{error, rc::Rc};

use anydb_base::{OrgId, RoleId, TimeoutCeiling};
use anydb_cron_sched::KvCronStore;
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup,
};
use anydb_pg_err::{
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_UNDEFINED_DATABASE,
};
use anydb_rel_sys::{
  CRON_ENGINE_PG, CRON_ENGINE_WORKER, CRON_RUN_FAILED, CRON_RUN_ORPHANED, CRON_RUN_RUNNING,
  CRON_RUN_SUCCEEDED, CronEngineCmdPayload, CronJobRow, CronJobRowKey, CronRunRow, CronWireAction,
  CronWorkerFnPayload,
};
use anydb_spi_cron::{
  CronClaimReq, CronErr, CronExecOutcome, CronRunStatus, CronStore, validate_cron_job_spec,
};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::{CapMask, TenantPlaneSpi, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, Epoch, JobId, NodeId, SchemaId, TenantId};
use cron_tick::CronExpr;
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;
use support::SimEngine;

#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn pg_cron_schedule_unschedule_views_and_tenant_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org_a, db_a, role_a) = engine
      .seed(
        "cron_org_a",
        "cron_db_a",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let (org_b, db_b, role_b) = engine
      .seed("cron_org_b", "cron_db_b", "bob", TimeoutCeiling::default())
      .await?;
    let org_a_id = org_a.tenant_id;
    engine
      .ensure_database(OrgId::new(org_a.tenant_id), "ops_db", role_a.role_id)
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, role_a)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, role_b)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );

    // Invalid cron expression is rejected.
    assert!(
      try_exec(
        &mut sess_a,
        "SELECT cron.schedule('bad_job', 'not-a-cron', 'SELECT 1')",
      )
      .await
      .is_err()
    );

    // Schedule plain SQL job (2-arg form).
    let r1 = exec(
      &mut sess_a,
      "SELECT cron.schedule('*/5 * * * *', 'DELETE FROM expired_tok')",
    )
    .await?;
    let job_id_1: u64 = cell(&r1, 0, 0).parse()?;

    // Schedule worker:///path job (3-arg named form).
    let r2 = exec(
      &mut sess_a,
      "SELECT cron.schedule('cert_scan', '* * * * *', 'worker:///ops/cert/scan')",
    )
    .await?;
    let job_id_2: u64 = cell(&r2, 0, 0).parse()?;
    assert_ne!(job_id_1, job_id_2);

    // Schedule into an explicit database.
    let r3 = exec(
      &mut sess_a,
      "SELECT cron.schedule_in_database('nightly_cleanup', '0 3 * * *', 'VACUUM', 'ops_db')",
    )
    .await?;
    let job_id_3: u64 = cell(&r3, 0, 0).parse()?;
    // A missing target database reports 3D000 from the SPI sys-view probe.
    let missing_db = try_exec(
      &mut sess_a,
      "SELECT cron.schedule_in_database('ghost_db_job', '0 3 * * *', 'SELECT 1', 'no_such_db')",
    )
    .await
    .unwrap_err();
    assert_eq!(missing_db.sqlstate, SQLSTATE_UNDEFINED_DATABASE);

    // Re-scheduling an existing named job updates it in place (same jobid).
    let r2_upd = exec(
      &mut sess_a,
      "SELECT cron.schedule('cert_scan', '*/2 * * * *', 'worker:///ops/cert/scan')",
    )
    .await?;
    assert_eq!(cell(&r2_upd, 0, 0).parse::<u64>()?, job_id_2);

    // `cron.job` exposes all 3 jobs for tenant A with exact columns.
    let jobs_a = exec(
      &mut sess_a,
      "SELECT jobid, schedule, command, database, active, jobname FROM cron.job ORDER BY jobid",
    )
    .await?;
    assert_eq!(jobs_a.row_li.len(), 3);
    assert_eq!(cell(&jobs_a, 1, 1), "*/2 * * * *");
    assert_eq!(cell(&jobs_a, 1, 2), "worker:///ops/cert/scan");
    assert_eq!(cell(&jobs_a, 1, 5), "cert_scan");
    assert_eq!(cell(&jobs_a, 2, 3), "ops_db");

    // Tenant B sees zero jobs from tenant A.
    let jobs_b = exec(&mut sess_b, "SELECT jobid FROM cron.job").await?;
    assert!(jobs_b.row_li.is_empty());

    // Record a run detail row and inspect `cron.job_run_details`.
    let tenant = TenantId::new(org_a_id).ok_or("org tenant id must be non-zero")?;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    CronRunRow::put(
      &mut txn,
      &CronRunRow {
        job_id: job_id_2,
        fire_sec: 1_700_000_000,
        tenant_id: org_a_id,
        node_id: 0,
        state: CRON_RUN_SUCCEEDED,
        claim_gen: 1,
        lease_until_ms: 0,
        attempt: 1,
        finished_sec: 1_700_000_001,
        err_msg: None,
        engine_kind: CRON_ENGINE_WORKER,
        username: String::from("alice"),
        db_name: String::from("cron_db_a"),
        command: String::from("worker:///ops/cert/scan"),
        job_pid: 42,
        return_message: String::from("ok"),
      },
    )
    .await?;
    txn.commit().await?;
    let runs_a = exec(
      &mut sess_a,
      "SELECT jobid, runid, status, return_message, CAST(EXTRACT(EPOCH FROM start_time) AS bigint), CAST(EXTRACT(EPOCH FROM end_time) AS bigint) FROM cron.job_run_details",
    )
    .await?;
    assert_eq!(runs_a.row_li.len(), 1);
    assert_eq!(cell(&runs_a, 0, 0).parse::<u64>()?, job_id_2);
    assert_eq!(cell(&runs_a, 0, 1).parse::<i64>()?, 1_700_000_000);
    assert_eq!(cell(&runs_a, 0, 2), "succeeded");
    assert_eq!(cell(&runs_a, 0, 3), "ok");
    assert_eq!(cell(&runs_a, 0, 4).parse::<i64>()?, 1_700_000_000);
    assert_eq!(cell(&runs_a, 0, 5).parse::<i64>()?, 1_700_000_001);
    let runs_b = exec(&mut sess_b, "SELECT jobid FROM cron.job_run_details").await?;
    assert!(runs_b.row_li.is_empty());

    // Unschedule by id and by name.
    let u1 = exec(&mut sess_a, &format!("SELECT cron.unschedule({job_id_1})")).await?;
    assert_eq!(cell(&u1, 0, 0), "t");
    let u2 = exec(&mut sess_a, "SELECT cron.unschedule('cert_scan')").await?;
    assert_eq!(cell(&u2, 0, 0), "t");
    let u3 = try_exec(&mut sess_a, "SELECT cron.unschedule('nonexistent')")
      .await
      .unwrap_err();
    assert_eq!(u3.sqlstate, SQLSTATE_INTERNAL_ERROR);

    let rem = exec(&mut sess_a, "SELECT jobid FROM cron.job").await?;
    assert_eq!(rem.row_li.len(), 1);
    assert_eq!(cell(&rem, 0, 0).parse::<u64>()?, job_id_3);

    // Direct EXISTS and scalar subqueries over system views return real values.
    let exists_db = exec(
      &mut sess_a,
      "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'ops_db')",
    )
    .await?;
    assert_eq!(cell(&exists_db, 0, 0), "t");
    let absent_db = exec(
      &mut sess_a,
      "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'no_such_db')",
    )
    .await?;
    assert_eq!(cell(&absent_db, 0, 0), "f");
    let can_login = exec(
      &mut sess_a,
      "SELECT COALESCE((SELECT rolcanlogin FROM pg_roles WHERE rolname = 'alice'), false)",
    )
    .await?;
    assert_eq!(cell(&can_login, 0, 0), "t");
    let absent_role = exec(
      &mut sess_a,
      "SELECT COALESCE((SELECT rolcanlogin FROM pg_roles WHERE rolname = 'ghost'), false)",
    )
    .await?;
    assert_eq!(cell(&absent_role, 0, 0), "f");

    // Explicit username validation exercises the pg_roles scalar subquery in SPI.
    let named_role_job = exec(
      &mut sess_a,
      "SELECT cron.schedule_in_database('named_role_job', '0 4 * * *', 'SELECT 1', 'ops_db', 'alice')",
    )
    .await?;
    let named_role_job_id: u64 = cell(&named_role_job, 0, 0).parse()?;
    let ghost_role = try_exec(
      &mut sess_a,
      "SELECT cron.schedule_in_database('ghost_role_job', '0 4 * * *', 'SELECT 1', 'ops_db', 'ghost')",
    )
    .await
    .unwrap_err();
    assert_eq!(ghost_role.sqlstate, SQLSTATE_INTERNAL_ERROR);
    let u4 = exec(
      &mut sess_a,
      &format!("SELECT cron.unschedule({named_role_job_id})"),
    )
    .await?;
    assert_eq!(cell(&u4, 0, 0), "t");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rel_cron_store_over_1024_jobs_list_and_unschedule_parity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "cron_1024_org",
        "cron_1024_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );

    // Schedule 1050 unnamed jobs (>1024) plus a named tail job so RelCronStore::list_job
    // must traverse all pages without truncating at 1024.
    for idx in 0..1050_usize {
      let _ = exec(
        &mut sess,
        &format!("SELECT cron.schedule('* * * * *', 'SELECT {idx}')"),
      )
      .await?;
    }
    let tail_1 = exec(
      &mut sess,
      "SELECT cron.schedule('tail_1051', '0 4 * * *', 'SELECT 1051')",
    )
    .await?;
    let tail_id: u64 = cell(&tail_1, 0, 0).parse()?;

    // Re-scheduling by name must look up all >1024 jobs via RelCronStore::list_job and reuse tail_id.
    let tail_2 = exec(
      &mut sess,
      "SELECT cron.schedule('tail_1051', '5 4 * * *', 'SELECT 1052')",
    )
    .await?;
    assert_eq!(cell(&tail_2, 0, 0).parse::<u64>()?, tail_id);

    let all_jobs = exec(&mut sess, "SELECT jobid FROM cron.job ORDER BY jobid").await?;
    assert_eq!(all_jobs.row_li.len(), 1051);
    assert_eq!(cell(&all_jobs, 1050, 0).parse::<u64>()?, tail_id);

    // Unschedule by name at index >1024 must succeed.
    let removed = exec(&mut sess, "SELECT cron.unschedule('tail_1051')").await?;
    assert_eq!(cell(&removed, 0, 0), "t");
    let after_jobs = exec(&mut sess, "SELECT count(*) FROM cron.job").await?;
    assert_eq!(cell(&after_jobs, 0, 0), "1050");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pg_cron_store_claim_and_complete_run_state_machine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "cron_run_org",
        "cron_run_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let kv = engine.kv_backend();
    let org_id = org.tenant_id;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );
    let sched = exec(
      &mut sess,
      "SELECT cron.schedule('state_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    let job_id: u64 = cell(&sched, 0, 0).parse()?;
    let tenant = TenantId::new(org_id).ok_or("org tenant id must be non-zero")?;
    let job = JobId::new(job_id).ok_or("scheduled job id must be non-zero")?;
    let read_txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await?;
    let job_row = CronJobRow::get(
      &read_txn,
      &CronJobRowKey {
        tenant_id: org_id,
        job_id,
      },
    )
    .await?
    .ok_or("scheduled cron job row missing")?;
    read_txn.rollback().await?;
    let store = KvCronStore::new(kv);
    let fire_sec = job_row.next_fire_sec;
    let claim = store
      .claim_due(CronClaimReq {
        tenant_id: tenant,
        job_id: job,
        fire_sec,
        next_fire_sec: fire_sec + 300,
        now_ms: 1_700_000_200_000,
        lease_ms: 300_000,
        owner_node: NodeId::new(1),
        owner_epoch: Epoch::new(job_row.owner_epoch),
      })
      .await
      .map_err(|err| err.to_string())?
      .ok_or("due cron job must be claimable")?;
    let running = exec(
      &mut sess,
      "SELECT status, CASE WHEN end_time IS NULL THEN 1 ELSE 0 END, CAST(EXTRACT(EPOCH FROM start_time) AS bigint) FROM cron.job_run_details",
    )
    .await?;
    assert_eq!(running.row_li.len(), 1);
    assert_eq!(cell(&running, 0, 0), "running");
    assert_eq!(cell(&running, 0, 1), "1");
    assert_eq!(cell(&running, 0, 2).parse::<i64>()?, fire_sec);
    store
      .complete_run_with_outcome(
        &claim,
        1_700_000_203,
        CronRunStatus::Succeeded,
        CronExecOutcome {
          job_pid: 11,
          return_message: Box::from("done"),
        },
      )
      .await
      .map_err(|err| err.to_string())?;

    let details = exec(
      &mut sess,
      "SELECT status, return_message, CAST(EXTRACT(EPOCH FROM start_time) AS bigint), CAST(EXTRACT(EPOCH FROM end_time) AS bigint) FROM cron.job_run_details",
    )
    .await?;
    assert_eq!(details.row_li.len(), 1);
    assert_eq!(cell(&details, 0, 0), "succeeded");
    assert_eq!(cell(&details, 0, 1), "done");
    assert_eq!(cell(&details, 0, 2).parse::<i64>()?, fire_sec);
    assert_eq!(cell(&details, 0, 3).parse::<i64>()?, 1_700_000_203);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn ur7_06_sql_registration_persists_first_matching_day() -> TestResult {
  // The executor clock is local to this runtime. Midnight is excluded by next_fire_sec.
  const BASE: u64 = 1_767_225_600;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("cron_ur7", "cron_dates", "alice", TimeoutCeiling::default())
      .await?;
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone(),
    );
    for (expr, first_day) in [
      ("0 0 */2 * 1", 4),
      ("0 0 5 * */2", 35),
      ("0 0 1-31/2 * 1", 2),
    ] {
      for schedule in [expr.to_owned(), format!("0 {expr}")] {
        try_set_wall_clock_us(BASE * 1_000_000).expect("mock executor clock");
        let result = exec(
          &mut sess,
          &format!("SELECT cron.schedule('{schedule}', 'SELECT 1')"),
        )
        .await?;
        let key = CronJobRowKey {
          tenant_id: tenant.get(),
          job_id: cell(&result, 0, 0).parse()?,
        };
        let txn = engine
          .rel_catalog()
          .begin(
            tenant,
            DatabaseId::new(0),
            SchemaId::new(0),
            sys_table_id::CRON_JOB,
          )
          .await?;
        let row = CronJobRow::get(&txn, &key)
          .await?
          .ok_or("missing cron job")?;
        txn.rollback().await?;
        assert_eq!(row.expr, schedule);
        assert_eq!(
          row.next_fire_sec,
          i64::try_from(BASE)? + first_day * 86_400,
          "{schedule}"
        );
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn bytea_hex(bytes: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(bytes.len() * 2 + 2);
  out.push_str("\\x");
  for &b in bytes {
    out.push(HEX[(b >> 4) as usize] as char);
    out.push(HEX[(b & 0x0f) as usize] as char);
  }
  out
}

#[test]
fn if266_rv3_04_row_validation_rejects_bad_inputs_and_persists_valid_actions() -> TestResult {
  const BASE: u64 = 1_767_225_600;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Two-arg spec validator rejects empty names and invalid expressions without identity args.
    for blank in ["", "   "] {
      assert!(matches!(validate_cron_job_spec(blank, "* * * * *"), Err(CronErr::InvalidParam(_))));
    }
    assert!(matches!(validate_cron_job_spec("bad_expr", "not-a-cron"), Err(CronErr::InvalidExpr(_))));
    assert!(validate_cron_job_spec("ok_expr", "*/5 * * * *").is_ok());

    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let root_meta = engine
      .tenant_plane()
      .bootstrap_root(EngineMask::one(EngineId::PG).unwrap_or_default())
      .await?;
    let root_org = OrgId::new(root_meta.tenant_id);
    let root_db = engine
      .ensure_database(root_org, "sys_db", RoleId::new(1))
      .await?;
    let root_role = engine
      .create_role(CreateRoleSpec::login(
        root_org,
        root_db.db_id,
        "root_cron",
        true,
        CapMask::ALL,
        None,
      ))
      .await?;
    let mut root_sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(root_meta, root_db, root_role)
        .expect("root auth lookup")
        .identity,
    );

    let (org, db, role) = engine
      .seed("if266_org", "if266_db", "alice", TimeoutCeiling::default())
      .await?;
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant")?;
    engine
      .ensure_database(OrgId::new(org.tenant_id), "ops_db", role.role_id)
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("auth lookup")
        .identity,
    );

    // 2. Schedule valid SQL and worker jobs at pinned wall clock time.
    try_set_wall_clock_us(BASE * 1_000_000).expect("mock executor clock");
    let sql_res = exec(
      &mut sess,
      "SELECT cron.schedule('valid_sql', '*/5 * * * *', 'SELECT 42')",
    )
    .await?;
    let sql_job_id: u64 = cell(&sql_res, 0, 0).parse()?;

    try_set_wall_clock_us(BASE * 1_000_000).expect("mock executor clock");
    let worker_res = exec(
      &mut sess,
      "SELECT cron.schedule_in_database('valid_worker', '15 2 * * *', 'worker:///ops/cert/scan', 'ops_db')",
    )
    .await?;
    let worker_job_id: u64 = cell(&worker_res, 0, 0).parse()?;

    // 3. Blank names in SQL cron.schedule are rejected pre-commit with zero residual rows.
    for blank in ["", "   "] {
      let err = try_exec(
        &mut sess,
        &format!("SELECT cron.schedule('{blank}', '* * * * *', 'SELECT 1')"),
      )
      .await
      .unwrap_err();
      assert_eq!(err.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
    }

    // 4. ControlPlaneOnly rejects every direct DML mutation for both tenant and root sessions.
    let valid_wire = CronWireAction::EngineCmd(CronEngineCmdPayload {
      engine_kind: CRON_ENGINE_PG,
      db_name: String::from("if266_db"),
      username: String::new(),
      cmd: String::from("SELECT 9"),
    })
    .encode();
    let valid_hex = bytea_hex(&valid_wire);
    let truncated_hex = bytea_hex(&valid_wire[..valid_wire.len() - 2]);
    let bad_ver_hex = bytea_hex(b"CRA\x09corrupt");
    let tid = tenant.get();

    let insert_sql = |jid: u64, row_tid: u64, name: &str, expr: &str, act_hex: &str| {
      format!(
        "INSERT INTO anydb.cron_job \
         (job_id, tenant_id, name, expr, tz_offset_sec, action, enabled, next_fire_sec, owner_epoch, lease_until_ms, created_ms, updated_ms, engine_kind, username, db_name, command) \
         VALUES ({jid}, {row_tid}, '{name}', '{expr}', 0, '{act_hex}'::bytea, true, 1767225900, 1, 0, 1, 1, {CRON_ENGINE_PG}, '', 'if266_db', 'SELECT 9')"
      )
    };

    for (label, use_root, sql) in [
      ("tenant valid row", false, insert_sql(9007, tid, "direct_denied", "* * * * *", &valid_hex)),
      ("root valid row", true, insert_sql(9008, tid, "root_denied", "* * * * *", &valid_hex)),
      ("root zero tenant", true, insert_sql(9002, 0, "z_ten", "* * * * *", &valid_hex)),
      ("bad action version", false, insert_sql(9005, tid, "bad_ver", "* * * * *", &bad_ver_hex)),
      ("truncated action", false, insert_sql(9006, tid, "trunc", "* * * * *", &truncated_hex)),
    ] {
      let target_sess = if use_root { &mut root_sess } else { &mut sess };
      let err = try_exec(target_sess, &sql).await.unwrap_err();
      assert_eq!(
        err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "{label}: {}",
        err.message
      );
    }

    // Zero residual rows remain from any rejected direct DML attempt.
    let listed = exec(&mut sess, "SELECT jobid FROM cron.job ORDER BY jobid").await?;
    assert_eq!(listed.row_li.len(), 2);
    let mut expected_id_li = [sql_job_id, worker_job_id];
    expected_id_li.sort_unstable();
    for (idx, expected_id) in expected_id_li.iter().enumerate() {
      assert_eq!(cell(&listed, idx, 0).parse::<u64>()?, *expected_id);
    }

    // 5. Reopen a sibling node over the same backing KV and verify scheduler-side row decode,
    //    exact action bytes, and trigger timestamp parity.
    let reopened = Rc::new(engine.clone_node(&AnyDbConfig::default())?);
    let txn = reopened
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_JOB,
      )
      .await?;

    for (jid, expected_wire, expected_kind, expected_user, expected_db, expected_cmd) in [
      (
        sql_job_id,
        CronWireAction::EngineCmd(CronEngineCmdPayload {
          engine_kind: CRON_ENGINE_PG,
          db_name: String::from("if266_db"),
          username: String::from("alice"),
          cmd: String::from("SELECT 42"),
        }),
        CRON_ENGINE_PG,
        "alice",
        "if266_db",
        "SELECT 42",
      ),
      (
        worker_job_id,
        CronWireAction::WorkerFn(CronWorkerFnPayload {
          target: String::from("ops/cert/scan"),
          payload: Vec::new(),
        }),
        CRON_ENGINE_WORKER,
        "alice",
        "",
        "worker:///ops/cert/scan",
      ),
    ] {
      let row = CronJobRow::get(
        &txn,
        &CronJobRowKey {
          tenant_id: tid,
          job_id: jid,
        },
      )
      .await?
      .ok_or("missing persisted cron job after reopen")?;
      assert!(JobId::new(row.job_id).is_some());
      assert!(TenantId::new(row.tenant_id).is_some());
      assert_eq!(row.action, expected_wire.encode());
      assert_eq!(CronWireAction::decode(&row.action)?, expected_wire);
      assert_eq!(row.engine_kind, expected_kind);
      assert_eq!(row.username, expected_user);
      assert_eq!(row.db_name, expected_db);
      assert_eq!(row.command, expected_cmd);
      let expected_fire =
        CronExpr::parse(&row.expr)?.next_fire_sec(i64::try_from(BASE)?, row.tz_offset_sec)?;
      assert_eq!(row.next_fire_sec, expected_fire);
    }
    txn.rollback().await?;

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[path = "r38_pg_cron_test/cr1_04.rs"]
mod cr1_04;
#[path = "r38_pg_cron_test/cron_bounds.rs"]
mod cron_bounds;
#[path = "r38_pg_cron_test/gv2_31_monotonic_job_id.rs"]
mod gv2_31_monotonic_job_id;
#[path = "r38_pg_cron_test/gv3_25_orphan_delete.rs"]
mod gv3_25_orphan_delete;
#[path = "r38_pg_cron_test/gv3_26_savepoint_replay.rs"]
mod gv3_26_savepoint_replay;
#[path = "r38_pg_cron_test/gv3_28_cron_session_exec.rs"]
mod gv3_28_cron_session_exec;
#[path = "r38_pg_cron_test/gv4_08_run_details_delete.rs"]
mod gv4_08_run_details_delete;
#[path = "r38_pg_cron_test/if256_run_view.rs"]
mod if256_run_view;
#[path = "r38_pg_cron_test/pgx1_07_owner_isolation.rs"]
mod pgx1_07_owner_isolation;
