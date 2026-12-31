//! Core SQL interface alignment tests for the `pg_cron` 1.6 plugin adapter.

use anydb_pg_cron::{PgCronBackend, PgCronPlugin, delete_job_run_details};
use anydb_spi_cron::{CronAction, CronEngineKind, CronRunRecord, CronRunStatus};
use anydb_spi_plugin::PgPlugin;
use anydb_spi_type::{Datum, NodeId};

#[path = "plugin_test/manifest.rs"]
mod manifest;
#[path = "plugin_test/owner_isolation.rs"]
mod owner_isolation;
mod support;

use support::{
  TestBackend, TestHost, TestResult, block_on, bool_of, diag_of, fail, int_of, job_id, tenant,
};

const SCHEDULE_HINT: &str = "Use cron format (e.g. 5 4 * * *), or interval format '[1-59] seconds'";
const NO_UPDATES_HINT: &str =
  "You must specify at least one job attribute to change when calling alter_job";

#[test]
fn injected_clock_drives_schedule_and_alter_seconds() -> TestResult {
  let backend = TestBackend::default();
  // The adapter owns no clock: the injected backend second drives next fire times.
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(31)?;
  let mut host = TestHost::new(tenant_id, "alice", "app").superuser();

  let raw_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("clock_job"),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 1"),
    ],
    &mut host,
  )?)?;
  let job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == raw_id as u64)
    .ok_or_else(|| fail("clock job missing"))?;
  assert_eq!(job.next_fire_sec, 120);

  // Advancing the injected clock across the next second moves the job state with it.
  backend.set_now(121);
  assert_eq!(backend.now_sec(), 121);
  let _ = plugin.invoke_scalar(
    "alter_job",
    &[Datum::Int8(raw_id), Datum::Text("*/2 * * * *")],
    &mut host,
  )?;
  let job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == raw_id as u64)
    .ok_or_else(|| fail("clock job missing"))?;
  assert_eq!(job.next_fire_sec, 240);
  Ok(())
}

#[test]
fn schedule_upsert_unschedule_align_with_pg_cron() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(7)?;
  let mut host = TestHost::new(tenant_id, "alice", "app").superuser();

  // Unnamed 2-arg schedule.
  let first = int_of(plugin.invoke_scalar(
    "schedule",
    &[Datum::Text("* * * * *"), Datum::Text("SELECT 1")],
    &mut host,
  )?)?;
  assert!(first > 0);

  // The empty job name is a legal jobname upstream.
  int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text(""),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 1"),
    ],
    &mut host,
  )?)?;

  // Named schedule upserts by (jobname, username) and keeps the job id.
  let named = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("cert_scan"),
      Datum::Text("*/5 * * * *"),
      Datum::Text("worker:///ops/cert/scan"),
    ],
    &mut host,
  )?)?;
  let again = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("cert_scan"),
      Datum::Text("0 11 * * *"),
      Datum::Text("SELECT 2"),
    ],
    &mut host,
  )?)?;
  assert_eq!(again, named);
  let upserted = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == named as u64)
    .ok_or_else(|| fail("upserted job missing"))?;
  assert_eq!(upserted.expr.as_ref(), "0 11 * * *");

  // A different role scheduling the same name creates an independent job.
  let dup = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("dup_job"),
      Datum::Text("0 1 * * *"),
      Datum::Text("SELECT 1"),
    ],
    &mut host,
  )?)?;
  let dup_bob = int_of(plugin.invoke_scalar(
    "schedule_in_database",
    &[
      Datum::Text("dup_job"),
      Datum::Text("0 2 * * *"),
      Datum::Text("SELECT 2"),
      Datum::Text("ops_db"),
      Datum::Text("bob"),
      Datum::Bool(false),
    ],
    &mut host,
  )?)?;
  assert_ne!(dup_bob, dup);
  let dup_job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == dup as u64)
    .ok_or_else(|| fail("dup job missing"))?;
  assert_eq!(dup_job.expr.as_ref(), "0 1 * * *");
  assert_eq!(dup_job.action.db_name(), "app");
  assert_eq!(dup_job.username.as_ref(), "alice");
  assert!(dup_job.enabled);
  let bob_dup_job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == dup_bob as u64)
    .ok_or_else(|| fail("bob dup job missing"))?;
  assert_eq!(bob_dup_job.expr.as_ref(), "0 2 * * *");
  assert_eq!(bob_dup_job.action.db_name(), "ops_db");
  assert_eq!(bob_dup_job.username.as_ref(), "bob");
  assert!(!bob_dup_job.enabled);

  // 4-arg schedule_in_database defaults username to the caller and active to true.
  let four = int_of(plugin.invoke_scalar(
    "schedule_in_database",
    &[
      Datum::Text("db_default"),
      Datum::Text("0 3 * * *"),
      Datum::Text("VACUUM"),
      Datum::Text("ops_db"),
    ],
    &mut host,
  )?)?;
  let four_job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == four as u64)
    .ok_or_else(|| fail("4-arg job missing"))?;
  assert_eq!(four_job.username.as_ref(), "alice");
  assert_eq!(four_job.action.db_name(), "ops_db");
  assert!(four_job.enabled);

  // 6-arg schedule_in_database honors an explicit username and active flag.
  let disabled = int_of(plugin.invoke_scalar(
    "schedule_in_database",
    &[
      Datum::Text("db_disabled"),
      Datum::Text("0 4 * * *"),
      Datum::Text("SELECT 3"),
      Datum::Text("ops_db"),
      Datum::Text("bob"),
      Datum::Bool(false),
    ],
    &mut host,
  )?)?;
  let disabled_job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == disabled as u64)
    .ok_or_else(|| fail("disabled job missing"))?;
  assert_eq!(disabled_job.username.as_ref(), "bob");
  assert!(!disabled_job.enabled);

  // Unscheduling works by name and by id and reports upstream errors otherwise.
  let by_name = plugin.invoke_scalar("unschedule", &[Datum::Text("cert_scan")], &mut host)?;
  assert!(bool_of(by_name)?);
  let (_, missing_name) =
    diag_of(plugin.invoke_scalar("unschedule", &[Datum::Text("cert_scan")], &mut host))?;
  assert_eq!(
    missing_name.as_ref(),
    "could not find valid entry for job 'cert_scan'"
  );

  let by_id = plugin.invoke_scalar("unschedule", &[Datum::Int8(first)], &mut host)?;
  assert!(bool_of(by_id)?);
  let (_, missing_id) =
    diag_of(plugin.invoke_scalar("unschedule", &[Datum::Int8(first)], &mut host))?;
  assert_eq!(missing_id.as_ref(), "could not find valid entry for job 1");

  for raw in [0_i64, -2] {
    let (_, msg) = diag_of(plugin.invoke_scalar("unschedule", &[Datum::Int8(raw)], &mut host))?;
    assert_eq!(
      msg.as_ref(),
      format!("could not find valid entry for job {raw}")
    );
  }
  Ok(())
}

#[test]
fn unschedule_is_scoped_to_the_caller_and_owner() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(13)?;
  let mut admin = TestHost::new(tenant_id, "alice", "app").superuser();
  let bob_id = int_of(plugin.invoke_scalar(
    "schedule_in_database",
    &[
      Datum::Text("bob_job"),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 1"),
      Datum::Text("app"),
      Datum::Text("bob"),
    ],
    &mut admin,
  )?)?;

  // Name-based unschedule scans (jobname, username = current_user) upstream, so even
  // a superuser cannot reach another role's job by name.
  let mut alice = TestHost::new(tenant_id, "alice", "app");
  let (_, msg) =
    diag_of(plugin.invoke_scalar("unschedule", &[Datum::Text("bob_job")], &mut alice))?;
  assert_eq!(msg.as_ref(), "could not find valid entry for job 'bob_job'");

  // By id, the caller must own the row or hold DELETE on cron.job.
  let mut granted = TestHost::new(tenant_id, "alice", "app")
    .alter_grant()
    .schedule_db_grant();
  let (_, msg) = diag_of(plugin.invoke_scalar("unschedule", &[Datum::Int8(bob_id)], &mut granted))?;
  assert_eq!(msg.as_ref(), "permission denied for table job");
  assert_eq!(
    diag_of(plugin.invoke_scalar("unschedule", &[Datum::Int8(bob_id)], &mut alice))?.0,
    "42501"
  );

  // The owner can unschedule by id.
  let mut bob = TestHost::new(tenant_id, "bob", "app");
  assert!(bool_of(plugin.invoke_scalar(
    "unschedule",
    &[Datum::Int8(bob_id)],
    &mut bob
  )?)?);
  Ok(())
}

#[test]
fn schedule_errors_echo_input_with_hint() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(9)?;
  let mut host = TestHost::new(tenant_id, "alice", "app").superuser();

  let invalid = [
    "not-a-cron",
    "* * * *",
    "5 secondc",
    "50 seconds c",
    "*/0 10 * * *",
    "-1 * * * *",
    "*/-1 10 * * *",
    "*/60 10 * * *",
    "* * * 13 *",
    "* * * 0 *",
    "-1 seconds",
    "0 seconds",
    "60 seconds",
    "10000000000 seconds",
    "@restar",
  ];
  for raw in invalid {
    let (code, msg) = diag_of(plugin.invoke_scalar(
      "schedule",
      &[Datum::Text(raw), Datum::Text("SELECT 1")],
      &mut host,
    ))?;
    assert_eq!(code, "22023", "schedule `{raw}`");
    assert_eq!(
      msg.as_ref(),
      format!("invalid schedule: {raw}\nHINT: {SCHEDULE_HINT}")
    );
  }

  // Interval formats accepted by upstream ParseSchedule.
  for raw in ["1 second", " 30 sEcOnDs ", "59 seconds", "17  seconds "] {
    let scheduled = plugin.invoke_scalar(
      "schedule",
      &[Datum::Text(raw), Datum::Text("SELECT 1")],
      &mut host,
    )?;
    assert!(int_of(scheduled)? > 0, "interval `{raw}`");
  }

  // Upstream NULL argument diagnostics (elog without errcode).
  for (name, arg_li) in [
    ("schedule", vec![Datum::Null, Datum::Text("SELECT 1")]),
    ("schedule", vec![Datum::Text("* * * * *"), Datum::Null]),
    (
      "schedule",
      vec![
        Datum::Null,
        Datum::Text("* * * * *"),
        Datum::Text("SELECT 1"),
      ],
    ),
  ] {
    let (_, msg) = diag_of(plugin.invoke_scalar(name, &arg_li, &mut host))?;
    assert!(
      msg.ends_with("can not be NULL"),
      "unexpected NULL diagnostic: {msg}"
    );
  }
  Ok(())
}

#[test]
fn alter_job_aligns_with_pg_cron() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(11)?;
  let mut admin = TestHost::new(tenant_id, "alice", "app").superuser();

  let own_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("own_job"),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 1"),
    ],
    &mut admin,
  )?)?;
  let other_id = int_of(plugin.invoke_scalar(
    "schedule_in_database",
    &[
      Datum::Text("other_job"),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 1"),
      Datum::Text("app"),
      Datum::Text("bob"),
    ],
    &mut admin,
  )?)?;

  // Empty alter call.
  let (_, msg) = diag_of(plugin.invoke_scalar("alter_job", &[Datum::Int8(own_id)], &mut admin))?;
  assert_eq!(
    msg.as_ref(),
    format!("no updates specified\nHINT: {NO_UPDATES_HINT}")
  );
  assert_eq!(
    diag_of(plugin.invoke_scalar("alter_job", &[Datum::Int8(own_id)], &mut admin))?.0,
    "XX000"
  );

  // NULL job id.
  let (_, msg) = diag_of(plugin.invoke_scalar("alter_job", &[Datum::Null], &mut admin))?;
  assert_eq!(msg.as_ref(), "job_id can not be NULL");

  // Unknown job.
  let (_, msg) = diag_of(plugin.invoke_scalar(
    "alter_job",
    &[Datum::Int8(424_242), Datum::Text("0 0 * * *")],
    &mut admin,
  ))?;
  assert_eq!(
    msg.as_ref(),
    "Job 424242 does not exist or you don't own it"
  );

  // Invalid schedule echoes the input with the upstream hint.
  let (_, msg) = diag_of(plugin.invoke_scalar(
    "alter_job",
    &[Datum::Int8(own_id), Datum::Text("nope")],
    &mut admin,
  ))?;
  assert_eq!(
    msg.as_ref(),
    format!("invalid schedule: nope\nHINT: {SCHEDULE_HINT}")
  );

  // Missing target database mirrors upstream get_database_oid.
  let mut db_admin = TestHost::new(tenant_id, "alice", "app")
    .superuser()
    .with_database("app", true);
  let (code, msg) = diag_of(plugin.invoke_scalar(
    "alter_job",
    &[
      Datum::Int8(own_id),
      Datum::Null,
      Datum::Null,
      Datum::Text("missing_db"),
    ],
    &mut db_admin,
  ))?;
  assert_eq!(code, "3D000");
  assert_eq!(msg.as_ref(), "database \"missing_db\" does not exist");

  // Superuser alter succeeds and updates the stored schedule.
  let _ = plugin.invoke_scalar(
    "alter_job",
    &[Datum::Int8(own_id), Datum::Text("0 5 * * *")],
    &mut db_admin,
  )?;
  let altered = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == own_id as u64)
    .ok_or_else(|| fail("altered job missing"))?;
  assert_eq!(altered.expr.as_ref(), "0 5 * * *");

  // Non-superuser paths.
  let mut granted = TestHost::new(tenant_id, "bob", "app")
    .alter_grant()
    .with_database("app", true);
  let (_, msg) = diag_of(plugin.invoke_scalar(
    "alter_job",
    &[
      Datum::Int8(other_id),
      Datum::Null,
      Datum::Null,
      Datum::Null,
      Datum::Text("carol"),
    ],
    &mut granted,
  ))?;
  assert_eq!(msg.as_ref(), "must be superuser to alter username");

  let (_, msg) = diag_of(plugin.invoke_scalar(
    "alter_job",
    &[Datum::Int8(own_id), Datum::Text("0 6 * * *")],
    &mut granted,
  ))?;
  assert_eq!(
    msg.as_ref(),
    format!("Job {} does not exist or you don't own it", own_id)
  );

  let bob_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("bob_job"),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 1"),
    ],
    &mut granted,
  )?)?;
  let _ = plugin.invoke_scalar(
    "alter_job",
    &[Datum::Int8(bob_id), Datum::Text("0 7 * * *")],
    &mut granted,
  )?;

  // Without the EXECUTE grant the function is refused at call time.
  let mut denied = TestHost::new(tenant_id, "bob", "app");
  let (code, msg) = diag_of(plugin.invoke_scalar(
    "alter_job",
    &[Datum::Int8(bob_id), Datum::Text("0 8 * * *")],
    &mut denied,
  ))?;
  assert_eq!(code, "42501");
  assert_eq!(msg.as_ref(), "permission denied for function alter_job");
  Ok(())
}

#[test]
fn role_and_database_probes_align_with_pg_cron() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(15)?;

  let mut host = TestHost::new(tenant_id, "alice", "app")
    .superuser()
    .with_role("bob", true)
    .with_role("nologin", false)
    .with_database("app", true)
    .with_database("locked_db", false);

  let probe = |host: &mut TestHost, user: Option<Datum<'_>>, db: &'static str| {
    let mut arg_li = vec![
      Datum::Text("probe_job"),
      Datum::Text("0 11 * * *"),
      Datum::Text("VACUUM"),
    ];
    arg_li.push(Datum::Text(db));
    if let Some(user) = user {
      arg_li.push(user);
    }
    plugin.invoke_scalar("schedule_in_database", &arg_li, host)
  };

  let (_, msg) = diag_of(probe(&mut host, Some(Datum::Text("ghost")), "app"))?;
  assert_eq!(msg.as_ref(), "role \"ghost\" does not exist");

  let (_, msg) = diag_of(probe(&mut host, Some(Datum::Text("nologin")), "app"))?;
  assert_eq!(
    msg.as_ref(),
    "role \"nologin\" can not log in\nDETAIL: Jobs may only be run by roles that have the LOGIN attribute."
  );

  let (code, msg) = diag_of(probe(&mut host, None, "missing_db"))?;
  assert_eq!(code, "3D000");
  assert_eq!(msg.as_ref(), "database \"missing_db\" does not exist");

  let (_, msg) = diag_of(probe(&mut host, Some(Datum::Text("bob")), "locked_db"))?;
  assert_eq!(
    msg.as_ref(),
    "User bob does not have CONNECT privilege on locked_db"
  );

  // Non-superuser without the EXECUTE grant is refused before any probe.
  let mut denied = TestHost::new(tenant_id, "alice", "app");
  let (code, msg) = diag_of(probe(&mut denied, None, "app"))?;
  assert_eq!(code, "42501");
  assert_eq!(
    msg.as_ref(),
    "permission denied for function schedule_in_database"
  );

  // A granted non-superuser may target only databases she connects to.
  let mut granted = TestHost::new(tenant_id, "alice", "app")
    .alter_grant()
    .schedule_db_grant()
    .with_database("app", true)
    .with_database("locked_db", false);
  let scheduled = probe(&mut granted, None, "app")?;
  assert!(int_of(scheduled)? > 0);
  let (code, msg) = diag_of(probe(&mut granted, None, "locked_db"))?;
  assert_eq!(code, "XX000");
  assert_eq!(
    msg.as_ref(),
    "User alice does not have CONNECT privilege on locked_db"
  );

  // Creating a job for another role stays superuser-only.
  let (_, msg) = diag_of(probe(&mut granted, Some(Datum::Text("bob")), "app"))?;
  assert_eq!(
    msg.as_ref(),
    "must be superuser to create a job for another role"
  );
  Ok(())
}

#[test]
fn run_history_deletion_is_user_and_tenant_isolated() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(3)?;
  let mut alice_host = TestHost::new(tenant_id, "alice", "app").superuser();
  let mut bob_host = TestHost::new(tenant_id, "bob", "app").superuser();
  let alice_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("alice_job"),
      Datum::Text("* * * * *"),
      Datum::Text("INSERT INTO audit VALUES (1)"),
    ],
    &mut alice_host,
  )?)?;
  let bob_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("bob_job"),
      Datum::Text("0 0 * * *"),
      Datum::Text("INSERT INTO audit VALUES (2)"),
    ],
    &mut bob_host,
  )?)?;
  let alice_job_id = job_id(alice_id as u64)?;
  let bob_job_id = job_id(bob_id as u64)?;

  for (job, fire_sec, message) in [
    (alice_job_id, 1_000_i64, "alice-one"),
    (alice_job_id, 2_000_i64, "alice-two"),
    (bob_job_id, 1_500_i64, "bob-one"),
  ] {
    backend.push_run(CronRunRecord {
      job_id: job,
      tenant_id,
      fire_sec,
      finished_sec: fire_sec + 1,
      status: CronRunStatus::Succeeded,
      attempt: 1,
      node_id: NodeId::new(1),
      claim_gen: 1,
      err_msg: None,
      job_pid: 42,
      return_message: Box::from(message),
    });
  }

  // Non-superuser deletion prunes only runs of jobs she owns.
  let deleted = block_on(Box::pin(delete_job_run_details(
    &backend, tenant_id, "alice", false, None, None,
  )))?;
  assert_eq!(deleted, 2);
  assert_eq!(backend.runs().len(), 1);
  assert_eq!(backend.runs()[0].job_id, bob_job_id);

  // A targeted prune of someone else's job deletes nothing.
  let deleted = block_on(Box::pin(delete_job_run_details(
    &backend,
    tenant_id,
    "alice",
    false,
    Some(bob_job_id),
    None,
  )))?;
  assert_eq!(deleted, 0);

  // Superusers prune everything.
  let deleted = block_on(Box::pin(delete_job_run_details(
    &backend, tenant_id, "alice", true, None, None,
  )))?;
  assert_eq!(deleted, 1);
  assert!(backend.runs().is_empty());

  // Another tenant is never touched.
  let other = tenant(4)?;
  backend.push_run(CronRunRecord {
    job_id: alice_job_id,
    tenant_id: other,
    fire_sec: 3_000,
    finished_sec: 3_001,
    status: CronRunStatus::Succeeded,
    attempt: 1,
    node_id: NodeId::new(1),
    claim_gen: 1,
    err_msg: None,
    job_pid: 42,
    return_message: Box::from("other-tenant"),
  });
  let deleted = block_on(Box::pin(delete_job_run_details(
    &backend, tenant_id, "alice", true, None, None,
  )))?;
  assert_eq!(deleted, 0);
  assert_eq!(backend.runs().len(), 1);
  Ok(())
}

#[test]
fn superuser_probe_errors_propagate() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(9)?;
  let mut host = TestHost::new(tenant_id, "alice", "app").superuser_probe_error();
  let (code, _) = diag_of(plugin.invoke_scalar(
    "schedule",
    &[Datum::Text("* * * * *"), Datum::Text("SELECT 1")],
    &mut host,
  ))?;
  assert_eq!(code, "XX000");
  assert!(backend.jobs().is_empty());
  Ok(())
}

#[test]
fn stored_commands_route_by_engine() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(21)?;
  let mut host = TestHost::new(tenant_id, "alice", "app").superuser();

  // worker:/// commands are stored as worker actions for the worker executor.
  let worker_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("worker_job"),
      Datum::Text("* * * * *"),
      Datum::Text("worker:///ops/cert/scan"),
    ],
    &mut host,
  )?)?;
  let worker_job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == worker_id as u64)
    .ok_or_else(|| fail("worker job missing"))?;
  match &worker_job.action {
    CronAction::WorkerFn { target, .. } => assert_eq!(target.as_ref(), "ops/cert/scan"),
    other => return Err(fail(format!("expected WorkerFn, got {other:?}"))),
  }

  // Ordinary commands become PostgreSQL engine commands in the caller's database.
  let sql_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("sql_job"),
      Datum::Text("* * * * *"),
      Datum::Text("INSERT INTO t VALUES (1)"),
    ],
    &mut host,
  )?)?;
  let sql_job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == sql_id as u64)
    .ok_or_else(|| fail("sql job missing"))?;
  match &sql_job.action {
    CronAction::EngineCmd {
      engine,
      db_name,
      cmd,
    } => {
      assert_eq!(*engine, CronEngineKind::Pg);
      assert_eq!(db_name.as_ref(), "app");
      assert_eq!(cmd.as_ref(), "INSERT INTO t VALUES (1)");
    }
    other => return Err(fail(format!("expected EngineCmd, got {other:?}"))),
  }
  assert_eq!(sql_job.username.as_ref(), "alice");
  Ok(())
}
