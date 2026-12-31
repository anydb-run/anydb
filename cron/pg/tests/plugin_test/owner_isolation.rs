//! Ownership isolation tests for worker jobs and alter_job username validation.

use anydb_pg_cron::{PgCronPlugin, delete_job_run_details};
use anydb_spi_cron::{CronRunRecord, CronRunStatus};
use anydb_spi_plugin::PgPlugin;
use anydb_spi_type::{Datum, NodeId};

use super::support::{
  TestBackend, TestHost, TestResult, block_on, bool_of, diag_of, fail, int_of, job_id, tenant,
};

#[test]
fn worker_job_owner_isolation_covers_views_and_deletion() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(17)?;
  let mut alice = TestHost::new(tenant_id, "alice", "app");
  let alice_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("alice_worker"),
      Datum::Text("* * * * *"),
      Datum::Text("worker:///ops/alice/scan"),
    ],
    &mut alice,
  )?)?;
  let mut bob = TestHost::new(tenant_id, "bob", "app");
  let bob_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("bob_worker"),
      Datum::Text("* * * * *"),
      Datum::Text("worker:///ops/bob/scan"),
    ],
    &mut bob,
  )?)?;

  // Worker jobs persist their explicit owner instead of an empty username column.
  let alice_job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == alice_id as u64)
    .ok_or_else(|| fail("alice worker job missing"))?;
  assert_eq!(alice_job.username.as_ref(), "alice");
  let bob_job = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == bob_id as u64)
    .ok_or_else(|| fail("bob worker job missing"))?;
  assert_eq!(bob_job.username.as_ref(), "bob");

  // Same-tenant non-owner cannot remove another role's worker job by name or id.
  let (_, msg) =
    diag_of(plugin.invoke_scalar("unschedule", &[Datum::Text("alice_worker")], &mut bob))?;
  assert_eq!(
    msg.as_ref(),
    "could not find valid entry for job 'alice_worker'"
  );
  let (code, msg) =
    diag_of(plugin.invoke_scalar("unschedule", &[Datum::Int8(alice_id)], &mut bob))?;
  assert_eq!(code, "42501");
  assert_eq!(msg.as_ref(), "permission denied for table job");

  // Owner-visible worker run history prunes only for the owning role.
  let alice_job_id = job_id(alice_id as u64)?;
  backend.push_run(CronRunRecord {
    job_id: alice_job_id,
    tenant_id,
    fire_sec: 1_000,
    finished_sec: 1_001,
    status: CronRunStatus::Succeeded,
    attempt: 1,
    node_id: NodeId::new(1),
    claim_gen: 1,
    err_msg: None,
    job_pid: 42,
    return_message: Box::from("ok"),
  });
  let deleted = block_on(Box::pin(delete_job_run_details(
    &backend,
    tenant_id,
    "bob",
    false,
    Some(alice_job_id),
    None,
  )))?;
  assert_eq!(deleted, 0);
  let deleted = block_on(Box::pin(delete_job_run_details(
    &backend,
    tenant_id,
    "alice",
    false,
    Some(alice_job_id),
    None,
  )))?;
  assert_eq!(deleted, 1);

  // The owner can delete her own worker job by name and another owner's by id.
  assert!(bool_of(plugin.invoke_scalar(
    "unschedule",
    &[Datum::Text("alice_worker")],
    &mut alice,
  )?)?);
  assert!(bool_of(plugin.invoke_scalar(
    "unschedule",
    &[Datum::Int8(bob_id)],
    &mut bob,
  )?)?);
  Ok(())
}

#[test]
fn unschedule_by_name_deletes_only_callers_same_named_job() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(23)?;
  let mut alice = TestHost::new(tenant_id, "alice", "app");
  let mut bob = TestHost::new(tenant_id, "bob", "app");
  let alice_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("nightly"),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 1"),
    ],
    &mut alice,
  )?)?;
  let bob_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("nightly"),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 2"),
    ],
    &mut bob,
  )?)?;
  assert_ne!(alice_id, bob_id);

  assert!(bool_of(plugin.invoke_scalar(
    "unschedule",
    &[Datum::Text("nightly")],
    &mut alice,
  )?)?);
  let jobs = backend.jobs();
  assert!(
    jobs.iter().all(|job| job.job_id.get() != alice_id as u64),
    "alice's job must be removed"
  );
  let bob_job = jobs
    .into_iter()
    .find(|job| job.job_id.get() == bob_id as u64)
    .ok_or_else(|| fail("bob's same-named job must remain"))?;
  assert_eq!(bob_job.username.as_ref(), "bob");
  Ok(())
}

#[test]
fn alter_job_username_validates_login_role() -> TestResult {
  let backend = TestBackend::default();
  backend.set_now(100);
  let plugin = PgCronPlugin::from_backend(backend.clone());
  let tenant_id = tenant(19)?;
  let mut admin = TestHost::new(tenant_id, "alice", "app")
    .superuser()
    .with_role("alice", true)
    .with_role("bob", true);
  let own_id = int_of(plugin.invoke_scalar(
    "schedule",
    &[
      Datum::Text("own_job"),
      Datum::Text("* * * * *"),
      Datum::Text("SELECT 1"),
    ],
    &mut admin,
  )?)?;

  let (_, msg) = diag_of(plugin.invoke_scalar(
    "alter_job",
    &[
      Datum::Int8(own_id),
      Datum::Null,
      Datum::Null,
      Datum::Null,
      Datum::Text("ghost"),
      Datum::Null,
    ],
    &mut admin,
  ))?;
  assert_eq!(msg.as_ref(), "role \"ghost\" does not exist");

  let _ = plugin.invoke_scalar(
    "alter_job",
    &[
      Datum::Int8(own_id),
      Datum::Null,
      Datum::Null,
      Datum::Null,
      Datum::Text("bob"),
      Datum::Null,
    ],
    &mut admin,
  )?;
  let altered = backend
    .jobs()
    .into_iter()
    .find(|job| job.job_id.get() == own_id as u64)
    .ok_or_else(|| fail("altered job missing"))?;
  assert_eq!(altered.username.as_ref(), "bob");
  Ok(())
}
