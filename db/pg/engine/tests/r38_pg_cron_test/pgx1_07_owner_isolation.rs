//! PGX1_07 regression tests: worker cron jobs persist an explicit owner and
//! enforce row-level username isolation across views and unschedule.

use anydb_spi_cron::CronEngineExecutor;

use super::*;

#[test]
fn pgx1_07_worker_job_owner_isolated_from_same_tenant_role() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, alice_role) = engine
      .seed(
        "pgx1_07_org",
        "pgx1_07_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let bob_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "bob",
        false,
        CapMask::ALL,
        None,
      ))
      .await?;
    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), alice_role)?.identity,
    );
    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, bob_role)?.identity,
    );

    let alice_job = exec(
      &mut alice,
      "SELECT cron.schedule('alice_worker', '* * * * *', 'worker:///ops/alice/scan')",
    )
    .await?;
    let alice_job_id: u64 = cell(&alice_job, 0, 0).parse()?;
    let bob_job = exec(
      &mut bob,
      "SELECT cron.schedule('bob_worker', '* * * * *', 'worker:///ops/bob/scan')",
    )
    .await?;
    let bob_job_id: u64 = cell(&bob_job, 0, 0).parse()?;

    // Each non-superuser role sees only its own worker job in `cron.job`.
    let alice_jobs = exec(
      &mut alice,
      "SELECT jobid, username FROM cron.job ORDER BY jobid",
    )
    .await?;
    assert_eq!(alice_jobs.row_li.len(), 1);
    assert_eq!(cell(&alice_jobs, 0, 0).parse::<u64>()?, alice_job_id);
    assert_eq!(cell(&alice_jobs, 0, 1), "alice");
    let bob_jobs = exec(
      &mut bob,
      "SELECT jobid, username FROM cron.job ORDER BY jobid",
    )
    .await?;
    assert_eq!(bob_jobs.row_li.len(), 1);
    assert_eq!(cell(&bob_jobs, 0, 0).parse::<u64>()?, bob_job_id);
    assert_eq!(cell(&bob_jobs, 0, 1), "bob");

    // Re-scheduling the named worker job preserves its owner and active state.
    let resched = exec(
      &mut alice,
      "SELECT cron.schedule_in_database('alice_worker', '*/5 * * * *', 'worker:///ops/alice/scan', 'pgx1_07_db', 'alice', false)",
    )
    .await?;
    assert_eq!(cell(&resched, 0, 0).parse::<u64>()?, alice_job_id);
    let state = exec(
      &mut alice,
      "SELECT active, username FROM cron.job WHERE jobname = 'alice_worker'",
    )
    .await?;
    assert_eq!(cell(&state, 0, 0), "t");
    assert_eq!(cell(&state, 0, 1), "alice");

    // A same-tenant non-owner cannot delete another role's worker job by name or id.
    let by_name = try_exec(&mut bob, "SELECT cron.unschedule('alice_worker')")
      .await
      .unwrap_err();
    assert_eq!(by_name.sqlstate, SQLSTATE_INTERNAL_ERROR);
    let by_id = try_exec(&mut bob, &format!("SELECT cron.unschedule({alice_job_id})"))
      .await
      .unwrap_err();
    assert_eq!(by_id.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE);

    // The owner can delete her own worker job by name and by id.
    let own_name = exec(&mut alice, "SELECT cron.unschedule('alice_worker')").await?;
    assert_eq!(cell(&own_name, 0, 0), "t");
    let own_id = exec(&mut bob, &format!("SELECT cron.unschedule({bob_job_id})")).await?;
    assert_eq!(cell(&own_id, 0, 0), "t");
    TestResult::Ok(())
  }))?;
  Ok(())
}

#[test]
fn gv4_15_cross_role_same_name_schedule_stays_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, admin_role) = engine
      .seed(
        "gv4_15_org",
        "gv4_15_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let bob_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "bob",
        false,
        CapMask::ALL,
        None,
      ))
      .await?;
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), admin_role)?.identity,
    );
    let mut bob = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, bob_role)?.identity,
    );

    let admin_job = exec(
      &mut admin,
      "SELECT cron.schedule('nightly', '* * * * *', 'SELECT 1')",
    )
    .await?;
    let admin_id: u64 = cell(&admin_job, 0, 0).parse()?;
    let bob_job = exec(
      &mut bob,
      "SELECT cron.schedule('nightly', '* * * * *', 'ALTER ROLE bob SUPERUSER')",
    )
    .await?;
    let bob_id: u64 = cell(&bob_job, 0, 0).parse()?;
    assert_ne!(bob_id, admin_id);

    let admin_rows = exec(
      &mut admin,
      "SELECT jobid, command, username FROM cron.job WHERE jobname = 'nightly'",
    )
    .await?;
    assert_eq!(admin_rows.row_li.len(), 1);
    assert_eq!(cell(&admin_rows, 0, 0).parse::<u64>()?, admin_id);
    assert_eq!(cell(&admin_rows, 0, 1), "SELECT 1");
    assert_eq!(cell(&admin_rows, 0, 2), "admin");
    let bob_rows = exec(
      &mut bob,
      "SELECT jobid, command, username FROM cron.job WHERE jobname = 'nightly'",
    )
    .await?;
    assert_eq!(bob_rows.row_li.len(), 1);
    assert_eq!(cell(&bob_rows, 0, 0).parse::<u64>()?, bob_id);
    assert_eq!(cell(&bob_rows, 0, 1), "ALTER ROLE bob SUPERUSER");
    assert_eq!(cell(&bob_rows, 0, 2), "bob");

    let tenant = TenantId::new(org.tenant_id).ok_or("org tenant id must be non-zero")?;
    let store = KvCronStore::new(engine.kv_backend());
    let admin_id = JobId::new(admin_id).ok_or("admin job id must be non-zero")?;
    let bob_id = JobId::new(bob_id).ok_or("bob job id must be non-zero")?;
    let admin_meta = store
      .get_job(tenant, admin_id)
      .await
      .map_err(|err| err.to_string())?
      .ok_or("admin cron job missing")?;
    let bob_meta = store
      .get_job(tenant, bob_id)
      .await
      .map_err(|err| err.to_string())?
      .ok_or("bob cron job missing")?;

    let executor = engine.cron_executor(tenant);
    let outcome = executor
      .execute(&admin_meta, admin_meta.next_fire_sec)
      .await
      .map_err(|err| err.to_string())?;
    assert!(outcome.job_pid > 0);
    let err = executor
      .execute(&bob_meta, bob_meta.next_fire_sec)
      .await
      .expect_err("bob's job must fail without superuser privilege");
    let msg = err.to_string();
    assert!(
      msg.contains("permission denied") || msg.contains("42501"),
      "expected privilege error for bob job, got: {msg}"
    );

    let removed = exec(&mut bob, "SELECT cron.unschedule('nightly')").await?;
    assert_eq!(cell(&removed, 0, 0), "t");
    let remaining = exec(
      &mut admin,
      "SELECT jobid FROM cron.job WHERE jobname = 'nightly'",
    )
    .await?;
    assert_eq!(remaining.row_li.len(), 1);
    assert_eq!(
      cell(&remaining, 0, 0).parse::<u64>()?,
      admin_meta.job_id.get()
    );
    TestResult::Ok(())
  }))?;
  Ok(())
}
