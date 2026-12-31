//! GV3_28 regression tests: `EngineCronSqlSession` resolves the job pid from its
//! own session in constant time instead of diffing a snapshot of the whole
//! `pg_stat_activity` map on every scheduled execution.

use anydb_pg_engine::PgCronSqlSession;

use super::*;

#[test]
fn gv3_28_cron_session_exec_does_not_scan_activity_map() {
  let src = include_str!("../../src/engine/cron/session_exec.rs");
  assert!(
    !src.contains("activity_map"),
    "session_exec.rs must resolve the job pid without reading the activity map"
  );
  assert!(
    !src.contains(".keys()"),
    "session_exec.rs must not walk registered pid keys on every execution"
  );
  assert!(
    !src.contains("ihash::"),
    "session_exec.rs must not build a hashed pid snapshot per execution"
  );
}

#[test]
fn gv3_28_cron_session_reports_the_pid_of_its_own_session() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "gv3_28_org",
        "gv3_28_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant required")?;
    let mut sess =
      EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org, db, role)?.identity);
    exec(&mut sess, "CREATE TABLE pid_probe (pid int NOT NULL);").await?;

    // Each execution opens its own session and must report that session's pid.
    let runner = engine.cron_sql_session(tenant);
    let mut job_pid_li = Vec::with_capacity(2);
    for _ in 0..2 {
      let outcome = runner
        .execute_sql(
          "gv3_28_db",
          "alice",
          "INSERT INTO pid_probe VALUES (pg_backend_pid());",
        )
        .await
        .map_err(|err| err.to_string())?;
      assert!(
        outcome.job_pid > 0,
        "a cron execution must report the pid of its own session"
      );
      job_pid_li.push(outcome.job_pid);
    }
    assert_ne!(
      job_pid_li[0], job_pid_li[1],
      "consecutive executions run in distinct sessions"
    );

    let rows = exec(&mut sess, "SELECT pid FROM pid_probe ORDER BY pid;").await?;
    assert_eq!(rows.row_li.len(), 2);
    let observed_li = [
      cell(&rows, 0, 0).parse::<i32>()?,
      cell(&rows, 1, 0).parse::<i32>()?,
    ];
    for pid in job_pid_li {
      assert!(
        observed_li.contains(&pid),
        "reported job pid {pid} must be the pid observed by pg_backend_pid()"
      );
    }
    Ok(())
  }))
}
