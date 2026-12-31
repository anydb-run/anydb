//! IF256 regression test: `cron.job_run_details` keeps unretired orphaned runs
//! running while expired orphans surface as failed.

use super::*;

#[test]
fn if256_run_view_keeps_unretired_orphans_running() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("if256_org", "if256_db", "alice", TimeoutCeiling::default())
      .await?;
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .expect("valid tenant and role ids")
        .identity
        .clone(),
    );
    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    let now_ms = anydb_base::now_ms();
    let run_li = [
      (1, CRON_RUN_RUNNING, 5000, 0),
      (2, CRON_RUN_ORPHANED, now_ms.saturating_add(60_000), 0),
      (3, CRON_RUN_ORPHANED, now_ms.saturating_sub(1_000), 7),
      (4, CRON_RUN_FAILED, 0, 8),
      (5, CRON_RUN_SUCCEEDED, 0, 9),
    ];
    for &(fire_sec, state, lease_until_ms, finished_sec) in &run_li {
      CronRunRow::put(
        &mut txn,
        &CronRunRow {
          tenant_id: tenant.get(),
          job_id: 1,
          fire_sec,
          node_id: 9,
          state,
          lease_until_ms,
          claim_gen: 1,
          attempt: 1,
          finished_sec,
          err_msg: None,
          engine_kind: CRON_ENGINE_PG,
          username: String::new(),
          db_name: String::new(),
          command: String::new(),
          job_pid: 0,
          return_message: String::new(),
        },
      )
      .await?;
    }
    txn.commit().await?;
    let status_li = ["running", "running", "failed", "failed", "succeeded"];
    // Epoch extraction reports seconds, so the expected end_time stays in the input unit.
    for tz in ["UTC", "+05:30"] {
      exec(&mut sess, &format!("SET TimeZone = '{tz}'")).await?;
      let out = exec(
        &mut sess,
        "SELECT status, CASE WHEN end_time IS NULL THEN -1 ELSE CAST(EXTRACT(EPOCH FROM end_time) AS bigint) END, runid FROM cron.job_run_details ORDER BY runid",
      )
      .await?;
      assert_eq!(out.row_li.len(), run_li.len(), "{tz}");
      for (idx, status) in status_li.into_iter().enumerate() {
        assert_eq!(cell(&out, idx, 0), status, "{tz}");
        assert_eq!(cell(&out, idx, 2), run_li[idx].0.to_string(), "{tz}");
        let finished_sec = run_li[idx].3;
        let expected_end = if finished_sec == 0 {
          String::from("-1")
        } else {
          finished_sec.to_string()
        };
        assert_eq!(cell(&out, idx, 1), expected_end, "{tz}");
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
