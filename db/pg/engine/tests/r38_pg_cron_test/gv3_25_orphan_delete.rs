//! GV3_25 regression tests: `DELETE ... RETURNING` on `cron.job_run_details`
//! projects only rows actually removed and active orphan leases stay running.

use anydb_base::now_ms;

use super::*;

fn run_row(
  job_id: u64,
  tenant_id: u64,
  fire_sec: i64,
  state: u8,
  lease_until_ms: u64,
) -> CronRunRow {
  CronRunRow {
    tenant_id,
    job_id,
    fire_sec,
    node_id: 9,
    state,
    claim_gen: 1,
    attempt: 1,
    lease_until_ms,
    finished_sec: if state == CRON_RUN_SUCCEEDED {
      fire_sec.saturating_add(1)
    } else {
      0
    },
    err_msg: None,
    engine_kind: CRON_ENGINE_PG,
    username: String::from("alice"),
    db_name: String::from("gv3_25_db"),
    command: String::from("SELECT 1"),
    job_pid: 11,
    return_message: String::from("ok"),
  }
}

#[test]
fn gv3_25_delete_returning_skips_in_flight_orphan_and_removes_expired_orphan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "gv3_25_org",
        "gv3_25_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant required")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, role)?.identity,
    );
    let sched = exec(
      &mut sess,
      "SELECT cron.schedule('gv3_25_job', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    let job_id: u64 = cell(&sched, 0, 0).parse()?;
    let base = 1_750_000_000_i64;
    let now = now_ms();
    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    let active_orphan = run_row(
      job_id,
      org.tenant_id,
      base,
      CRON_RUN_ORPHANED,
      now.saturating_add(300_000),
    );
    let completed = run_row(job_id, org.tenant_id, base + 1, CRON_RUN_SUCCEEDED, 0);
    CronRunRow::put(&mut txn, &active_orphan).await?;
    CronRunRow::put(&mut txn, &completed).await?;
    txn.commit().await?;

    let before = exec(
      &mut sess,
      "SELECT runid, status FROM cron.job_run_details ORDER BY runid",
    )
    .await?;
    assert_eq!(cell(&before, 0, 1), "running");
    assert_eq!(cell(&before, 1, 1), "succeeded");

    let deleted = exec(
      &mut sess,
      "DELETE FROM cron.job_run_details RETURNING runid, status",
    )
    .await?;
    assert_eq!(deleted.tag, "DELETE 1");
    assert_eq!(deleted.row_li.len(), 1);
    assert_eq!(cell(&deleted, 0, 0).parse::<i64>()?, base + 1);
    assert_eq!(cell(&deleted, 0, 1), "succeeded");
    let after = exec(&mut sess, "SELECT runid, status FROM cron.job_run_details").await?;
    assert_eq!(after.row_li.len(), 1);
    assert_eq!(cell(&after, 0, 0).parse::<i64>()?, base);
    assert_eq!(cell(&after, 0, 1), "running");

    let expired_fire = base + 2;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    let expired_orphan = run_row(
      job_id,
      org.tenant_id,
      expired_fire,
      CRON_RUN_ORPHANED,
      now.saturating_sub(1_000),
    );
    CronRunRow::put(&mut txn, &expired_orphan).await?;
    txn.commit().await?;

    let expired_status = exec(
      &mut sess,
      &format!("SELECT status FROM cron.job_run_details WHERE runid = {expired_fire}"),
    )
    .await?;
    assert_eq!(cell(&expired_status, 0, 0), "failed");
    let expired_deleted = exec(
      &mut sess,
      &format!(
        "DELETE FROM cron.job_run_details WHERE runid = {expired_fire} RETURNING runid, status"
      ),
    )
    .await?;
    assert_eq!(expired_deleted.tag, "DELETE 1");
    assert_eq!(expired_deleted.row_li.len(), 1);
    assert_eq!(cell(&expired_deleted, 0, 0).parse::<i64>()?, expired_fire);
    assert_eq!(cell(&expired_deleted, 0, 1), "failed");
    let remaining = exec(&mut sess, "SELECT runid FROM cron.job_run_details").await?;
    assert_eq!(remaining.row_li.len(), 1);
    assert_eq!(cell(&remaining, 0, 0).parse::<i64>()?, base);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
