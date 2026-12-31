//! GV2_31 regression tests: persistent monotonic `job_id` allocation across
//! unschedule, empty history pruning, and node restarts.

use super::*;

#[test]
fn gv2_31_unschedule_does_not_reuse_job_id_or_pollute_run_history_across_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "gv2_31_org",
        "gv2_31_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = org.tenant_id;
    let tenant = TenantId::new(org_id).ok_or("org tenant id must be non-zero")?;
    let identity = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), identity.clone());

    // 1. Schedule job A (`id_a = N`) and persist a completed run row for A.
    let sched_a = exec(
      &mut sess,
      "SELECT cron.schedule('job_a', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    let id_a: u64 = cell(&sched_a, 0, 0).parse()?;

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
        job_id: id_a,
        fire_sec: 1_750_000_000,
        tenant_id: org_id,
        node_id: 1,
        state: CRON_RUN_SUCCEEDED,
        claim_gen: 1,
        lease_until_ms: 0,
        attempt: 1,
        finished_sec: 1_750_000_002,
        err_msg: None,
        engine_kind: CRON_ENGINE_PG,
        username: String::from("alice"),
        db_name: String::from("gv2_31_db"),
        command: String::from("SELECT 1"),
        job_pid: 77,
        return_message: String::from("job_a_history"),
      },
    )
    .await?;
    txn.commit().await?;

    let runs_a = exec(
      &mut sess,
      &format!("SELECT jobid, return_message FROM cron.job_run_details WHERE jobid = {id_a}"),
    )
    .await?;
    assert_eq!(runs_a.row_li.len(), 1);
    assert_eq!(cell(&runs_a, 0, 1), "job_a_history");

    // 2. Unschedule A and schedule B; B must get `id_b > id_a` with empty run history.
    let unsched_a = exec(&mut sess, "SELECT cron.unschedule('job_a')").await?;
    assert_eq!(cell(&unsched_a, 0, 0), "t");

    let sched_b = exec(
      &mut sess,
      "SELECT cron.schedule('job_b', '0 * * * *', 'SELECT 2')",
    )
    .await?;
    let id_b: u64 = cell(&sched_b, 0, 0).parse()?;
    assert!(
      id_b > id_a,
      "job B must allocate monotonically above unscheduled max id {id_a}, got {id_b}"
    );

    let runs_b = exec(
      &mut sess,
      &format!("SELECT jobid FROM cron.job_run_details WHERE jobid = {id_b}"),
    )
    .await?;
    assert!(
      runs_b.row_li.is_empty(),
      "job B must have empty cron.job_run_details without inheriting job A's history"
    );

    // 3. Remove all remaining jobs and run rows, then restart via a fresh sibling node;
    //    scheduling job C must still allocate `id_c > id_b` without regressing.
    let unsched_b = exec(&mut sess, &format!("SELECT cron.unschedule({id_b})")).await?;
    assert_eq!(cell(&unsched_b, 0, 0), "t");
    exec(
      &mut sess,
      &format!("DELETE FROM cron.job_run_details WHERE jobid = {id_a}"),
    )
    .await?;

    let all_jobs_empty = exec(&mut sess, "SELECT jobid FROM cron.job").await?;
    assert!(all_jobs_empty.row_li.is_empty());
    let all_runs_empty = exec(&mut sess, "SELECT jobid FROM cron.job_run_details").await?;
    assert!(all_runs_empty.row_li.is_empty());

    let restarted = Rc::new(engine.clone_node(&AnyDbConfig::default())?);
    let mut restarted_sess = EmbedSqlSession::new(restarted, identity);
    let sched_c = exec(
      &mut restarted_sess,
      "SELECT cron.schedule('job_c', '15 * * * *', 'SELECT 3')",
    )
    .await?;
    let id_c: u64 = cell(&sched_c, 0, 0).parse()?;
    assert!(
      id_c > id_b,
      "job C after node restart must stay monotonic above {id_b}, got {id_c}"
    );
    let runs_c = exec(
      &mut restarted_sess,
      &format!("SELECT jobid FROM cron.job_run_details WHERE jobid = {id_c}"),
    )
    .await?;
    assert!(runs_c.row_li.is_empty());

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
