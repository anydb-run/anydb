//! GV4_08 regression tests: pg_cron-compatible `cron.job_run_details` types,
//! consistent running-state filtering, ownership isolation, and paged deletion.

use anydb_base::now_ms;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::EngineCtx;
use anydb_spi_kv::KvStore;

use super::*;
use crate::probe_store::ProbeStore;

/// Asserts the effective session identity reported by SQL builtins.
async fn assert_identity<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  expected_user: &str,
  expected_super: &str,
) -> TestResult {
  let out = exec(
    session,
    "SELECT current_user, current_setting('is_superuser')",
  )
  .await?;
  assert_eq!(cell(&out, 0, 0), expected_user);
  assert_eq!(cell(&out, 0, 1), expected_super);
  Ok(())
}

struct RunRowSpec<'a> {
  job_id: u64,
  tenant_id: u64,
  fire_sec: i64,
  state: u8,
  lease_until_ms: u64,
  username: &'a str,
  finished_sec: i64,
}

fn run_row(spec: RunRowSpec<'_>) -> CronRunRow {
  CronRunRow {
    tenant_id: spec.tenant_id,
    job_id: spec.job_id,
    fire_sec: spec.fire_sec,
    node_id: 9,
    state: spec.state,
    claim_gen: 1,
    attempt: 1,
    lease_until_ms: spec.lease_until_ms,
    finished_sec: spec.finished_sec,
    err_msg: None,
    engine_kind: CRON_ENGINE_PG,
    username: String::from(spec.username),
    db_name: String::from("gv4_08_db"),
    command: String::from("SELECT 1"),
    job_pid: 42,
    return_message: String::from("ok"),
  }
}

#[test]
fn gv4_08_run_details_types_ownership_and_running_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, admin_role) = engine
      .seed(
        "gv4_08_org",
        "gv4_08_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let alice_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        db.db_id,
        "alice",
        false,
        CapMask::ALL,
        None,
      ))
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
      try_auth_lookup(org.clone(), db.clone(), bob_role)?.identity,
    );
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, admin_role)?.identity,
    );
    // Regular roles must not carry the seed superuser bypass before querying.
    assert_identity(&mut alice, "alice", "off").await?;
    assert_identity(&mut bob, "bob", "off").await?;
    assert_identity(&mut admin, "admin", "on").await?;
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant required")?;
    let now_sec = i64::try_from(now_ms() / 1000)?;
    let old_sec = now_sec - 10 * 86_400;
    let recent_sec = now_sec - 3_600;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    for row in [
      run_row(RunRowSpec {
        job_id: 11,
        tenant_id: org.tenant_id,
        fire_sec: old_sec,
        state: CRON_RUN_SUCCEEDED,
        lease_until_ms: 0,
        username: "alice",
        finished_sec: old_sec + 1,
      }),
      run_row(RunRowSpec {
        job_id: 11,
        tenant_id: org.tenant_id,
        fire_sec: recent_sec,
        state: CRON_RUN_SUCCEEDED,
        lease_until_ms: 0,
        username: "alice",
        finished_sec: recent_sec + 1,
      }),
      run_row(RunRowSpec {
        job_id: 12,
        tenant_id: org.tenant_id,
        fire_sec: old_sec + 10,
        state: CRON_RUN_SUCCEEDED,
        lease_until_ms: 0,
        username: "bob",
        finished_sec: old_sec + 11,
      }),
      run_row(RunRowSpec {
        job_id: 11,
        tenant_id: org.tenant_id,
        fire_sec: old_sec + 20,
        state: CRON_RUN_RUNNING,
        lease_until_ms: now_ms().saturating_add(300_000),
        username: "alice",
        finished_sec: 0,
      }),
      run_row(RunRowSpec {
        job_id: 11,
        tenant_id: org.tenant_id,
        fire_sec: old_sec + 30,
        state: CRON_RUN_ORPHANED,
        lease_until_ms: now_ms().saturating_sub(1_000),
        username: "alice",
        finished_sec: old_sec + 35,
      }),
    ] {
      CronRunRow::put(&mut txn, &row).await?;
    }
    txn.commit().await?;

    let visible = exec(
      &mut alice,
      "SELECT jobid, runid, job_pid, status, CAST(EXTRACT(EPOCH FROM start_time) AS bigint), CASE WHEN end_time IS NULL THEN 0 ELSE CAST(EXTRACT(EPOCH FROM end_time) AS bigint) END FROM cron.job_run_details ORDER BY runid",
    )
    .await?;
    assert_eq!(visible.row_li.len(), 4);
    assert_eq!(cell(&visible, 0, 1).parse::<i64>()?, old_sec);
    assert_eq!(cell(&visible, 0, 2), "42");
    assert_eq!(cell(&visible, 0, 3), "succeeded");
    assert_eq!(cell(&visible, 0, 4).parse::<i64>()?, old_sec);
    assert_eq!(cell(&visible, 0, 5).parse::<i64>()?, old_sec + 1);
    assert_eq!(cell(&visible, 1, 1).parse::<i64>()?, old_sec + 20);
    assert_eq!(cell(&visible, 1, 3), "running");
    assert_eq!(cell(&visible, 1, 4).parse::<i64>()?, old_sec + 20);
    assert_eq!(cell(&visible, 1, 5), "0");
    assert_eq!(cell(&visible, 2, 1).parse::<i64>()?, old_sec + 30);
    assert_eq!(cell(&visible, 2, 3), "failed");
    assert_eq!(cell(&visible, 2, 4).parse::<i64>()?, old_sec + 30);
    assert_eq!(cell(&visible, 2, 5).parse::<i64>()?, old_sec + 35);
    assert_eq!(cell(&visible, 3, 1).parse::<i64>()?, recent_sec);
    assert_eq!(cell(&visible, 3, 3), "succeeded");

    let bob_visible = exec(
      &mut bob,
      "SELECT runid, status FROM cron.job_run_details ORDER BY runid",
    )
    .await?;
    assert_eq!(bob_visible.row_li.len(), 1);
    assert_eq!(cell(&bob_visible, 0, 0).parse::<i64>()?, old_sec + 10);
    assert_eq!(cell(&bob_visible, 0, 1), "succeeded");
    let admin_visible = exec(
      &mut admin,
      "SELECT runid, username FROM cron.job_run_details ORDER BY runid",
    )
    .await?;
    assert_eq!(admin_visible.row_li.len(), 5);
    assert_eq!(cell(&admin_visible, 0, 0).parse::<i64>()?, old_sec);
    assert_eq!(cell(&admin_visible, 0, 1), "alice");
    assert_eq!(cell(&admin_visible, 1, 0).parse::<i64>()?, old_sec + 10);
    assert_eq!(cell(&admin_visible, 1, 1), "bob");
    assert_eq!(cell(&admin_visible, 2, 0).parse::<i64>()?, old_sec + 20);
    assert_eq!(cell(&admin_visible, 2, 1), "alice");
    assert_eq!(cell(&admin_visible, 3, 0).parse::<i64>()?, old_sec + 30);
    assert_eq!(cell(&admin_visible, 3, 1), "alice");
    assert_eq!(cell(&admin_visible, 4, 0).parse::<i64>()?, recent_sec);
    assert_eq!(cell(&admin_visible, 4, 1), "alice");

    // Re-check the deleting role stays a regular user right before deletion.
    assert_identity(&mut alice, "alice", "off").await?;
    let deleted = exec(
      &mut alice,
      "DELETE FROM cron.job_run_details WHERE end_time < now() - interval '7 days' RETURNING runid",
    )
    .await?;
    assert_eq!(deleted.tag, "DELETE 2");
    assert_eq!(deleted.row_li.len(), 2);
    let mut deleted_run_li = vec![
      cell(&deleted, 0, 0).parse::<i64>()?,
      cell(&deleted, 1, 0).parse::<i64>()?,
    ];
    deleted_run_li.sort_unstable();
    assert_eq!(deleted_run_li, vec![old_sec, old_sec + 30]);

    let alice_left = exec(
      &mut alice,
      "SELECT runid, status FROM cron.job_run_details ORDER BY runid",
    )
    .await?;
    assert_eq!(alice_left.row_li.len(), 2);
    assert_eq!(cell(&alice_left, 0, 0).parse::<i64>()?, old_sec + 20);
    assert_eq!(cell(&alice_left, 0, 1), "running");
    assert_eq!(cell(&alice_left, 1, 0).parse::<i64>()?, recent_sec);
    assert_eq!(cell(&alice_left, 1, 1), "succeeded");
    let bob_before = exec(&mut bob, "SELECT runid FROM cron.job_run_details").await?;
    assert_eq!(bob_before.row_li.len(), 1);
    assert_eq!(cell(&bob_before, 0, 0).parse::<i64>()?, old_sec + 10);

    let expired_bob_fire = old_sec + 40;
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
      &run_row(RunRowSpec {
        job_id: 12,
        tenant_id: org.tenant_id,
        fire_sec: expired_bob_fire,
        state: CRON_RUN_ORPHANED,
        lease_until_ms: now_ms().saturating_sub(1_000),
        username: "bob",
        finished_sec: expired_bob_fire + 5,
      }),
    )
    .await?;
    txn.commit().await?;
    let bob_status = exec(
      &mut bob,
      &format!("SELECT status FROM cron.job_run_details WHERE runid = {expired_bob_fire}"),
    )
    .await?;
    let admin_status = exec(
      &mut admin,
      &format!("SELECT status FROM cron.job_run_details WHERE runid = {expired_bob_fire}"),
    )
    .await?;
    assert_eq!(cell(&bob_status, 0, 0), "failed");
    assert_eq!(cell(&admin_status, 0, 0), cell(&bob_status, 0, 0));

    assert_identity(&mut admin, "admin", "on").await?;
    let admin_deleted = exec(
      &mut admin,
      "DELETE FROM cron.job_run_details WHERE end_time < now() - interval '7 days'",
    )
    .await?;
    assert_eq!(admin_deleted.tag, "DELETE 2");
    let bob_after = exec(&mut bob, "SELECT runid FROM cron.job_run_details").await?;
    assert!(bob_after.row_li.is_empty());
    let alice_after = exec(&mut alice, "SELECT runid FROM cron.job_run_details").await?;
    assert_eq!(alice_after.row_li.len(), 2);
    let admin_after = exec(
      &mut admin,
      "SELECT runid, username, status FROM cron.job_run_details ORDER BY runid",
    )
    .await?;
    assert_eq!(admin_after.row_li.len(), 2);
    assert_eq!(cell(&admin_after, 0, 0).parse::<i64>()?, old_sec + 20);
    assert_eq!(cell(&admin_after, 0, 1), "alice");
    assert_eq!(cell(&admin_after, 0, 2), "running");
    assert_eq!(cell(&admin_after, 1, 0).parse::<i64>()?, recent_sec);
    assert_eq!(cell(&admin_after, 1, 1), "alice");
    assert_eq!(cell(&admin_after, 1, 2), "succeeded");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv4_08_paged_delete_commits_one_bounded_transaction_per_page() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      store,
      keyspace,
      Rc::new(support::TestPlane::new()),
      &cfg,
    )?);
    let (org, db, alice_role) = engine
      .seed(
        "gv4_08_page_txn_org",
        "gv4_08_page_txn_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, alice_role)?.identity,
    );
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant required")?;
    let base = i64::try_from(now_ms() / 1000)? - 10 * 86_400;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    for idx in 0..2_500_i64 {
      let job_id = if idx < 1_300 { 77 } else { 78 };
      let fire_sec = base + idx;
      CronRunRow::put(
        &mut txn,
        &run_row(RunRowSpec {
          job_id,
          tenant_id: org.tenant_id,
          fire_sec,
          state: CRON_RUN_SUCCEEDED,
          lease_until_ms: 0,
          username: "alice",
          finished_sec: fire_sec + 1,
        }),
      )
      .await?;
    }
    txn.commit().await?;
    metric.reset();

    let deleted = exec(
      &mut alice,
      "DELETE FROM cron.job_run_details WHERE end_time < now() - interval '7 days'",
    )
    .await?;
    assert_eq!(deleted.tag, "DELETE 2500");
    let txn_cnt = metric.cron_run_delete_txn_cnt.get();
    let max_keys = metric.max_cron_run_delete_txn_keys.get();
    assert!(txn_cnt >= 3, "expected one commit per page, saw {txn_cnt}");
    assert!(
      max_keys <= 1_024,
      "one page transaction deleted {max_keys} cron_run keys"
    );
    assert!(max_keys > 0);
    let left = exec(&mut alice, "SELECT count(*) FROM cron.job_run_details").await?;
    assert_eq!(cell(&left, 0, 0), "0");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv4_08_paged_delete_and_pl_dispatch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, alice_role) = engine
      .seed(
        "gv4_08_page_org",
        "gv4_08_page_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, alice_role)?.identity,
    );
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant required")?;
    let base = 1_700_000_000_i64;
    let job_id = 77_u64;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    for idx in 0..1_205_i64 {
      let fire_sec = base + idx;
      CronRunRow::put(
        &mut txn,
        &run_row(RunRowSpec {
          job_id,
          tenant_id: org.tenant_id,
          fire_sec,
          state: CRON_RUN_SUCCEEDED,
          lease_until_ms: 0,
          username: "alice",
          finished_sec: fire_sec + 1,
        }),
      )
      .await?;
    }
    CronRunRow::put(
      &mut txn,
      &run_row(RunRowSpec {
        job_id,
        tenant_id: org.tenant_id,
        fire_sec: base + 2_000,
        state: CRON_RUN_RUNNING,
        lease_until_ms: now_ms().saturating_add(300_000),
        username: "alice",
        finished_sec: 0,
      }),
    )
    .await?;
    txn.commit().await?;

    let deleted = exec(
      &mut alice,
      &format!("DELETE FROM cron.job_run_details WHERE jobid = {job_id} RETURNING runid"),
    )
    .await?;
    assert_eq!(deleted.tag, "DELETE 1205");
    assert_eq!(deleted.row_li.len(), 1205);
    let left = exec(
      &mut alice,
      "SELECT status, runid FROM cron.job_run_details ORDER BY runid",
    )
    .await?;
    assert_eq!(left.row_li.len(), 1);
    assert_eq!(cell(&left, 0, 0), "running");
    assert_eq!(cell(&left, 0, 1).parse::<i64>()?, base + 2_000);

    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    for fire_sec in [base + 3_000, base + 3_001] {
      CronRunRow::put(
        &mut txn,
        &run_row(RunRowSpec {
          job_id,
          tenant_id: org.tenant_id,
          fire_sec,
          state: CRON_RUN_SUCCEEDED,
          lease_until_ms: 0,
          username: "alice",
          finished_sec: fire_sec + 1,
        }),
      )
      .await?;
    }
    txn.commit().await?;
    exec(
      &mut alice,
      &format!(
        "DO $$ BEGIN DELETE FROM cron.job_run_details WHERE jobid = {job_id} AND status = 'succeeded'; END $$;"
      ),
    )
    .await?;
    let left = exec(&mut alice, "SELECT status FROM cron.job_run_details").await?;
    assert_eq!(left.row_li.len(), 1);
    assert_eq!(cell(&left, 0, 0), "running");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv4_08_pl_do_cross_page_zero_match_rollback_and_readonly_view() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, alice_role) = engine
      .seed(
        "gv4_08_do_org",
        "gv4_08_do_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, alice_role)?.identity,
    );
    let tenant = TenantId::new(org.tenant_id).ok_or("non-zero tenant required")?;
    let base = 1_700_000_000_i64;
    let job_id = 77_u64;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::CRON_RUN,
      )
      .await?;
    for idx in 0..1_205_i64 {
      let fire_sec = base + idx;
      CronRunRow::put(
        &mut txn,
        &run_row(RunRowSpec {
          job_id,
          tenant_id: org.tenant_id,
          fire_sec,
          state: CRON_RUN_SUCCEEDED,
          lease_until_ms: 0,
          username: "alice",
          finished_sec: fire_sec + 1,
        }),
      )
      .await?;
    }
    CronRunRow::put(
      &mut txn,
      &run_row(RunRowSpec {
        job_id,
        tenant_id: org.tenant_id,
        fire_sec: base + 2_000,
        state: CRON_RUN_RUNNING,
        lease_until_ms: now_ms().saturating_add(300_000),
        username: "alice",
        finished_sec: 0,
      }),
    )
    .await?;
    txn.commit().await?;

    // 1. Zero-match DELETE inside DO $$ succeeds without disturbing existing rows.
    exec(
      &mut alice,
      "DO $$ BEGIN DELETE FROM cron.job_run_details WHERE jobid = 999999; END $$;",
    )
    .await?;
    let count_after_noop = exec(&mut alice, "SELECT count(*) FROM cron.job_run_details").await?;
    assert_eq!(cell(&count_after_noop, 0, 0), "1206");

    // 2. Cross-page DELETE inside BEGIN ... DO $$ ... ROLLBACK restores all rows.
    exec(&mut alice, "BEGIN").await?;
    exec(
      &mut alice,
      &format!(
        "DO $$ BEGIN DELETE FROM cron.job_run_details WHERE jobid = {job_id} AND status = 'succeeded'; END $$;"
      ),
    )
    .await?;
    let in_txn_left = exec(&mut alice, "SELECT status FROM cron.job_run_details").await?;
    assert_eq!(in_txn_left.row_li.len(), 1);
    assert_eq!(cell(&in_txn_left, 0, 0), "running");
    exec(&mut alice, "ROLLBACK").await?;
    let restored = exec(&mut alice, "SELECT count(*) FROM cron.job_run_details").await?;
    assert_eq!(cell(&restored, 0, 0), "1206");

    // 3. Cross-page DELETE (> 1024 rows) via DO $$ removes succeeded rows and keeps running.
    exec(
      &mut alice,
      &format!(
        "DO $$ BEGIN DELETE FROM cron.job_run_details WHERE jobid = {job_id} AND status = 'succeeded'; END $$;"
      ),
    )
    .await?;
    let left = exec(
      &mut alice,
      "SELECT status, runid FROM cron.job_run_details ORDER BY runid",
    )
    .await?;
    assert_eq!(left.row_li.len(), 1);
    assert_eq!(cell(&left, 0, 0), "running");
    assert_eq!(cell(&left, 0, 1).parse::<i64>()?, base + 2_000);

    // 4. Ordinary read-only view DELETE is still rejected with 0A000 (SQL and DO $$).
    exec(&mut alice, "CREATE TABLE gv4_08_base (id int PRIMARY KEY)").await?;
    exec(&mut alice, "INSERT INTO gv4_08_base VALUES (1)").await?;
    exec(
      &mut alice,
      "CREATE VIEW gv4_08_plain_view AS SELECT id FROM gv4_08_base",
    )
    .await?;
    let Err(sql_err) = try_exec(&mut alice, "DELETE FROM gv4_08_plain_view").await else {
      return Err("expected direct DELETE on read-only view to return 0A000".into());
    };
    assert_eq!(sql_err.sqlstate, anydb_pg_err::SQLSTATE_FEATURE_NOT_SUPPORTED);
    let Err(pl_err) = try_exec(
      &mut alice,
      "DO $$ BEGIN DELETE FROM gv4_08_plain_view; END $$;",
    )
    .await
    else {
      return Err("expected DO DELETE on read-only view to return 0A000".into());
    };
    assert_eq!(pl_err.sqlstate, anydb_pg_err::SQLSTATE_FEATURE_NOT_SUPPORTED);

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
