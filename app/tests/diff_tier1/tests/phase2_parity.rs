//! Phase II PG 19 differential, catalog, isolation and transaction parity checks.
//!
//! Covers every Issue 45 Phase II verification item end to end through [`EmbedSqlSession`],
//! [`SecurityBarrier`] and the stateless global id allocator.

mod test_support;

use std::rc::Rc;

use anydb_autoid::{AutoIdCfg, KvAutoIdStore, SysIdAllocator};
use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_diff_tier1::{column_li, execute, text_row_li, value};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, CreateRoleSpec, auth::try_auth_lookup};
use anydb_pg_proto::{AuthLookup, DecodeBuf, FormatCode, encode_datum_typed};
use anydb_plan::rls::{RlsExpr, SecurityBarrier};
use anydb_spi_tenant::{CapMask, SessionIdentity};
use anydb_spi_type::SqlType;
use hio::MockRuntime;
use test_support::TestError;

type TestResult = Result<(), TestError>;

/// Opens a mock engine and default superuser login for Phase II parity tests.
async fn new_seed() -> Result<
  (
    Rc<test_support::MockEngine>,
    SessionIdentity,
    AuthLookup,
    anydb_tenant::TenantMeta,
    anydb_catalog::DatabaseMeta,
  ),
  TestError,
> {
  let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("phase2", "phase2_db", "alice", TimeoutCeiling::default())
    .await?;
  let lookup = try_auth_lookup(org.clone(), database.clone(), role)
    .expect("auth lookup requires non-zero tenant and role ids");
  let auth = lookup.identity.clone();
  Ok((Rc::clone(&engine), auth, lookup, org, database))
}

/// Executes one SQL statement and returns its completion tag, column names and text rows.
async fn run(
  session: &mut test_support::MockSession,
  sql: &str,
) -> Result<(String, Vec<String>, Vec<Vec<String>>), TestError> {
  let out = value(execute(session, sql).await)?;
  let col_li = column_li(&out);
  let row_li = text_row_li(&out);
  Ok((out.tag, col_li, row_li))
}

/// Executes one statement that is expected to succeed.
async fn exec_ok(session: &mut test_support::MockSession, sql: &str) -> Result<(), TestError> {
  let _ = value(execute(session, sql).await)?;
  Ok(())
}

#[test]
fn pg19_timestamptz_and_catalog_view_match_contract() -> TestResult {
  // PG 19 wire text format appends `+00` for UTC timestamps.
  let mut decoder = DecodeBuf::new();
  let ts_datum = decoder.decode(
    SqlType::TimestampTz,
    FormatCode::Text,
    b"2026-01-02 03:04:05+00",
  )?;
  let mut encoded = Vec::new();
  encode_datum_typed(
    SqlType::TimestampTz,
    ts_datum,
    FormatCode::Text,
    &mut encoded,
  )?;
  let text = String::from_utf8(encoded)?;
  assert!(text.ends_with("+00"), "expected +00 suffix, got {text}");

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, auth, _lookup, ..) = new_seed().await?;
    let mut session = test_support::MockSession::new(engine, auth);

    let (_, _, ts_row_li) =
      run(&mut session, "SELECT '2026-01-02 03:04:05+00'::timestamptz").await?;
    assert_eq!(ts_row_li.len(), 1);
    assert!(
      ts_row_li[0][0].ends_with("+00"),
      "SQL timestamptz cast must end in +00: {:?}",
      ts_row_li
    );

    exec_ok(
      &mut session,
      "CREATE TABLE nn_tbl (id int8 PRIMARY KEY, label text NOT NULL)",
    )
    .await?;

    let (_, ssl_col_li, _) = run(
      &mut session,
      "SELECT pid, ssl, version, cipher FROM pg_stat_ssl",
    )
    .await?;
    assert_eq!(ssl_col_li, vec!["pid", "ssl", "version", "cipher"]);

    let (_, slot_col_li, _) = run(
      &mut session,
      "SELECT slot_name, plugin, slot_type, active FROM pg_replication_slots",
    )
    .await?;
    assert_eq!(
      slot_col_li,
      vec!["slot_name", "plugin", "slot_type", "active"]
    );

    let (_, _, nn_row_li) = run(
      &mut session,
      "SELECT conname, contype FROM pg_constraint WHERE contype = 'n' ORDER BY conname",
    )
    .await?;
    assert!(
      !nn_row_li.is_empty(),
      "pg_constraint(contype='n') must expose NOT NULL constraints"
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn subquery_grouping_set_returning_old_new_and_lock_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, auth, _lookup, ..) = new_seed().await?;
    let mut session = test_support::MockSession::new(engine, auth);

    exec_ok(
      &mut session,
      "CREATE TABLE dept (id int8 PRIMARY KEY, name text NOT NULL)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE emp (id int8 PRIMARY KEY, dept_id int8 NOT NULL, salary int8 NOT NULL)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO dept VALUES (1, 'eng'), (2, 'ops')").await?;
    exec_ok(
      &mut session,
      "INSERT INTO emp VALUES (10, 1, 100), (11, 1, 200), (12, 2, 150)",
    )
    .await?;

    let (_, _, in_row_li) = run(
      &mut session,
      "SELECT name FROM dept WHERE id IN (SELECT dept_id FROM emp WHERE salary >= 200) ORDER BY id",
    )
    .await?;
    assert_eq!(in_row_li, vec![vec!["eng"]]);

    let (_, _, exists_row_li) = run(
      &mut session,
      "SELECT name FROM dept d WHERE EXISTS (SELECT 1 FROM emp e WHERE e.dept_id = d.id AND e.salary = 150) ORDER BY id",
    )
    .await?;
    assert_eq!(exists_row_li, vec![vec!["ops"]]);

    let (_, _, lat_row_li) = run(
      &mut session,
      "SELECT d.name, top_e.salary FROM dept d, LATERAL (SELECT salary FROM emp e WHERE e.dept_id = d.id ORDER BY e.salary DESC LIMIT 1) top_e ORDER BY d.id",
    )
    .await?;
    assert_eq!(
      lat_row_li,
      vec![vec!["eng", "200"], vec!["ops", "150"]]
    );

    let (_, _, gs_row_li) = run(
      &mut session,
      "SELECT dept_id, sum(salary) FROM emp GROUP BY GROUPING SETS ((dept_id), ()) ORDER BY dept_id",
    )
    .await?;
    assert_eq!(gs_row_li.len(), 3);

    let (_, _, ret_row_li) = run(
      &mut session,
      "UPDATE emp SET salary = 250 WHERE id = 11 RETURNING WITH (OLD AS o, NEW AS n) o.salary, n.salary",
    )
    .await?;
    assert_eq!(ret_row_li, vec![vec!["200", "250"]]);

    // Non-lock query must complete cleanly even with a 1ms lock_timeout.
    exec_ok(&mut session, "SET lock_timeout = '1ms'").await?;
    let (_, _, select_row_li) = run(&mut session, "SELECT salary FROM emp WHERE id = 11").await?;
    assert_eq!(select_row_li, vec![vec!["250"]]);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn rls_restrictive_policy_and_security_barrier_leakproof_check() -> TestResult {
  // Unit-level barrier contract: leakproof predicates push down while non-leakproof ones stay local.
  let policy = RlsExpr::and_li(vec![
    RlsExpr::pred("owner = 'bob'", true),
    RlsExpr::pred("NOT secret", true),
  ]);
  let barrier = SecurityBarrier::new(&policy);
  assert!(!barrier.barrier);

  let non_leakproof_plan = barrier.plan_user(RlsExpr::pred("1 / id > 0", false));
  assert!(non_leakproof_plan.barrier);
  assert_eq!(non_leakproof_plan.policy_local, RlsExpr::True);
  assert_ne!(non_leakproof_plan.user_local, RlsExpr::True);

  let leakproof_plan = barrier.plan_user(RlsExpr::pred("id > 0", true));
  assert!(!leakproof_plan.barrier);
  assert_eq!(leakproof_plan.policy_local, RlsExpr::True);
  assert_eq!(leakproof_plan.user_local, RlsExpr::True);

  // SQL-level RLS permissive + RESTRICTIVE policy evaluation.
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, auth, _lookup, org, database) = new_seed().await?;
    let mut owner_session = test_support::MockSession::new(Rc::clone(&engine), auth);

    exec_ok(
      &mut owner_session,
      "CREATE TABLE rls_doc (id int8 PRIMARY KEY, owner text, secret bool)",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "INSERT INTO rls_doc VALUES (1, 'bob', false), (2, 'alice', false), (3, 'bob', true)",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "ALTER TABLE rls_doc ENABLE ROW LEVEL SECURITY",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "CREATE POLICY p_bob ON rls_doc FOR SELECT USING (owner = 'bob')",
    )
    .await?;
    exec_ok(
      &mut owner_session,
      "CREATE POLICY r_public ON rls_doc AS RESTRICTIVE FOR SELECT USING (NOT secret)",
    )
    .await?;

    let bob_role = engine
      .create_role(CreateRoleSpec::login(
        OrgId::new(org.tenant_id),
        database.db_id,
        "bob",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    exec_ok(&mut owner_session, "GRANT SELECT ON rls_doc TO bob").await?;
    let bob_lookup = try_auth_lookup(org.clone(), database.clone(), bob_role)
      .expect("auth lookup requires non-zero tenant and role ids");
    let mut bob_session =
      test_support::MockSession::new(Rc::clone(&engine), bob_lookup.identity.clone());

    let (_, _, bob_row_li) = run(&mut bob_session, "SELECT id FROM rls_doc ORDER BY id").await?;
    assert_eq!(bob_row_li, vec![vec!["1"]]);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn stateless_id_allocator_allocates_disjoint_ids() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let backend_a = cluster.scoped_by_name("anydb")?;
    let backend_b = cluster.scoped_by_name("anydb")?;
    let alloc_a = SysIdAllocator::new(KvAutoIdStore::new(backend_a), AutoIdCfg::default())?;
    let alloc_b = SysIdAllocator::new(KvAutoIdStore::new(backend_b), AutoIdCfg::default())?;

    let mut seen_a = Vec::new();
    for _ in 0..32 {
      let next_id = alloc_a
        .next_phys_table_id(0, TimeoutBudget::empty())
        .await?;
      assert!(next_id >= FIRST_USER_PHYS_TABLE_ID);
      seen_a.push(next_id);
    }
    for _ in 0..32 {
      let next_id = alloc_b
        .next_phys_table_id(0, TimeoutBudget::empty())
        .await?;
      assert!(next_id >= FIRST_USER_PHYS_TABLE_ID);
      assert!(!seen_a.contains(&next_id));
    }
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn plpgsql_exception_trigger_partition_row_move_matview_and_ddl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, auth, _lookup, ..) = new_seed().await?;
    let mut session = test_support::MockSession::new(engine, auth);

    // 1. PL/pgSQL EXCEPTION savepoint KV rollback.
    exec_ok(&mut session, "CREATE TABLE ex_log (v int8)").await?;
    exec_ok(
      &mut session,
      "DO $$ BEGIN \
         INSERT INTO ex_log VALUES (10); \
         BEGIN \
           INSERT INTO ex_log VALUES (20); \
           RAISE EXCEPTION 'boom'; \
         EXCEPTION WHEN OTHERS THEN \
           INSERT INTO ex_log VALUES (30); \
         END; \
       END $$",
    )
    .await?;
    let (_, _, ex_row_li) = run(&mut session, "SELECT v FROM ex_log ORDER BY v").await?;
    assert_eq!(ex_row_li, vec![vec!["10"], vec!["30"]]);

    // 2. BEFORE/AFTER row triggers.
    exec_ok(
      &mut session,
      "CREATE TABLE trg_tbl (id int8 PRIMARY KEY, tag text)",
    )
    .await?;
    exec_ok(&mut session, "CREATE TABLE trg_audit (id int8)").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION trg_set_tag() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN NEW.tag := 'stamped'; RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION trg_log_ins() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO trg_audit VALUES (NEW.id); RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_b BEFORE INSERT ON trg_tbl FOR EACH ROW EXECUTE FUNCTION trg_set_tag()",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER trg_a AFTER INSERT ON trg_tbl FOR EACH ROW EXECUTE FUNCTION trg_log_ins()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO trg_tbl VALUES (7, 'raw')").await?;
    let (_, _, trg_row_li) = run(&mut session, "SELECT id, tag FROM trg_tbl").await?;
    assert_eq!(trg_row_li, vec![vec!["7", "stamped"]]);
    let (_, _, audit_row_li) = run(&mut session, "SELECT id FROM trg_audit").await?;
    assert_eq!(audit_row_li, vec![vec!["7"]]);

    // 3. Partitioned row-move across RANGE partition boundary.
    exec_ok(
      &mut session,
      "CREATE TABLE part_ev (id int8, label text) PARTITION BY RANGE (id)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE part_ev_low PARTITION OF part_ev FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE part_ev_high PARTITION OF part_ev FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO part_ev VALUES (10, 'moved')").await?;
    exec_ok(&mut session, "UPDATE part_ev SET id = 150 WHERE id = 10").await?;
    let (_, _, low_row_li) = run(&mut session, "SELECT id FROM part_ev_low").await?;
    assert!(low_row_li.is_empty());
    let (_, _, high_row_li) = run(&mut session, "SELECT id, label FROM part_ev_high").await?;
    assert_eq!(high_row_li, vec![vec!["150", "moved"]]);

    // 4. CREATE/DROP INDEX, ALTER TABLE ADD/DROP COLUMN, and REFRESH MATERIALIZED VIEW.
    exec_ok(
      &mut session,
      "CREATE TABLE ddl_item (id int8 PRIMARY KEY, label text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE INDEX idx_ddl_item_label ON ddl_item (label)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO ddl_item VALUES (1, 'alpha'), (2, 'beta')",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE MATERIALIZED VIEW mv_ddl_item AS SELECT id, label FROM ddl_item",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO ddl_item VALUES (3, 'gamma')").await?;
    exec_ok(&mut session, "REFRESH MATERIALIZED VIEW mv_ddl_item").await?;
    let (_, _, mv_row_li) = run(&mut session, "SELECT id FROM mv_ddl_item ORDER BY id").await?;
    assert_eq!(mv_row_li, vec![vec!["1"], vec!["2"], vec!["3"]]);

    exec_ok(&mut session, "DROP INDEX idx_ddl_item_label").await?;
    exec_ok(
      &mut session,
      "ALTER TABLE ddl_item ADD COLUMN note text DEFAULT 'ok'",
    )
    .await?;
    exec_ok(&mut session, "ALTER TABLE ddl_item DROP COLUMN note").await?;
    let (_, _, final_row_li) = run(&mut session, "SELECT count(*) FROM ddl_item").await?;
    assert_eq!(final_row_li, vec![vec!["3"]]);
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
