//! Regression tests for `GV6_03` (shadow physical-table atomic attach rekey)
//! and `GV6_101` (non-FK child ownership & structural compatibility checks).

use std::{error, rc::Rc};

use anydb_base::{OrgId, TableId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::ConstraintKind;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_tenant::TenantPlaneSpi;
use ddl::new_session;
use ddl_query::{cell, run};
use hio::MockRuntime;
use hio_sync::AbortSource;
use probe_store::{ProbeFault, ProbeStore};

use crate::{auth::login, ddl, ddl_query, dir_meta, probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn err_sqlstate<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err(format!("expected error for SQL: {sql}").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

#[test]
fn non_fk_attach_enforces_child_owner_and_compatibility() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let _seeded = engine
      .seed("gv6_101_org", "attach_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("gv6_101_org"));
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_101_org", "admin", "attach_db").await?,
    );
    run(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE SCHEMA alice_s AUTHORIZATION alice;\
       CREATE SCHEMA bob_s AUTHORIZATION bob;\
       GRANT CONNECT, TEMPORARY ON DATABASE attach_db TO alice, bob;\
       CREATE TABLE alice_s.p (id int, v text) PARTITION BY RANGE (id);\
       ALTER TABLE alice_s.p OWNER TO alice;\
       CREATE TABLE bob_s.secret (id int, v text);\
       ALTER TABLE bob_s.secret OWNER TO bob;\
       INSERT INTO bob_s.secret VALUES (5, 'private');\
       CREATE TABLE alice_s.existing_p (id int, v text) PARTITION BY RANGE (id);\
       ALTER TABLE alice_s.existing_p OWNER TO alice;\
       CREATE TABLE alice_s.already_child PARTITION OF alice_s.existing_p FOR VALUES FROM (0) TO (10);\
       ALTER TABLE alice_s.already_child OWNER TO alice;\
       CREATE TABLE alice_s.bad_col (id bigint, v text);\
       ALTER TABLE alice_s.bad_col OWNER TO alice;\
       CREATE TABLE alice_s.ident_c (id int GENERATED ALWAYS AS IDENTITY, v text);\
       ALTER TABLE alice_s.ident_c OWNER TO alice;",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_101_org", "alice", "attach_db").await?,
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "ALTER TABLE alice_s.p ATTACH PARTITION bob_s.secret FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "42501"
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "ALTER TABLE alice_s.p ATTACH PARTITION alice_s.already_child FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "42809"
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "ALTER TABLE alice_s.p ATTACH PARTITION alice_s.bad_col FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "42804"
    );
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "ALTER TABLE alice_s.p ATTACH PARTITION alice_s.ident_c FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "55000"
    );
    run(
      &mut alice,
      "CREATE TEMP TABLE tmp_c (id int, v text);\
       ALTER TABLE alice_s.p OWNER TO alice;",
    )
    .await?;
    assert_eq!(
      err_sqlstate(
        &mut alice,
        "ALTER TABLE alice_s.p ATTACH PARTITION tmp_c FOR VALUES FROM (0) TO (10)",
      )
      .await?,
      "42809"
    );
    assert_eq!(
      cell(&run(&mut admin, "SELECT v FROM bob_s.secret WHERE id = 5").await?, 0, 0),
      "private"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn failed_attach_rekey_preserves_original_phys_and_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE p (id int PRIMARY KEY, v text, body text, emb vector(3)) PARTITION BY RANGE (id);\
       CREATE UNIQUE INDEX p_u_v ON p (v);\
       CREATE TABLE p_def PARTITION OF p DEFAULT;\
       CREATE TABLE c (id int, v text, body text, emb vector(3));\
       CREATE INDEX c_v_idx ON c (v);\
       CREATE INDEX c_body_gin ON c USING gin (to_tsvector('simple', body));\
       CREATE INDEX c_emb_hnsw ON c USING hnsw (emb vector_l2_ops);\
       INSERT INTO c VALUES (1, 'dup', 'alpha beta', '[1,0,0]'), (2, 'dup', 'gamma delta', '[0,1,0]');",
    )
    .await?;

    let before_meta = dir_meta(&engine, org_id, db_id, "c").ok_or("missing c metadata")?;
    let err_state = err_sqlstate(
      &mut session,
      "ALTER TABLE p ATTACH PARTITION c FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    assert_eq!(err_state, "23505");

    let after_meta = dir_meta(&engine, org_id, db_id, "c").ok_or("missing c metadata")?;
    assert_eq!(after_meta.phys_table_id, before_meta.phys_table_id);
    assert!(
      !after_meta
        .constraint_li
        .iter()
        .any(|c| c.kind == ConstraintKind::PrimaryKey)
    );
    assert_eq!(
      cell(
        &run(&mut session, "SELECT string_agg(id::text, ',' ORDER BY id) FROM c WHERE v = 'dup'").await?,
        0,
        0,
      ),
      "1,2"
    );
    run(&mut session, "UPDATE c SET v = 'uniq_2' WHERE id = 2").await?;
    run(
      &mut session,
      "ALTER TABLE p ATTACH PARTITION c FOR VALUES FROM (0) TO (10)",
    )
    .await?;

    let attached_meta = dir_meta(&engine, org_id, db_id, "c").ok_or("missing attached c")?;
    assert_ne!(attached_meta.phys_table_id, before_meta.phys_table_id);
    assert_eq!(
      cell(
        &run(&mut session, "SELECT v FROM p WHERE id = 2").await?,
        0,
        0,
      ),
      "uniq_2"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn gv6_97_create_index_on_only_stages_in_txn_and_rejects_concurrently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (engine, mut session, org_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE p_only (id int8, v text) PARTITION BY RANGE (id)",
    )
    .await?;

    run(&mut session, "BEGIN").await?;
    assert_eq!(
      err_sqlstate(
        &mut session,
        "CREATE INDEX CONCURRENTLY idx_conc ON ONLY p_only (id)",
      )
      .await?,
      "25001"
    );
    run(&mut session, "ROLLBACK").await?;

    run(&mut session, "BEGIN").await?;
    run(&mut session, "CREATE INDEX idx_only ON ONLY p_only (id)").await?;
    run(&mut session, "ROLLBACK").await?;

    let meta = dir_meta(&engine, org_id, db_id, "p_only").ok_or("missing p_only")?;
    assert!(
      !meta
        .index_li
        .iter()
        .any(|idx| idx.name.as_str() == "idx_only"),
      "rolled back ON ONLY index must not remain on parent"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn gv6_30_drop_partition_tree_checks_child_owner_and_fault_preserves_tier2() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let plane = Rc::new(MockTenantPlane::new());
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      client, keyspace, plane, &cfg,
    )?);
    let (org, db, admin_role) = engine
      .seed("gv6_30_org", "drop_db", "admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let admin_auth = try_auth_lookup(org, db, admin_role)
      .ok_or("admin auth lookup failed")?
      .identity;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_auth);
    run(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE SCHEMA s_part AUTHORIZATION alice;\
       GRANT CONNECT, CREATE ON DATABASE drop_db TO alice;\
       GRANT USAGE ON SCHEMA s_part TO bob;\
       CREATE TABLE s_part.p (id int) PARTITION BY RANGE (id);\
       CREATE TABLE s_part.c PARTITION OF s_part.p FOR VALUES FROM (0) TO (10);\
       ALTER TABLE s_part.p OWNER TO alice;\
       ALTER TABLE s_part.c OWNER TO bob;",
    )
    .await?;

    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("gv6_30_org"));
    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_30_org", "alice", "drop_db").await?,
    );
    assert_eq!(
      err_sqlstate(&mut alice, "DROP TABLE s_part.p").await?,
      "42501"
    );
    assert_eq!(
      cell(
        &run(&mut admin, "SELECT count(*) FROM s_part.p").await?,
        0,
        0
      ),
      "0"
    );

    let parent_id = dir_meta(&engine, org_id, db_id, "p")
      .ok_or("missing parent p")?
      .table_id;
    let child_id = dir_meta(&engine, org_id, db_id, "c")
      .ok_or("missing child c")?
      .table_id;

    // A KV commit fault during DROP TABLE must preserve both descriptors and tier2 state.
    metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable("injected".into())));
    assert!(
      run(&mut admin, "DROP TABLE s_part.p").await.is_err(),
      "injected commit fault must abort DROP TABLE"
    );
    assert!(
      engine
        .tier2
        .part_snapshot_for_table(org_id, db_id, parent_id.get())
        .is_some(),
      "parent tier2 partition snapshot must survive failed DROP TABLE"
    );
    assert_eq!(
      engine.tier2.parent_of_child(org_id, db_id, child_id),
      Some(TableId::new(parent_id.get()))
    );

    // Retry succeeds cleanly and drops the whole tree.
    run(&mut admin, "DROP TABLE s_part.p").await?;
    assert!(
      engine
        .tier2
        .part_snapshot_for_table(org_id, db_id, parent_id.get())
        .is_none()
    );
    assert_eq!(
      err_sqlstate(&mut admin, "SELECT * FROM s_part.c").await?,
      "42P01"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn gv6_126_and_124_atomic_partition_and_view_rename_fault_safe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let plane = Rc::new(MockTenantPlane::new());
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      client, keyspace, plane, &cfg,
    )?);
    let (org, db, admin_role) = engine
      .seed("gv6_126_org", "ren_db", "admin", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, admin_role)
      .ok_or("admin auth lookup failed")?
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run(
      &mut sess,
      "CREATE TABLE p_ren (id int) PARTITION BY RANGE (id);\
       CREATE TABLE c_ren PARTITION OF p_ren FOR VALUES FROM (0) TO (10);\
       INSERT INTO p_ren VALUES (1);\
       CREATE VIEW v_keep AS SELECT 7 AS x;",
    )
    .await?;

    // Fault on child partition rename keeps both parent snapshot and child intact.
    metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable("injected".into())));
    assert!(
      run(&mut sess, "ALTER TABLE c_ren RENAME TO c_ren_new")
        .await
        .is_err()
    );
    assert_eq!(
      cell(
        &run(&mut sess, "SELECT id FROM p_ren WHERE id = 1").await?,
        0,
        0
      ),
      "1"
    );
    assert_eq!(
      cell(&run(&mut sess, "SELECT id FROM c_ren").await?, 0, 0),
      "1"
    );
    assert_eq!(
      err_sqlstate(&mut sess, "SELECT id FROM c_ren_new").await?,
      "42P01"
    );

    // Valid rename commits parent + child together; RLS toggles remain valid.
    run(&mut sess, "ALTER TABLE c_ren RENAME TO c_ren_new").await?;
    run(&mut sess, "INSERT INTO p_ren VALUES (2)").await?;
    assert_eq!(
      cell(&run(&mut sess, "SELECT count(*) FROM p_ren").await?, 0, 0),
      "2"
    );
    assert_eq!(
      cell(
        &run(&mut sess, "SELECT count(*) FROM c_ren_new").await?,
        0,
        0
      ),
      "2"
    );
    run(&mut sess, "ALTER TABLE p_ren ENABLE ROW LEVEL SECURITY").await?;
    run(&mut sess, "ALTER TABLE p_ren DISABLE ROW LEVEL SECURITY").await?;

    // Fault on ALTER VIEW RENAME TO must not lose the original view descriptor.
    metric.push_fault(ProbeFault::CommitErr(KvErr::Unavailable("injected".into())));
    assert!(
      run(&mut sess, "ALTER VIEW v_keep RENAME TO v_moved")
        .await
        .is_err()
    );
    assert_eq!(
      cell(&run(&mut sess, "SELECT x FROM v_keep").await?, 0, 0),
      "7"
    );
    run(&mut sess, "ALTER VIEW v_keep RENAME TO v_moved").await?;
    assert_eq!(
      cell(&run(&mut sess, "SELECT x FROM v_moved").await?, 0, 0),
      "7"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
