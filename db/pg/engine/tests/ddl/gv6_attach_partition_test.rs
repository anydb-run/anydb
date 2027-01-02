//! Regression tests for `GV6_03` (shadow physical-table atomic attach rekey)
//! and `GV6_101` (non-FK child ownership & structural compatibility checks).

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_catalog::ConstraintKind;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use ddl::new_session;
use ddl_query::{cell, run};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{auth::login, ddl, ddl_query, dir_meta, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn err_sqlstate(
  session: &mut support::MockSession,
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
    let (mut session, org_id, db_id) =
      new_session(&engine, "gv6_97_org", "idx_db", "admin").await?;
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
