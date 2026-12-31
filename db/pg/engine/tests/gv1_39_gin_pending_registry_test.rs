//! GV1_39 regression tests for `GinPending` staged registration bookkeeping,
//! exercised through transactional GIN index DDL, savepoints and rollbacks.

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_session_identity};
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

#[path = "support/pl_sql.rs"]
mod pl_sql;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;

fn table_id_of(
  engine: &support::MockEngine,
  org: OrgId,
  db: DatabaseId,
  name: &str,
) -> Result<u64, Box<dyn Error>> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org, db, name)
    .map(|embed| embed.meta.table_id.get())
    .ok_or_else(|| format!("missing table {name}").into())
}

async fn open_session(
  engine: &Rc<support::MockEngine>,
) -> Result<(support::MockSession, OrgId, DatabaseId), Box<dyn Error>> {
  let (org_meta, db_meta, role) = engine
    .seed(
      "gv1_39_gin_pending_org",
      "gv1_39_gin_pending_db",
      "gv1_39_gin_pending_role",
      TimeoutCeiling::default(),
    )
    .await?;
  let org = OrgId::new(org_meta.tenant_id);
  let db = db_meta.db_id;
  let auth = try_session_identity(&org_meta, &db_meta, &role)?;
  Ok((EmbedSqlSession::new(Rc::clone(engine), auth), org, db))
}

async fn gin_count(
  session: &mut support::MockSession,
  table: &str,
  term: &str,
) -> Result<Option<String>, Box<dyn Error>> {
  let sql = format!(
    "SELECT count(*) FROM {table} \
     WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '{term}')"
  );
  Ok(cell_str(session, &sql).await?)
}

#[test]
fn staged_gin_savepoint_rollback_prunes_table_index() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (mut session, org, db) = open_session(&engine).await?;
    exec_all(
      &mut session,
      "CREATE TABLE t_alpha (id int4, body text); \
       CREATE TABLE t_child (id int4, body text); \
       INSERT INTO t_alpha VALUES (1, 'alpha'), (2, 'beta'); \
       INSERT INTO t_child VALUES (1, 'alpha child');",
    )
    .await?;

    // Stage one index per table, then roll the nested savepoint back one
    // level at a time: `t_child` loses every staged row while `t_alpha` keeps
    // its own registration.
    exec_all(
      &mut session,
      "BEGIN; \
       CREATE INDEX idx_alpha_gin ON t_alpha USING gin (to_tsvector('simple', body)); \
       SAVEPOINT sp1; \
       CREATE INDEX idx_child_gin ON t_child USING gin (to_tsvector('simple', body)); \
       SAVEPOINT sp2; \
       CREATE INDEX idx_child_gin2 ON t_child USING gin (to_tsvector('simple', body)); \
       ROLLBACK TO SAVEPOINT sp2; \
       ROLLBACK TO SAVEPOINT sp1; \
       COMMIT;",
    )
    .await?;

    let alpha_tid = table_id_of(&engine, org, db, "t_alpha")?;
    let child_tid = table_id_of(&engine, org, db, "t_child")?;
    assert!(engine.tier2.has_gin(alpha_tid));
    assert!(!engine.tier2.has_gin(child_tid));
    assert_eq!(
      exec_err(&mut session, "DROP INDEX idx_child_gin;").await?,
      "42P01"
    );
    assert_eq!(
      gin_count(&mut session, "t_alpha", "alpha")
        .await?
        .as_deref(),
      Some("1")
    );

    // The surviving registration is still removable and the rolled-back name
    // is reusable.
    exec_all(&mut session, "DROP INDEX idx_alpha_gin;").await?;
    assert!(!engine.tier2.has_gin(alpha_tid));
    exec_all(
      &mut session,
      "CREATE INDEX idx_child_gin ON t_child USING gin (to_tsvector('simple', body));",
    )
    .await?;
    assert!(engine.tier2.has_gin(child_tid));
    assert_eq!(
      gin_count(&mut session, "t_child", "child")
        .await?
        .as_deref(),
      Some("1")
    );
    Ok(())
  }))
}

#[test]
fn staged_gin_commit_release_and_rollback_maintain_registry() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (mut session, org, db) = open_session(&engine).await?;
    exec_all(
      &mut session,
      "CREATE TABLE t_commit (id int4, body text); \
       CREATE TABLE t_rollback (id int4, body text); \
       CREATE TABLE t_release (id int4, body text); \
       INSERT INTO t_commit VALUES (1, 'committed'); \
       INSERT INTO t_rollback VALUES (1, 'rolled'); \
       INSERT INTO t_release VALUES (1, 'released');",
    )
    .await?;

    // Commit drains the staged registration into the tier-2 registry.
    exec_all(
      &mut session,
      "BEGIN; \
       CREATE INDEX idx_commit_gin ON t_commit USING gin (to_tsvector('simple', body)); \
       COMMIT;",
    )
    .await?;
    let commit_tid = table_id_of(&engine, org, db, "t_commit")?;
    assert!(engine.tier2.has_gin(commit_tid));
    assert_eq!(
      gin_count(&mut session, "t_commit", "committed")
        .await?
        .as_deref(),
      Some("1")
    );

    // Rollback drops every staged registration so the index name stays free.
    exec_all(
      &mut session,
      "BEGIN; \
       CREATE INDEX idx_rollback_gin ON t_rollback USING gin (to_tsvector('simple', body)); \
       ROLLBACK;",
    )
    .await?;
    let rollback_tid = table_id_of(&engine, org, db, "t_rollback")?;
    assert!(!engine.tier2.has_gin(rollback_tid));
    assert_eq!(
      exec_err(&mut session, "DROP INDEX idx_rollback_gin;").await?,
      "42P01"
    );
    assert_eq!(
      gin_count(&mut session, "t_rollback", "rolled")
        .await?
        .as_deref(),
      Some("1")
    );
    exec_all(
      &mut session,
      "CREATE INDEX idx_rollback_gin ON t_rollback USING gin (to_tsvector('simple', body));",
    )
    .await?;
    assert!(engine.tier2.has_gin(rollback_tid));

    // Releasing a savepoint keeps the registration staged for commit.
    exec_all(
      &mut session,
      "BEGIN; \
       SAVEPOINT sp_keep; \
       CREATE INDEX idx_release_gin ON t_release USING gin (to_tsvector('simple', body)); \
       RELEASE SAVEPOINT sp_keep; \
       COMMIT;",
    )
    .await?;
    let release_tid = table_id_of(&engine, org, db, "t_release")?;
    assert!(engine.tier2.has_gin(release_tid));
    assert_eq!(
      gin_count(&mut session, "t_release", "released")
        .await?
        .as_deref(),
      Some("1")
    );
    Ok(())
  }))
}
