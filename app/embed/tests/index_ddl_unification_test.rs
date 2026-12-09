//! Unified index DDL regression coverage: binary `EXPR_MAGIC` expressions and
//! partial predicates in the DML arbiter, durable GIN backfill, non-registrable
//! `jsonb` GIN, partitioned GIN fan-out, online HNSW and `DROP INDEX` eviction.

use std::{error, rc::Rc};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, auth::auth_lookup, own_output};
use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_catalog::{IndexKind, IndexMeta};
use anydb_index::EXPR_MAGIC;
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type Session = (Rc<EngineCtx>, EmbedSqlSession, TenantId, DatabaseId);

async fn new_session() -> Result<Session, Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", Default::default())
    .await?;
  let (tenant_id, db_id) = (tenant.tenant_id, database.db_id);
  let auth = auth_lookup(tenant, database, role).identity.clone();
  Ok((
    Rc::clone(&engine),
    EmbedSqlSession::new(engine, auth),
    tenant_id,
    db_id,
  ))
}

async fn run(
  session: &mut EmbedSqlSession,
  text: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

async fn run_err(session: &mut EmbedSqlSession, text: &str) -> Result<Box<PgDiag>, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected query to fail: {text}")),
    Err(diag) => Ok(diag),
  }
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

fn index_of(
  engine: &EngineCtx,
  tenant: TenantId,
  db: DatabaseId,
  table: &str,
  index: &str,
) -> Result<IndexMeta, Box<dyn error::Error>> {
  engine
    .dir
    .borrow()
    .table(tenant, db, table)
    .and_then(|embed| {
      embed
        .meta
        .index_li
        .iter()
        .find(|i| i.name.as_str() == index)
        .cloned()
    })
    .ok_or_else(|| format!("index {index} is missing").into())
}

fn table_id(
  engine: &EngineCtx,
  tenant: TenantId,
  db: DatabaseId,
  name: &str,
) -> Result<u64, String> {
  engine
    .dir
    .borrow()
    .table(tenant, db, name)
    .map(|embed| embed.meta.table_id.get())
    .ok_or_else(|| format!("table {name} is missing"))
}

fn is_binary(raw: &[u8]) -> bool {
  raw.starts_with(&EXPR_MAGIC.to_le_bytes())
}

#[test]
fn expression_unique_partial_and_nulls_distinct() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, tenant_id, db_id) = new_session().await?;
    run(&mut session, "CREATE TABLE users (id int8 PRIMARY KEY, email text, active bool)").await?;
    run(&mut session, "INSERT INTO users VALUES (1, 'A@x.com', true), (2, 'b@x.com', true)").await?;
    run(&mut session, "CREATE UNIQUE INDEX users_lower_email ON users ((lower(email)))").await?;
    let index = index_of(&engine, tenant_id, db_id, "users", "users_lower_email")?;
    assert!(index.expr_raw.as_deref().is_some_and(is_binary));
    // A different-case duplicate hits the expression key.
    let dupe = run_err(&mut session, "INSERT INTO users VALUES (3, 'a@X.com', true)").await?;
    assert_eq!(dupe.sqlstate, "23505");
    run(&mut session, "INSERT INTO users VALUES (3, 'a@X.com', true) ON CONFLICT DO NOTHING").await?;
    run(
      &mut session,
      "INSERT INTO users VALUES (4, 'a@x.com', false) \
       ON CONFLICT (lower(email)) DO UPDATE SET active = true",
    )
    .await?;
    let rows = run(&mut session, "SELECT id, active FROM users WHERE lower(email) = 'a@x.com'").await?;
    assert_eq!(rows.row_li.len(), 1, "{:?}", rows.row_li);
    assert_eq!((cell(&rows, 0, 0).as_str(), cell(&rows, 0, 1).as_str()), ("1", "t"));
    let def = run(
      &mut session,
      "SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid \
       WHERE c.relname = 'users_lower_email'",
    )
    .await?;
    assert!(cell(&def, 0, 0).contains("lower"), "{}", cell(&def, 0, 0));
    // NULLS DISTINCT keeps every NULL outside the uniqueness assertion.
    run(&mut session, "CREATE UNIQUE INDEX users_email ON users (email)").await?;
    run(&mut session, "INSERT INTO users VALUES (10, NULL, true), (11, NULL, true)").await?;
    assert_eq!(run_err(&mut session, "INSERT INTO users VALUES (12, 'b@x.com', true)").await?.sqlstate, "23505");

    // A binary partial predicate is arbitrated without the host row scan.
    run(&mut session, "CREATE TABLE events (id int8 PRIMARY KEY, code text, active bool)").await?;
    run(&mut session, "CREATE UNIQUE INDEX events_active_code ON events (code) WHERE active = true").await?;
    let partial = index_of(&engine, tenant_id, db_id, "events", "events_active_code")?;
    assert!(partial.pred_raw.as_deref().is_some_and(is_binary));
    run(&mut session, "INSERT INTO events VALUES (1, 'x', true), (2, 'x', false)").await?;
    assert_eq!(run_err(&mut session, "INSERT INTO events VALUES (3, 'x', true)").await?.sqlstate, "23505");
    run(&mut session, "INSERT INTO events VALUES (3, 'x', true) ON CONFLICT DO NOTHING").await?;
    run(
      &mut session,
      "INSERT INTO events VALUES (4, 'x', true) \
       ON CONFLICT (code) WHERE active = true DO UPDATE SET active = false",
    )
    .await?;
    let active = run(&mut session, "SELECT count(*) FROM events WHERE active = true").await?;
    assert_eq!(cell(&active, 0, 0), "0");

    // Duplicate rows already present reject the unique backfill itself.
    run(&mut session, "CREATE TABLE dup_users (id int8, email text)").await?;
    run(&mut session, "INSERT INTO dup_users VALUES (1, 'Mixed@x.com'), (2, 'mixed@X.COM')").await?;
    let backfill = run_err(&mut session, "CREATE UNIQUE INDEX dup_lower ON dup_users ((lower(email)))").await?;
    assert_eq!(backfill.sqlstate, "23505");
    Ok(())
  })
}

#[test]
fn durable_gin_backfill_survives_reload_and_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, tenant_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE gdocs (id int8 PRIMARY KEY, body text)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO gdocs VALUES (1, 'alpha beta'), (2, 'gamma delta')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX gdocs_gin ON gdocs USING gin (to_tsvector('simple', body))",
    )
    .await?;
    let tid = table_id(&engine, tenant_id, db_id, "gdocs")?;
    assert!(engine.tier2.has_gin(tid));
    let query = "SELECT id FROM gdocs \
                 WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')";
    assert_eq!(cell(&run(&mut session, query).await?, 0, 0), "1");
    engine
      .reload_db(tenant_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(engine.tier2.has_gin(tid), "GIN restored from index kind");
    assert_eq!(cell(&run(&mut session, query).await?, 0, 0), "1");
    run(&mut session, "DROP INDEX gdocs_gin").await?;
    assert!(!engine.tier2.has_gin(tid), "DROP INDEX evicts Tier-2 GIN");
    assert!(index_of(&engine, tenant_id, db_id, "gdocs", "gdocs_gin").is_err());
    Ok(())
  })
}

#[test]
fn jsonb_gin_is_non_registrable_and_reload_safe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, tenant_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE jdocs (id int8 PRIMARY KEY, payload jsonb)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO jdocs VALUES (1, '{\"k\": 1}'), (2, '{\"k\": 2}')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX jdocs_gin ON jdocs USING gin (payload)",
    )
    .await?;
    let tid = table_id(&engine, tenant_id, db_id, "jdocs")?;
    let index = index_of(&engine, tenant_id, db_id, "jdocs", "jdocs_gin")?;
    assert!(matches!(&index.kind, IndexKind::Gin { raw } if raw.as_slice() == b"GIN0"));
    assert!(!engine.tier2.has_gin(tid));
    engine
      .reload_db(tenant_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(!engine.tier2.has_gin(tid));
    let rows = run(
      &mut session,
      "SELECT id FROM jdocs WHERE payload->>'k' = '2'",
    )
    .await?;
    assert_eq!(cell(&rows, 0, 0), "2");
    Ok(())
  })
}

#[test]
fn partitioned_gin_searches_every_leaf_and_survives_reload() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, tenant_id, db_id) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE pgin (id int8, body text) PARTITION BY RANGE (id)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pgin_p1 PARTITION OF pgin FOR VALUES FROM (0) TO (100)",
    )
    .await?;
    run(
      &mut session,
      "CREATE TABLE pgin_p2 PARTITION OF pgin FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO pgin VALUES (1, 'alpha beta'), (101, 'gamma alpha')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX pgin_gin ON pgin USING gin (to_tsvector('simple', body))",
    )
    .await?;
    let tid = table_id(&engine, tenant_id, db_id, "pgin")?;
    assert!(engine.tier2.has_gin(tid));
    let query = "SELECT id FROM pgin \
                 WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha') ORDER BY id";
    assert_eq!(run(&mut session, query).await?.row_li.len(), 2);
    engine
      .reload_db(tenant_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(engine.tier2.has_gin(tid));
    let after = run(&mut session, query).await?;
    assert_eq!(
      (cell(&after, 0, 0).as_str(), cell(&after, 1, 0).as_str()),
      ("1", "101")
    );
    run(&mut session, "DROP INDEX pgin_gin").await?;
    assert!(!engine.tier2.has_gin(tid));
    Ok(())
  })
}

#[test]
fn hnsw_online_and_explicit_txn_builds_reload_and_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut session, tenant_id, db_id) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE vdocs (id int4 PRIMARY KEY, emb vector(3))",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO vdocs VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX vdocs_hnsw ON vdocs USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    let tid = table_id(&engine, tenant_id, db_id, "vdocs")?;
    assert!(engine.tier2.has_hnsw(tid));
    let nearest = run(
      &mut session,
      "SELECT id FROM vdocs ORDER BY vec_l2_distance(emb, '[0.9,0.1,0]'::vector) LIMIT 1",
    )
    .await?;
    assert_eq!(cell(&nearest, 0, 0), "1");
    engine
      .reload_db(tenant_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(engine.tier2.has_hnsw(tid), "HNSW restored from index kind");
    run(&mut session, "BEGIN").await?;
    run(
      &mut session,
      "CREATE INDEX vdocs_hnsw_txn ON vdocs USING hnsw (emb vector_l2_ops)",
    )
    .await?;
    run(&mut session, "COMMIT").await?;
    assert!(engine.tier2.has_hnsw(tid));
    run(&mut session, "DROP INDEX vdocs_hnsw").await?;
    run(&mut session, "DROP INDEX vdocs_hnsw_txn").await?;
    assert!(!engine.tier2.has_hnsw(tid));
    engine
      .reload_db(tenant_id, db_id, TimeoutBudget::empty())
      .await?;
    assert!(!engine.tier2.has_hnsw(tid), "dropped HNSW stays dropped");
    Ok(())
  })
}
