//! Regression tests for expression-GIN residual elision safety: rollback and
//! snapshot visibility, raw-text tokenization, non-text casts and RLS guards.

use std::{error, rc::Rc, thread::Builder, time::Instant};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, own_output};
use anydb_base::{RoleScope, TimeoutCeiling};
use anydb_catalog::{DatabaseMeta, RoleMeta, TenantMeta};
use anydb_pg_err::PgDiag;
use anydb_pg_spi::{AuthLookup, SessionAuth, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Stack size for the SQL execution chain in debug builds.
const TEST_STACK: usize = 16 * 1024 * 1024;

/// Runs one test body on a dedicated stack so debug-build future frames fit
/// without relying on the `RUST_MIN_STACK` environment variable.
fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  Builder::new()
    .stack_size(TEST_STACK)
    .spawn(body)?
    .join()
    .map_err(|_| String::from("test thread panicked"))?
    .map_err(Into::into)
}

async fn new_engine()
-> Result<(Rc<EngineCtx>, TenantMeta, DatabaseMeta, RoleMeta), Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, db, role) = engine
    .seed(
      "gin_tenant",
      "gin_db",
      "gin_user",
      TimeoutCeiling::default(),
    )
    .await?;
  Ok((engine, tenant, db, role))
}

async fn new_pair() -> Result<
  (
    Rc<EngineCtx>,
    TenantMeta,
    DatabaseMeta,
    EmbedSqlSession,
    EmbedSqlSession,
  ),
  Box<dyn error::Error>,
> {
  let (engine, tenant, db, role) = new_engine().await?;
  let auth = SessionAuth::new(&AuthLookup::new(tenant.clone(), db.clone(), role));
  let s1 = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let s2 = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, tenant, db, s1, s2))
}

async fn try_exec(session: &mut EmbedSqlSession, query: &str) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session
    .execute_simple(query, budget, &token)
    .await
    .map_err(Box::new)?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

async fn exec(
  session: &mut EmbedSqlSession,
  query: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |raw| String::from_utf8_lossy(raw).into_owned(),
  )
}

fn id_li(res: &QueryOutcome) -> Vec<String> {
  (0..res.row_li.len()).map(|row| cell(res, row, 0)).collect()
}

/// Creates the shared FTS document table and its expression index.
async fn setup_docs(session: &mut EmbedSqlSession) -> Result<(), Box<dyn error::Error>> {
  exec(
    session,
    "CREATE TABLE docs (id int8 PRIMARY KEY, body text)",
  )
  .await?;
  exec(
    session,
    "CREATE INDEX idx_docs_simple ON docs USING gin (to_tsvector('simple', body))",
  )
  .await?;
  exec(
    session,
    "INSERT INTO docs VALUES (1, 'alpha beta'), (2, 'gamma delta')",
  )
  .await?;
  Ok(())
}

/// Selects ids whose `simple` expression matches `term`.
async fn match_ids(
  session: &mut EmbedSqlSession,
  term: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let sql = format!(
    "SELECT id FROM docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '{term}') ORDER BY id"
  );
  let res = exec(session, &sql).await?;
  Ok(id_li(&res))
}

#[test]
fn rolled_back_update_and_savepoint_keep_gin_elision_consistent() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut session, _) = new_pair().await?;
        setup_docs(&mut session).await?;

        exec(&mut session, "BEGIN").await?;
        exec(
          &mut session,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;
        exec(&mut session, "ROLLBACK").await?;
        assert!(match_ids(&mut session, "omega").await?.is_empty());
        assert_eq!(match_ids(&mut session, "alpha").await?, vec!["1"]);

        exec(&mut session, "BEGIN").await?;
        exec(
          &mut session,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;
        exec(&mut session, "SAVEPOINT sp").await?;
        exec(
          &mut session,
          "UPDATE docs SET body = 'sigma token' WHERE id = 1",
        )
        .await?;
        exec(&mut session, "ROLLBACK TO SAVEPOINT sp").await?;
        exec(&mut session, "COMMIT").await?;

        assert!(match_ids(&mut session, "sigma").await?.is_empty());
        assert_eq!(match_ids(&mut session, "omega").await?, vec!["1"]);
        assert!(match_ids(&mut session, "alpha").await?.is_empty());
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn uncommitted_update_is_invisible_to_autocommit_gin_reads() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut reader, mut writer) = new_pair().await?;
        setup_docs(&mut reader).await?;

        exec(&mut writer, "BEGIN").await?;
        exec(
          &mut writer,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;

        assert!(match_ids(&mut reader, "omega").await?.is_empty());
        assert_eq!(match_ids(&mut reader, "alpha").await?, vec!["1"]);

        exec(&mut writer, "ROLLBACK").await?;
        assert_eq!(match_ids(&mut reader, "alpha").await?, vec!["1"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn committed_update_publishes_gin_entries_only_after_commit() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut reader, mut writer) = new_pair().await?;
        setup_docs(&mut reader).await?;

        exec(&mut writer, "BEGIN").await?;
        exec(
          &mut writer,
          "UPDATE docs SET body = 'omega token' WHERE id = 1",
        )
        .await?;
        exec(&mut writer, "COMMIT").await?;

        assert_eq!(match_ids(&mut reader, "omega").await?, vec!["1"]);
        assert!(match_ids(&mut reader, "alpha").await?.is_empty());
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn raw_text_with_leading_quote_is_tokenized_as_text() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (_, _, _, mut session, _) = new_pair().await?;
        exec(&mut session, "CREATE TABLE raw_docs (id int8 PRIMARY KEY, body text)").await?;
        exec(
          &mut session,
          "CREATE INDEX idx_raw_simple ON raw_docs USING gin (to_tsvector('simple', body))",
        )
        .await?;
        exec(
          &mut session,
          "INSERT INTO raw_docs VALUES (1, '''alpha'':1A')",
        )
        .await?;

        // `1a` only exists when the raw string is tokenized as text; parsing
        // `'alpha':1A` as a serialized tsvector would drop it.
        let one_a = exec(
          &mut session,
          "SELECT id FROM raw_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', '1a')",
        )
        .await?;
        assert_eq!(id_li(&one_a), vec!["1"]);

        let alpha = exec(
          &mut session,
          "SELECT id FROM raw_docs WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha')",
        )
        .await?;
        assert_eq!(id_li(&alpha), vec!["1"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn jsonb_gin_index_is_not_registered_as_expression_gin() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (engine, tenant, db, mut session, _) = new_pair().await?;
        exec(
          &mut session,
          "CREATE TABLE payload_docs (id int8 PRIMARY KEY, payload jsonb)",
        )
        .await?;
        exec(
          &mut session,
          "CREATE INDEX idx_payload_gin ON payload_docs USING gin (payload)",
        )
        .await?;
        exec(
          &mut session,
          "INSERT INTO payload_docs VALUES (1, '{\"body\":\"alpha beta\"}')",
        )
        .await?;

        let table_id = {
          let dir = engine.dir.borrow();
          dir
            .table(tenant.tenant_id, db.db_id, "payload_docs")
            .ok_or("missing payload_docs")?
            .meta
            .table_id
            .get()
        };
        assert!(!engine.tier2.has_gin(table_id));

        // A cast from a non-text column must not be treated as an indexed
        // text-search vector, so the predicate stays as a residual.
        let res = exec(
          &mut session,
          "SELECT id FROM payload_docs WHERE to_tsvector('simple', payload::text) @@ to_tsquery('simple', 'alpha')",
        )
        .await?;
        assert_eq!(id_li(&res), vec!["1"]);

        // Native text casts still reuse the expression index.
        exec(
          &mut session,
          "CREATE TABLE text_docs (id int8 PRIMARY KEY, body text)",
        )
        .await?;
        exec(
          &mut session,
          "CREATE INDEX idx_text_simple ON text_docs USING gin (to_tsvector('simple', body))",
        )
        .await?;
        exec(
          &mut session,
          "INSERT INTO text_docs VALUES (1, 'alpha beta')",
        )
        .await?;
        let cast_res = exec(
          &mut session,
          "SELECT id FROM text_docs WHERE to_tsvector('simple', body::text) @@ to_tsquery('simple', 'alpha')",
        )
        .await?;
        assert_eq!(id_li(&cast_res), vec!["1"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}

#[test]
fn rls_filter_over_scan_keeps_gin_elision_guard() -> TestResult {
  on_test_stack(|| {
    (|| -> TestResult {
      let rt = MockRuntime::new()?;
      rt.block_on(Box::pin(async {
        let (engine, tenant, db, mut owner, _) = new_pair().await?;
        for stmt in [
          "CREATE TABLE rls_docs (id int8 PRIMARY KEY, owner text, body text)",
          "INSERT INTO rls_docs VALUES (1, 'alice', 'alpha'), (2, 'bob', 'alpha'), (3, 'bob', 'beta')",
          "CREATE INDEX idx_rls_simple ON rls_docs USING gin (to_tsvector('simple', body))",
          "ALTER TABLE rls_docs ENABLE ROW LEVEL SECURITY",
          "CREATE POLICY p_sel ON rls_docs FOR SELECT USING (owner = 'bob')",
        ] {
          exec(&mut owner, stmt).await?;
        }

        let bob_role = engine
          .create_role(
            tenant.tenant_id,
            db.db_id,
            "bob",
            RoleScope::DatabaseScoped,
            None,
          )
          .await?;
        let mut bob = EmbedSqlSession::new(
          Rc::clone(&engine),
          SessionAuth::new(&AuthLookup::new(tenant, db, bob_role)),
        );

        // The WHERE predicate becomes a `Filter` above the RLS `Scan`; the
        // elision guard must still see the row-security scan.
        let res = exec(
          &mut bob,
          "SELECT id FROM rls_docs \
           WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'alpha') AND id > 0 \
           ORDER BY id",
        )
        .await?;
        assert_eq!(id_li(&res), vec!["2"]);
        Ok::<(), Box<dyn error::Error>>(())
      }))?;
      Ok(())
    })()
    .map_err(|err| err.to_string())
  })
}
