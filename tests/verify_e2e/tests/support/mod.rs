//! Shared multi-node fixtures of the zero-communication verification suite.

use std::{rc::Rc, thread::Builder, time::Instant};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, auth::auth_lookup, own_output};
use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::SessionIdentity;
use anydb_pg_proto::SqlSessionSpi;
use anydb_verify_e2e::{TestResult, VerifyError, message, pg_error};
use hio::sync::AbortSource;

/// Stack size for the SQL execution chain in debug builds.
const TEST_STACK: usize = 32 * 1024 * 1024;

/// Runs one test body on a dedicated stack so debug-build frames fit.
pub fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> TestResult + Send + 'static,
{
  Builder::new()
    .stack_size(TEST_STACK)
    .spawn(body)
    .map_err(|err| message(err.to_string()))?
    .join()
    .map_err(|_| message("test thread panicked"))?
}

/// Independently running compute nodes over one shared mock cluster.
pub struct NodeSet {
  /// Engine handles; every handle owns its own catalog cache and Tier-2 state.
  pub node_li: Vec<Rc<EngineCtx>>,
  /// Authenticated identity of the seeded role.
  pub auth: SessionIdentity,
}

impl NodeSet {
  /// Builds `count` nodes that share only the storage cluster.
  ///
  /// # Errors
  ///
  /// Returns the seed, clone, or catalog reload failure.
  pub async fn new(count: usize) -> Result<Self, VerifyError> {
    let cfg = AnyDbConfig::default();
    let first = Rc::new(EngineCtx::new_mock(&cfg)?);
    let (tenant, database, role) = first
      .seed(
        "verify_t",
        "verify_db",
        "verify_u",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = auth_lookup(tenant.clone(), database.clone(), role).identity;
    let mut node_li = Vec::with_capacity(count);
    node_li.push(Rc::clone(&first));
    for _ in 1..count {
      let node = Rc::new(first.clone_mock(&cfg)?);
      node
        .ensure_db_loaded(tenant.tenant_id, database.db_id, TimeoutBudget::empty())
        .await?;
      node_li.push(node);
    }
    Ok(Self { node_li, auth })
  }

  /// Returns one node handle.
  #[must_use]
  pub fn node(&self, index: usize) -> Rc<EngineCtx> {
    Rc::clone(&self.node_li[index])
  }

  /// Opens one session on `index`.
  #[must_use]
  pub fn session(&self, index: usize) -> EmbedSqlSession {
    EmbedSqlSession::new(Rc::clone(&self.node_li[index]), self.auth.clone())
  }

  /// Marks every node's scope stale and reloads its catalog snapshot.
  ///
  /// # Errors
  ///
  /// Returns the first reload failure.
  pub async fn reload_all(&self) -> TestResult {
    for node in &self.node_li {
      node.mark_db_stale(self.auth.tenant_id, self.auth.db_id, 0, None);
      node
        .ensure_db_loaded(self.auth.tenant_id, self.auth.db_id, TimeoutBudget::empty())
        .await?;
    }
    Ok(())
  }
}

/// Runs one simple statement and owns its first output row set.
///
/// # Errors
///
/// Returns the PostgreSQL diagnostic of the failed statement.
pub async fn exec(session: &mut EmbedSqlSession, query: &str) -> Result<QueryOutcome, VerifyError> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session
    .execute_simple(query, budget, &token)
    .await
    .map_err(pg_error)?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

/// Renders the first cell of the first row.
#[must_use]
pub fn scalar(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}
