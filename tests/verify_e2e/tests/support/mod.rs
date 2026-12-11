//! Shared multi-node fixtures of the zero-communication verification suite.

use std::{rc::Rc, thread::Builder, time::Instant};

use anydb::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome, TikvOpener, auth::auth_lookup,
  cluster::EmbedClusterHook, own_output, runtime::unique_node_id,
};
use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::SessionIdentity;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime_mock::MockCdcFeed;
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

/// Engine context over the deterministic simulator.
pub type MockEngine = EngineCtx<MockTiKvClient>;

/// SQL session over the deterministic simulator.
pub type MockSession = EmbedSqlSession<MockTiKvClient>;

/// Session opener over the deterministic simulator.
pub type MockOpener = TikvOpener<MockTiKvClient, MockCdcFeed, MockCluster>;

/// Resolves the configured keyspace, auto-creating it when requested.
fn resolve_keyspace(
  cluster: &MockCluster,
  cfg: &AnyDbConfig,
) -> Result<KeyspaceCodec, VerifyError> {
  if let Some(id) = cfg.keyspace_id {
    return Ok(KeyspaceCodec::new(id, &cfg.keyspace));
  }
  match cluster.codec(&cfg.keyspace) {
    Ok(codec) => Ok(codec),
    Err(err) if cfg.auto_create_keyspace => {
      let meta = cluster.add_keyspace(&cfg.keyspace);
      let raw = meta.id.unwrap_or(1).max(1);
      let id = KeyspaceId::new(raw.min(0x00FF_FFFF))
        .map_err(|err| message(format!("invalid keyspace id: {err}")))?;
      let _ = err;
      Ok(KeyspaceCodec::new(id, &meta.name))
    }
    Err(err) => Err(message(err.to_string())),
  }
}

/// Builds one engine and its backing simulator cluster.
pub fn engine_parts(cfg: &AnyDbConfig) -> Result<(MockEngine, MockCluster), VerifyError> {
  let cluster = MockCluster::new();
  let codec = resolve_keyspace(&cluster, cfg)?;
  let engine = EngineCtx::from_backend(MockTiKvClient::new(cluster.clone(), codec), cfg)
    .map_err(|err| message(err.to_string()))?;
  Ok((engine, cluster))
}

/// Builds one engine over a fresh simulator cluster.
pub fn mock_engine(cfg: &AnyDbConfig) -> Result<MockEngine, VerifyError> {
  engine_parts(cfg).map(|(engine, _)| engine)
}

/// Builds the production-shaped opener over one simulator cluster.
#[must_use]
pub fn opener(engine: Rc<MockEngine>, cluster: MockCluster) -> MockOpener {
  TikvOpener::with_gc(engine, Some(Rc::new(cluster)))
}

/// Builds the production-shaped cluster hook over one simulator engine.
#[must_use]
pub fn hook(engine: Rc<MockEngine>) -> EmbedClusterHook<MockTiKvClient, MockCdcFeed> {
  EmbedClusterHook::with_feed(engine)
}

/// Clones one engine core sharing the storage cluster and advisory signal.
pub fn clone_engine(engine: &MockEngine, cfg: &AnyDbConfig) -> Result<MockEngine, VerifyError> {
  EngineCtx::from_backend_with_wake(
    engine.backend.clone(),
    cfg,
    unique_node_id().map_err(|err| message(err.to_string()))? | 1,
    engine.lock_wake(),
  )
  .map_err(|err| message(err.to_string()))
}

/// Independently running compute nodes over one shared mock cluster.
pub struct NodeSet {
  /// Engine handles; every handle owns its own catalog cache and Tier-2 state.
  pub node_li: Vec<Rc<MockEngine>>,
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
    let first = Rc::new(mock_engine(&cfg)?);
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
      let node = Rc::new(clone_engine(&first, &cfg)?);
      node
        .ensure_db_loaded(tenant.tenant_id, database.db_id, TimeoutBudget::empty())
        .await?;
      node_li.push(node);
    }
    Ok(Self { node_li, auth })
  }

  /// Returns one node handle.
  #[must_use]
  pub fn node(&self, index: usize) -> Rc<MockEngine> {
    Rc::clone(&self.node_li[index])
  }

  /// Opens one session on `index`.
  #[must_use]
  pub fn session(&self, index: usize) -> MockSession {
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
pub async fn exec(session: &mut MockSession, query: &str) -> Result<QueryOutcome, VerifyError> {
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

/// Compile-time references keeping every helper reachable from any suite.
const _: () = {
  let _ = TEST_STACK;
  let _ = on_test_stack::<fn() -> TestResult>;
  let _ = engine_parts;
  let _ = mock_engine;
  let _ = clone_engine;
  let _ = opener;
  let _ = hook;
  let _ = NodeSet::new;
  let _ = NodeSet::node;
  let _ = NodeSet::session;
  let _ = NodeSet::reload_all;
  let _ = exec;
  let _ = scalar;
  let _: Option<MockOpener> = None;
  let _: Option<MockSession> = None;
};
