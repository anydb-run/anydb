//! Shared multi-node fixtures of the zero-communication verification suite.

use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, KvOpener, QueryOutcome, RuntimeInvalidation,
  auth::try_auth_lookup,
  cdc_feed::{BackgroundCdcFeed, CdcOpen, coalesce_batch_invalidation_li, sys_meta_cfg},
  cluster::EmbedClusterHook,
  own_output,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime_meta::unique_node_id;
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::KeyspaceCodec;
use anydb_tenant::TenantPlane;
use anydb_verify_e2e::{TestResult, VerifyError, message, pg_error};
use hio::{Either, JoinHandle, select, spawn_local};
use hio_sync::{AbortSource, Notify};

/// Runs one test body on the default test thread stack.
pub fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> TestResult,
{
  body()
}

/// Engine context over the deterministic simulator.
pub type MockEngine = EngineCtx<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>;

/// SQL session over the deterministic simulator.
pub type MockSession = EmbedSqlSession<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>;

/// Session opener over the deterministic simulator.
pub type MockOpener = KvOpener<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, BackgroundCdcFeed>;

/// Resolves or registers the configured keyspace against a simulator cluster.
fn resolve_keyspace(
  cluster: &MockKvCluster,
  cfg: &AnyDbConfig,
) -> Result<KeyspaceCodec, VerifyError> {
  cluster
    .register_keyspace(&cfg.shared.keyspace)
    .map_err(|err| message(err.to_string()))
}

/// Builds one engine and its backing simulator cluster.
pub fn engine_parts(cfg: &AnyDbConfig) -> Result<(MockEngine, MockKvCluster), VerifyError> {
  let cluster = MockKvCluster::new();
  let codec = resolve_keyspace(&cluster, cfg)?;
  let scoped = cluster.scoped(codec.clone());
  let plane = Rc::new(TenantPlane::new(scoped.clone()).map_err(|err| message(err.to_string()))?);
  let engine = EngineCtx::from_backend_with_keyspace_and_plane(scoped, codec, plane, cfg)
    .map_err(|err| message(err.to_string()))?;
  Ok((engine, cluster))
}

/// Builds one engine over a fresh simulator cluster.
pub fn mock_engine(cfg: &AnyDbConfig) -> Result<MockEngine, VerifyError> {
  engine_parts(cfg).map(|(engine, _)| engine)
}

/// Builds the production-shaped opener over one simulator engine.
pub fn opener(engine: Rc<MockEngine>) -> Result<MockOpener, VerifyError> {
  Ok(KvOpener::new(engine))
}

/// Builds the production-shaped cluster hook over one simulator engine.
#[must_use]
pub fn hook(
  engine: Rc<MockEngine>,
) -> EmbedClusterHook<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, BackgroundCdcFeed> {
  EmbedClusterHook::with_feed(engine)
}

/// Clones one engine core sharing the storage cluster and advisory signal.
pub fn clone_engine(engine: &MockEngine, cfg: &AnyDbConfig) -> Result<MockEngine, VerifyError> {
  let plane =
    Rc::new(TenantPlane::new(engine.backend.clone()).map_err(|err| message(err.to_string()))?);
  EngineCtx::from_backend_with_wake_and_plane(
    engine.backend.clone(),
    plane,
    cfg,
    unique_node_id().map_err(|err| message(err.to_string()))?,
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
  /// Cancellation source shared by every per-node CDC consumer task.
  cdc_abort: AbortSource,
  /// Per-node control-plane CDC consumers keeping lease watermarks current.
  cdc_tasks: Vec<JoinHandle<()>>,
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
    let (org, database, role) = first
      .seed(
        "verify_t",
        "verify_db",
        "verify_u",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .map_err(|err| message(err.to_string()))?
      .identity;
    let mut node_li = Vec::with_capacity(count);
    node_li.push(Rc::clone(&first));
    for _ in 1..count {
      let node = Rc::new(clone_engine(&first, &cfg)?);
      node
        .ensure_db_loaded(
          OrgId::new(org.tenant_id),
          database.db_id,
          TimeoutBudget::empty(),
        )
        .await?;
      node_li.push(node);
    }
    Ok(Self {
      node_li,
      auth,
      cdc_abort: AbortSource::new(),
      cdc_tasks: Vec::new(),
    })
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
    let org_id = OrgId::new(self.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.auth.db_id.get());
    for node in &self.node_li {
      node.mark_db_stale(org_id, db_id, 0, None);
      node
        .ensure_db_loaded(org_id, db_id, TimeoutBudget::empty())
        .await?;
    }
    Ok(())
  }

  /// Starts one control-plane CDC consumer per node so lease watermarks advance.
  ///
  /// The feed subscribes to the shared physical store instead of the scoped
  /// view: the pipeline strips the keyspace prefix exactly once, so a source
  /// that already returned logical keys would drop every committed row.
  ///
  /// # Errors
  ///
  /// Returns the first CDC feed open failure.
  pub fn start_cdc_sync(&mut self) -> TestResult {
    if !self.cdc_tasks.is_empty() {
      return Ok(());
    }
    for node in &self.node_li {
      let keyspace = node.probe().keyspace.clone();
      let mut feed = BackgroundCdcFeed::open_with_wake(
        node.backend.inner_store(),
        &keyspace,
        sys_meta_cfg(Tso::ZERO),
        Rc::new(Notify::new()),
      )?;
      let token = self.cdc_abort.token();
      let engine = Rc::clone(node);
      let task = spawn_local(async move {
        let mut coalesced_li = Vec::new();
        loop {
          match select(token.aborted(), feed.next()).await {
            Either::Left(()) => break,
            Either::Right(Ok(Some(batch))) => {
              coalesce_batch_invalidation_li(&batch.change_li, &mut coalesced_li);
              // Node-lease rows never project an invalidation, so a batch that
              // only echoes a heartbeat stops here instead of renewing it again.
              if coalesced_li.is_empty() {
                continue;
              }
              for &(key, commit_ts) in &coalesced_li {
                engine.apply_invalidation(RuntimeInvalidation::from_key(key, commit_ts));
              }
              match select(
                token.aborted(),
                engine.publish_node_lease(TimeoutBudget::empty()),
              )
              .await
              {
                Either::Left(()) => break,
                // A transient publish failure is retried by the next batch.
                Either::Right(_) => {}
              }
            }
            Either::Right(_) => break,
          }
        }
        feed.abort();
      });
      self.cdc_tasks.push(task);
    }
    Ok(())
  }
}

impl Drop for NodeSet {
  fn drop(&mut self) {
    self.cdc_abort.abort();
    for task in self.cdc_tasks.drain(..) {
      task.abort();
    }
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
  let _ = NodeSet::start_cdc_sync;
  let _ = exec;
  let _ = scalar;
  let _: Option<MockOpener> = None;
  let _: Option<MockSession> = None;
};
