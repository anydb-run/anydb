//! Shared concrete error type for the differential integration tests.
//!
//! Each integration test file is a separate binary that compiles this module
//! locally, so the enum keeps one typed variant per workspace error instead of
//! erasing failures behind a dynamic error object.

use std::{
  error::Error,
  fmt::{self, Display, Formatter},
  io,
  num::ParseIntError,
  rc::Rc,
  string::FromUtf8Error,
};

use anydb_base::Tso;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, EmbedReplBackend, EmbedSqlSession, EngineCtx, KvOpener,
  PgOrgAuth, cdc_feed::BackgroundCdcFeed, cluster::EmbedClusterHook,
};
use anydb_pg_proto::{ProtoError, ScramError};
use anydb_pg_repl::PgReplService;
use anydb_pg_server::Server;
use anydb_plan::TableSnapshot;
use anydb_spi_kv::KvErr;
use anydb_spi_type::KeyspaceCodec;
use anydb_tenant::TenantPlane;

/// Failure raised by one differential integration test.
#[derive(Debug)]
pub enum TestError {
  /// Embedded engine failure.
  Engine(anydb_pg_engine::Error),
  /// Binder or planner failure.
  Plan(anydb_plan::Error),
  /// Executor failure.
  Exec(anydb_exec::Error),
  /// Storage backend failure.
  Kv(KvErr),
  /// Catalog failure.
  Catalog(anydb_catalog::Error),
  /// Tenant control-plane failure.
  Tenant(anydb_tenant::Error),
  /// SPI tenant control-plane failure.
  SpiTenant(anydb_spi_tenant::TenantErr),
  /// Auto-id allocator failure.
  AutoId(anydb_autoid::AutoIdErr),
  /// PostgreSQL protocol failure.
  Proto(ProtoError),
  /// PostgreSQL SCRAM failure.
  Scram(ScramError),
  /// Shared network failure.
  Net(anydb_net::Error),
  /// PostgreSQL network failure.
  PgNet(anydb_pg_net::Error),
  /// Standard IO failure.
  Io(io::Error),
  /// Invalid UTF-8 text.
  Utf8(FromUtf8Error),
  /// Invalid integer text.
  ParseInt(ParseIntError),
  /// Differential helper failure.
  Suite(anydb_diff_tier1::TestError),
  /// Free-form test message.
  Message(String),
}

impl Display for TestError {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    match self {
      Self::Engine(err) => write!(f, "{err}"),
      Self::Plan(err) => write!(f, "{err}"),
      Self::Exec(err) => write!(f, "{err}"),
      Self::Kv(err) => write!(f, "{err}"),
      Self::Catalog(err) => write!(f, "{err}"),
      Self::Tenant(err) => write!(f, "{err}"),
      Self::SpiTenant(err) => write!(f, "{err}"),
      Self::AutoId(err) => write!(f, "{err}"),
      Self::Proto(err) => write!(f, "{err}"),
      Self::Scram(err) => write!(f, "{err}"),
      Self::Net(err) => write!(f, "{err}"),
      Self::PgNet(err) => write!(f, "{err}"),
      Self::Io(err) => write!(f, "{err}"),
      Self::Utf8(err) => write!(f, "{err}"),
      Self::ParseInt(err) => write!(f, "{err}"),
      Self::Suite(err) => write!(f, "{err}"),
      Self::Message(message) => f.write_str(message),
    }
  }
}

impl Error for TestError {}

impl From<anydb_pg_engine::Error> for TestError {
  fn from(err: anydb_pg_engine::Error) -> Self {
    Self::Engine(err)
  }
}

impl From<anydb_plan::Error> for TestError {
  fn from(err: anydb_plan::Error) -> Self {
    Self::Plan(err)
  }
}

impl From<anydb_exec::Error> for TestError {
  fn from(err: anydb_exec::Error) -> Self {
    Self::Exec(err)
  }
}

impl From<KvErr> for TestError {
  fn from(err: KvErr) -> Self {
    Self::Kv(err)
  }
}

impl From<anydb_catalog::Error> for TestError {
  fn from(err: anydb_catalog::Error) -> Self {
    Self::Catalog(err)
  }
}

impl From<anydb_tenant::Error> for TestError {
  fn from(err: anydb_tenant::Error) -> Self {
    Self::Tenant(err)
  }
}

impl From<anydb_spi_tenant::TenantErr> for TestError {
  fn from(err: anydb_spi_tenant::TenantErr) -> Self {
    Self::SpiTenant(err)
  }
}

impl From<anydb_autoid::AutoIdErr> for TestError {
  fn from(err: anydb_autoid::AutoIdErr) -> Self {
    Self::AutoId(err)
  }
}

impl From<ProtoError> for TestError {
  fn from(err: ProtoError) -> Self {
    Self::Proto(err)
  }
}

impl From<ScramError> for TestError {
  fn from(err: ScramError) -> Self {
    Self::Scram(err)
  }
}

impl From<anydb_net::Error> for TestError {
  fn from(err: anydb_net::Error) -> Self {
    Self::Net(err)
  }
}

impl From<anydb_pg_net::Error> for TestError {
  fn from(err: anydb_pg_net::Error) -> Self {
    Self::PgNet(err)
  }
}

impl From<io::Error> for TestError {
  fn from(err: io::Error) -> Self {
    Self::Io(err)
  }
}

impl From<FromUtf8Error> for TestError {
  fn from(err: FromUtf8Error) -> Self {
    Self::Utf8(err)
  }
}

impl From<ParseIntError> for TestError {
  fn from(err: ParseIntError) -> Self {
    Self::ParseInt(err)
  }
}

impl From<anydb_diff_tier1::TestError> for TestError {
  fn from(err: anydb_diff_tier1::TestError) -> Self {
    Self::Suite(err)
  }
}

impl From<String> for TestError {
  fn from(message: String) -> Self {
    Self::Message(message)
  }
}

impl From<&'static str> for TestError {
  fn from(message: &'static str) -> Self {
    Self::Message(message.to_owned())
  }
}

/// Engine context over the deterministic simulator.
pub type MockEngine = EngineCtx<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>;

/// SQL session over the deterministic simulator.
pub type MockSession = EmbedSqlSession<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>;

/// Embedded instance over the simulator store and its CDC body.
pub type MockInstance =
  AnyDbInstance<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, BackgroundCdcFeed>;

/// Session opener over the simulator store.
pub type MockOpener = KvOpener<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, BackgroundCdcFeed>;

/// PostgreSQL session server over the simulator store.
pub type MockHook =
  EmbedClusterHook<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, BackgroundCdcFeed>;

pub type MockServer = Server<
  EmbedSqlSession<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>,
  PgReplService<EmbedReplBackend<ScopedMemKvStore, BackgroundCdcFeed>>,
  PgOrgAuth<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>,
  MockHook,
>;

/// Resolves or registers the configured keyspace against a simulator cluster.
fn resolve_keyspace(
  cluster: &MockKvCluster,
  cfg: &AnyDbConfig,
) -> Result<KeyspaceCodec, TestError> {
  Ok(cluster.register_keyspace(&cfg.shared.keyspace)?)
}

/// Builds one engine and its backing simulator cluster.
pub fn engine_parts(cfg: &AnyDbConfig) -> Result<(MockEngine, MockKvCluster), TestError> {
  let cluster = MockKvCluster::new();
  let codec = resolve_keyspace(&cluster, cfg)?;
  let backend = cluster.scoped(codec.clone());
  let plane = Rc::new(TenantPlane::new(backend.clone())?);
  let engine = EngineCtx::from_backend_with_keyspace_and_plane(backend, codec, plane, cfg)?;
  Ok((engine, cluster))
}

/// Builds one engine over a fresh simulator cluster.
pub fn mock_engine(cfg: &AnyDbConfig) -> Result<MockEngine, TestError> {
  engine_parts(cfg).map(|(engine, _)| engine)
}

/// Builds one embedded instance over a fresh simulator cluster.
///
/// # Errors
///
/// Returns a configuration, topology, catalog, plugin or watcher failure.
pub async fn new_instance(cfg: AnyDbConfig) -> Result<(MockInstance, MockKvCluster), TestError> {
  let (engine, cluster) = engine_parts(&cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine(engine, Tso::ZERO)
    .await?;
  Ok((instance, cluster))
}

/// Builds the production-shaped opener over one simulator engine.
pub fn opener(engine: Rc<MockEngine>) -> Result<MockOpener, TestError> {
  Ok(KvOpener::new(engine))
}

/// Builds the production-shaped cluster hook over one simulator engine.
#[must_use]
pub fn hook(engine: Rc<MockEngine>) -> MockHook {
  EmbedClusterHook::<_, _, BackgroundCdcFeed>::with_feed(engine)
}

/// Wraps one engine handle for a session.
#[must_use]
pub fn engine_rc(engine: MockEngine) -> Rc<MockEngine> {
  Rc::new(engine)
}

/// Compile-time references keeping every helper reachable from any suite.
const _: () = {
  let _ = engine_parts;
  let _ = mock_engine;
  let _ = engine_rc;
  let _ = new_instance;
  let _ = opener;
  let _ = hook;
  let _: Option<MockSession> = None;
  let _: Option<MockInstance> = None;
  let _: Option<MockOpener> = None;
  let _: Option<MockServer> = None;
  let _ = shared_table;
  let _: Option<SharedTableSpec<'static>> = None;
};

/// Description of a Mode A table built by [`shared_table`].
#[derive(Debug, Clone, Copy)]
pub struct SharedTableSpec<'a> {
  /// Owning org.
  pub org_id: anydb_base::OrgId,
  /// Owning database.
  pub db_id: anydb_base::DatabaseId,
  /// Owning schema.
  pub schema_id: anydb_base::SchemaId,
  /// Logical table identifier.
  pub table_id: anydb_base::TableId,
  /// Table name.
  pub name: &'a str,
  /// Shared physical template id.
  pub phys_table_id: i64,
  /// Columns in declaration order.
  pub col_li: &'a [(&'a str, anydb_spi_type::SqlType)],
}

/// Convenience constructor for a table in tests.
pub fn shared_table(spec: SharedTableSpec<'_>) -> anydb_plan::TableSnapshot {
  use anydb_base::{ColId, RoleId, TierPolicy};
  use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
  let SharedTableSpec {
    org_id,
    db_id,
    schema_id,
    table_id,
    name,
    phys_table_id,
    col_li,
  } = spec;
  let mut column_li = Vec::with_capacity(col_li.len());
  for (index, (col_name, ty)) in col_li.iter().enumerate() {
    let Ok(col_id) = u32::try_from(index + 1) else {
      break;
    };
    column_li.push(ColumnMeta::new(ColId::new(col_id), col_name, *ty));
  }
  let meta = TableMeta {
    org_id,
    db_id,
    schema_id,
    table_id,
    name: name.into(),
    pg_oid: FIRST_USER_OID + table_id.get() as u32,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}
