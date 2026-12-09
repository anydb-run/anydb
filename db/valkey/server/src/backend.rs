//! Storage backend bridge, active session kill tracking and per-tenant Lua state.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{
  DatabaseId, EngineKind, KeyspaceId, KeyspaceLayout, KeyspaceSlot, RootScope, TenantId,
};
use anydb_grpc::{GrpcCompression, GrpcCompressionCfg};
pub use anydb_kv::TiKvClient;
#[cfg(feature = "mock")]
use anydb_kv::{KeyspaceCodec, KvBackend, MockCluster, MockTiKvClient};
use anydb_kv::{PdClient, connect_transport, resolve_keyspace};
#[cfg(feature = "mock")]
use anydb_tenant::TiKvTenantStore;
use anydb_valkey_lua::{FunctionRegistry, ScriptStore};
use anydb_valkey_store::{Result as StoreResult, ValkeyKeyspace, ValkeyStore};
use hio::{
  select,
  sync::{AbortSource, AbortToken},
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  server::ValkeyServer,
  session::ValkeySession,
};

/// Live connection identity and kill handle tracked per worker core.
pub(crate) struct ActiveSession {
  pub(crate) tenant_name: LocalHipStr<'static>,
  pub(crate) user: LocalHipStr<'static>,
  pub(crate) abort: AbortSource,
}

/// Per-core active session registry used by `CLIENT KILL`.
#[derive(Default)]
pub struct ActiveSessionTable(RefCell<HashMap<u64, ActiveSession>>);

impl ActiveSessionTable {
  /// Creates an empty session registry.
  #[must_use]
  pub fn new() -> Self {
    Self(RefCell::new(HashMap::new()))
  }

  /// Registers one active connection's kill handle.
  pub(crate) fn register(&self, session: &ValkeySession, abort: AbortSource) {
    let (tenant_name, user) = active_identity(session);
    self.0.borrow_mut().insert(
      session.client_id,
      ActiveSession {
        tenant_name,
        user,
        abort,
      },
    );
  }

  /// Refreshes tracked tenant/user metadata after `AUTH` or `HELLO AUTH`.
  pub(crate) fn sync(&self, session: &ValkeySession) {
    if let Some(entry) = self.0.borrow_mut().get_mut(&session.client_id) {
      let (tenant_name, user) = active_identity(session);
      entry.tenant_name = tenant_name;
      entry.user = user;
    }
  }

  /// Removes one closed or parked connection from active tracking.
  pub(crate) fn remove(&self, client_id: u64) {
    self.0.borrow_mut().remove(&client_id);
  }

  /// Kills one active connection by wire `client_id`.
  pub(crate) fn kill_by_id(&self, client_id: u64) -> u64 {
    if let Some(entry) = self.0.borrow_mut().remove(&client_id) {
      entry.abort.abort();
      1
    } else {
      0
    }
  }

  /// Kills every active connection in `tenant_name` authenticated as `user`.
  pub(crate) fn kill_by_user(
    &self,
    tenant_name: &str,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.0.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id
        && entry.tenant_name.as_str() == tenant_name
        && entry.user.as_str() == user
      {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }
}

/// Resolves whenever either listener shutdown or session kill triggers.
pub(crate) async fn await_either_abort(abort: &AbortToken, kill: &AbortToken) {
  let _ = select(abort.aborted(), kill.aborted()).await;
}

fn active_identity(session: &ValkeySession) -> (LocalHipStr<'static>, LocalHipStr<'static>) {
  match &session.identity {
    Some(id) => (id.tenant_name.clone(), id.role_name.clone()),
    None => (LocalHipStr::from(""), LocalHipStr::from("")),
  }
}

/// Per-tenant Lua function registry and `EVAL` script cache.
#[derive(Default)]
pub(crate) struct TenantLuaState {
  pub(crate) registry: Rc<FunctionRegistry>,
  pub(crate) script_store: Rc<ScriptStore>,
  pub(crate) func_epoch: u64,
  pub(crate) last_sync_ms: u64,
}

/// Process-local shared mock storage handle for `anydbd --mock`.
#[cfg(feature = "mock")]
#[derive(Clone)]
pub struct SharedMockValkey {
  cluster: MockCluster,
  keyspace_id: KeyspaceId,
}

#[cfg(feature = "mock")]
impl Default for SharedMockValkey {
  fn default() -> Self {
    Self::new()
  }
}

#[cfg(feature = "mock")]
impl SharedMockValkey {
  /// Allocates a fresh in-memory cluster holding a default Valkey keyspace.
  #[must_use]
  pub fn new() -> Self {
    let cluster = MockCluster::new();
    let meta = cluster.add_keyspace("valkey");
    let raw_id = meta.id.unwrap_or(1).max(1);
    let keyspace_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF)).unwrap_or_default();
    Self {
      cluster,
      keyspace_id,
    }
  }

  /// Borrows the underlying shared mock cluster for failover and conflict tests.
  #[must_use]
  pub fn cluster(&self) -> &MockCluster {
    &self.cluster
  }

  /// Builds the tenant control-plane store over this shared mock cluster.
  #[must_use]
  pub fn tenant_store(&self, prefix: &str) -> TiKvTenantStore<KvBackend> {
    TiKvTenantStore::new(KvBackend::Mock(MockTiKvClient::new(
      self.cluster.clone(),
      KeyspaceCodec::new(self.keyspace_id, prefix),
    )))
  }
}

/// Connection parameters for wiring a real PD/TiKV cluster into [`ValkeyServer`].
#[derive(Debug, Clone)]
pub struct ValkeyTikvCfg {
  /// Configured PD endpoints.
  pub pd_endpoint_li: Vec<String>,
  /// Keyspace prefix (or explicit name when `keyspace_id` is unset).
  pub keyspace: String,
  /// Optional explicit 24-bit API v2 keyspace id.
  pub keyspace_id: Option<KeyspaceId>,
  /// Create the keyspace via PD if it does not yet exist.
  pub auto_create_keyspace: bool,
  /// Enable outbound gRPC gzip compression.
  pub grpc_gzip: bool,
  /// Gzip level when compression is enabled.
  pub grpc_gzip_level: u8,
  /// Minimum outbound message byte length before gzip kicks in.
  pub grpc_compress_min_byte: usize,
  /// Maximum decoded gRPC response body size in bytes.
  pub grpc_max_decode_byte: usize,
  /// Whether to advertise accepted response compression encodings.
  pub grpc_accept_encoding: bool,
}

/// Control-plane and data-plane clients sharing one PD/TiKV transport.
///
/// The control plane owns `<prefix>_sys`, so tenant metadata and cluster-wide
/// `SYS_CONN_LEASE` rows never land in the Valkey data keyspace; the data plane
/// owns `<prefix>_valkey` and serves store commands and Lua `redis.call`.
#[derive(Clone)]
pub struct ValkeyTikvConn {
  /// Client bound to the `<prefix>_sys` control plane.
  pub sys_client: TiKvClient,
  /// Client bound to the `<prefix>_valkey` data plane.
  pub data_client: TiKvClient,
  /// Resolved Valkey data keyspace identifier.
  pub keyspace_id: KeyspaceId,
  /// Resolved Valkey data keyspace name.
  pub prefix: String,
}

/// Connects one real single-core transport and resolves both Valkey keyspaces.
///
/// A caller-provided `keyspace_id` selects one explicit keyspace for both
/// planes; otherwise the control plane resolves `<prefix>_sys` and the data
/// plane resolves `<prefix>_valkey`.
///
/// # Errors
///
/// Returns connection, keyspace resolution, or transport initialization errors.
pub async fn connect_tikv(cfg: &ValkeyTikvCfg) -> Result<ValkeyTikvConn> {
  if cfg.pd_endpoint_li.is_empty() {
    return Err(Error::Protocol("pd_endpoint_li must not be empty"));
  }
  let pd = PdClient::connect_li(cfg.pd_endpoint_li.clone(), Default::default())
    .await
    .map_err(|_| Error::Protocol("valkey PD connection failed"))?;
  let (sys_scope, data_scope) = match cfg.keyspace_id {
    Some(id) => (RootScope::Id(id), RootScope::Id(id)),
    None => {
      let layout = KeyspaceLayout::new(&cfg.keyspace).map_err(Error::Base)?;
      let sys_name = layout.sys_name();
      let data_name = layout.engine_name(EngineKind::Valkey);
      (
        RootScope::named(sys_name.as_str()).map_err(Error::Base)?,
        RootScope::named(data_name.as_str()).map_err(Error::Base)?,
      )
    }
  };
  let sys_keyspace = resolve_keyspace(&pd, &sys_scope, cfg.auto_create_keyspace)
    .await
    .map_err(|_| Error::Protocol("valkey sys keyspace resolution failed"))?;
  let data_keyspace = resolve_keyspace(&pd, &data_scope, cfg.auto_create_keyspace)
    .await
    .map_err(|_| Error::Protocol("valkey keyspace resolution failed"))?;
  let compression = GrpcCompressionCfg {
    outbound: if cfg.grpc_gzip {
      GrpcCompression::gzip(cfg.grpc_gzip_level, cfg.grpc_compress_min_byte)
    } else {
      GrpcCompression::None
    },
    max_decode_byte_cnt: cfg.grpc_max_decode_byte,
    accept_encoding: cfg.grpc_accept_encoding,
  };
  let transport = connect_transport(Rc::new(pd), compression)
    .await
    .map_err(|_| Error::Protocol("valkey TiKV transport failed"))?;
  transport.register_keyspace(KeyspaceSlot::Sys, sys_keyspace.clone());
  transport.register_keyspace(
    KeyspaceSlot::Engine(EngineKind::Valkey),
    data_keyspace.clone(),
  );
  let sys_client = transport.client_for_slot_with(KeyspaceSlot::Sys, sys_keyspace);
  let data_client = transport.client_for_slot_with(
    KeyspaceSlot::Engine(EngineKind::Valkey),
    data_keyspace.clone(),
  );
  Ok(ValkeyTikvConn {
    sys_client,
    data_client,
    keyspace_id: data_keyspace.id(),
    prefix: data_keyspace.name().to_owned(),
  })
}

/// Physical key-value client driving [`ValkeyStore`] commands.
#[derive(Clone)]
pub(crate) enum ValkeyDataStore {
  TiKv(TiKvClient),
  #[cfg(feature = "mock")]
  Mock(MockTiKvClient),
}

/// Open [`ValkeyStore`] bound to a single tenant and logical database.
pub(crate) enum StoreHandle {
  TiKv(ValkeyStore<TiKvClient>),
  #[cfg(feature = "mock")]
  Mock(ValkeyStore<MockTiKvClient>),
}

/// Per-core store configuration shared by wire commands and Lua `redis.call`.
#[derive(Clone)]
pub(crate) struct ValkeyBackend {
  store: ValkeyDataStore,
  keyspace: ValkeyKeyspace,
  touched_db: RefCell<HashMap<TenantId, HashSet<u64>>>,
}

impl ValkeyBackend {
  /// Wraps one live TiKV client and keyspace codec.
  pub(crate) fn tikv(client: TiKvClient, keyspace: ValkeyKeyspace) -> Self {
    Self {
      store: ValkeyDataStore::TiKv(client),
      keyspace,
      touched_db: RefCell::new(HashMap::new()),
    }
  }

  /// Wraps one mock TiKV cluster client for in-memory integration tests.
  #[cfg(feature = "mock")]
  pub(crate) fn mock(client: MockTiKvClient, keyspace: ValkeyKeyspace) -> Self {
    Self {
      store: ValkeyDataStore::Mock(client),
      keyspace,
      touched_db: RefCell::new(HashMap::new()),
    }
  }

  /// Borrows the underlying key-value client variant.
  #[inline]
  pub(crate) fn data_store(&self) -> &ValkeyDataStore {
    &self.store
  }

  /// Records a logical database visited by `tenant_id`, returning whether it was newly seen.
  pub(crate) fn record_db(&self, tenant_id: TenantId, db_id: DatabaseId) -> bool {
    let mut map = self.touched_db.borrow_mut();
    map.entry(tenant_id).or_default().insert(db_id.get())
  }

  /// Drops cached local database tracking for `tenant_id` after `FLUSHALL`.
  pub(crate) fn clear_tenant_db(&self, tenant_id: TenantId) {
    self.touched_db.borrow_mut().remove(&tenant_id);
  }

  /// Sorted list of databases touched by `tenant_id`, always including database `0`.
  pub(crate) fn db_id_li(&self, tenant_id: TenantId) -> Vec<u64> {
    let map = self.touched_db.borrow();
    let mut set = HashSet::new();
    set.insert(0_u64);
    if let Some(existing) = map.get(&tenant_id) {
      for db in existing {
        set.insert(*db);
      }
    }
    let mut li: Vec<u64> = set.into_iter().collect();
    li.sort_unstable();
    li
  }

  /// Opens a [`ValkeyStore`] scoped to `(tenant_id, db_id)`.
  pub(crate) fn open(&self, tenant_id: TenantId, db_id: DatabaseId) -> StoreResult<StoreHandle> {
    self.record_db(tenant_id, db_id);
    match &self.store {
      ValkeyDataStore::TiKv(client) => Ok(StoreHandle::TiKv(ValkeyStore::new(
        client.clone(),
        self.keyspace.clone(),
        tenant_id,
        db_id,
      )?)),
      #[cfg(feature = "mock")]
      ValkeyDataStore::Mock(client) => Ok(StoreHandle::Mock(ValkeyStore::new(
        client.clone(),
        self.keyspace.clone(),
        tenant_id,
        db_id,
      )?)),
    }
  }
}

/// Dispatches an async block uniformly across [`StoreHandle`] variants without `dyn`.
macro_rules! with_store {
  ($handle:expr, $store:ident => $body:expr) => {
    match $handle {
      crate::backend::StoreHandle::TiKv($store) => $body,
      #[cfg(feature = "mock")]
      crate::backend::StoreHandle::Mock($store) => $body,
    }
  };
}

pub(crate) use with_store;

impl ValkeyServer {
  /// Attaches a shared in-memory mock TiKV cluster scoped to `prefix`.
  #[cfg(feature = "mock")]
  #[must_use]
  pub fn with_shared_mock(self, mock: &SharedMockValkey, prefix: &str) -> Self {
    let client = MockTiKvClient::new(
      mock.cluster.clone(),
      KeyspaceCodec::new(mock.keyspace_id, prefix),
    );
    let keyspace = ValkeyKeyspace::new(mock.keyspace_id, prefix);
    self.with_mock_store(client, keyspace)
  }

  /// Attaches a live TiKV client scoped to `keyspace_id` and `prefix`.
  #[must_use]
  pub fn with_tikv_prefix(self, client: TiKvClient, keyspace_id: KeyspaceId, prefix: &str) -> Self {
    let keyspace = ValkeyKeyspace::new(keyspace_id, prefix);
    self.with_tikv(client, keyspace)
  }

  /// Shares the active-session table across listeners on the same reactor.
  #[must_use]
  pub fn with_shared_active_table(mut self, active: Rc<ActiveSessionTable>) -> Self {
    self.active = active;
    self
  }
}
