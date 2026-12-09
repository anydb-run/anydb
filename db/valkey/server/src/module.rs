//! Static module registration and per-core services of the Valkey engine.

use anydb_base::EngineKind;
use anydb_engine_spi::EngineModuleSpi;
use anydb_tenant::TenantPlane;
use anydb_usage::UsageRollupCfg;
use anydb_valkey_json::JsonStore;
use anydb_valkey_lua::LuaVm;
use anydb_valkey_proto::DEFAULT_PORT;
use anydb_valkey_queue::QueueCfg;
use anydb_valkey_repl::{ValkeyReplSink, ValkeyReplSource};
use anydb_valkey_search::SearchCfg;
use anydb_valkey_store::ValkeyKeyspace;

use crate::{auth::ValkeyAuth, server::ValkeyServer};

/// Default listener port of the Valkey module.
pub const LISTEN_PORT: u16 = DEFAULT_PORT;

/// Statically registered Valkey module.
#[derive(Debug, Clone, Copy, Default)]
pub struct ValkeyModule;

impl EngineModuleSpi for ValkeyModule {
  const KIND: EngineKind = EngineKind::Valkey;
  type Auth = ValkeyAuth;
  type ReplSource = ValkeyReplSource;
  type ReplSink = ValkeyReplSink;
  type Server = ValkeyServer;
}

/// Per-core services shared by every Valkey session.
pub struct ValkeyCore<L, S> {
  /// Tenant control plane for the owning worker core.
  pub tenant: TenantPlane<L, S>,
  /// Billing rollup configuration.
  pub usage: UsageRollupCfg,
  /// Physical keyspace of the Valkey engine plane.
  pub keyspace: ValkeyKeyspace,
  /// Queue subsystem tunables.
  pub queue: QueueCfg,
  /// Full-text search index configuration.
  pub search: SearchCfg,
}

impl<L, S> ValkeyCore<L, S> {
  /// Creates a fresh Lua interpreter for one script execution.
  #[inline]
  #[must_use]
  pub fn lua_vm(&self) -> LuaVm {
    LuaVm::new()
  }

  /// Binds the JSON document store to this core keyspace.
  #[inline]
  #[must_use]
  pub fn json_store(&self) -> JsonStore {
    JsonStore::new(self.keyspace.clone())
  }
}
