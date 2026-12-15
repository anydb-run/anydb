//! Bounded module scope of one `serve` call or pinned worker core.
//!
//! A scope owns the state that must outlive every listener of one event loop
//! but must never outlive the loop itself: one TLS acceptor slot shared by all
//! of the core's encrypted listeners and, for MariaDB and Valkey, one
//! asynchronous single-flight initializer, the runtime it resolves and the
//! billing producer the topology installs before the listeners start. Dropping
//! the scope at the end of a run releases the acceptor reload watch and every
//! gRPC connection, so a later run on the same thread starts from clean state.

#[cfg(any(
  feature = "pg",
  feature = "mariadb",
  feature = "valkey",
  feature = "oracle"
))]
use core::cell::RefCell;
#[cfg(any(feature = "pg", feature = "mariadb", feature = "valkey"))]
use std::rc::Rc;

#[cfg(any(feature = "mariadb", feature = "valkey"))]
use anydb::CoreClusterRuntime;
#[cfg(feature = "valkey")]
use anydb_base::KeyspaceId;
#[cfg(any(feature = "pg", feature = "valkey"))]
use anydb_base::cpu::GroupCache;
#[cfg(feature = "mariadb")]
use anydb_mariadb_server::{MariaDbAuthPlane, engine::MariaDbEngine};
#[cfg(any(feature = "mariadb", feature = "valkey", feature = "oracle"))]
use anydb_net::TlsAcceptorSlot;
#[cfg(any(feature = "valkey", feature = "mariadb"))]
use anydb_usage::UsageSender;
#[cfg(feature = "valkey")]
use anydb_valkey_server::{ActiveSessionTable, TiKvClient, ValkeyAuth, ValkeyBackend};
#[cfg(any(feature = "mariadb", feature = "valkey"))]
use hio::sync::Mutex;

/// Lifecycle scope shared by the listeners of one event loop.
pub struct ModuleScope {
  /// One policy reader for all engines and listeners on this worker.
  #[cfg(any(feature = "pg", feature = "valkey"))]
  pub(super) group_cache: RefCell<Option<Rc<GroupCache>>>,
  /// Certificate material loaded once and hot-reloaded once per scope.
  #[cfg(any(feature = "mariadb", feature = "valkey", feature = "oracle"))]
  pub(crate) tls_slot: RefCell<Option<TlsAcceptorSlot>>,
  /// Single-flight guard over the MariaDB runtime initialization.
  #[cfg(feature = "mariadb")]
  pub(crate) mariadb_init: Mutex<()>,
  /// Resolved MariaDB runtime, installed once under `mariadb_init`.
  #[cfg(feature = "mariadb")]
  pub(crate) mariadb_runtime: RefCell<Option<MariaDbRuntime>>,
  /// Cluster connection kept alive while the MariaDB runtime is installed.
  #[cfg(feature = "mariadb")]
  pub(crate) mariadb_plane: RefCell<Option<Rc<CoreClusterRuntime>>>,
  /// Single-flight guard over the Valkey runtime initialization.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_init: Mutex<()>,
  /// Resolved Valkey runtime, installed once under `valkey_init`.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_runtime: RefCell<Option<ValkeyRuntime>>,
  /// Cluster connection kept alive while the Valkey runtime is installed.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_plane: RefCell<Option<Rc<CoreClusterRuntime>>>,
  /// Core-level billing ring every module-engine session of this scope
  /// reports to, whichever protocol engine owns the session.
  #[cfg(any(feature = "valkey", feature = "mariadb"))]
  pub(crate) module_usage: RefCell<Option<UsageSender>>,
}

impl Default for ModuleScope {
  fn default() -> Self {
    Self::new()
  }
}

impl ModuleScope {
  /// Creates an empty scope.
  pub const fn new() -> Self {
    Self {
      #[cfg(any(feature = "pg", feature = "valkey"))]
      group_cache: RefCell::new(None),
      #[cfg(any(feature = "mariadb", feature = "valkey", feature = "oracle"))]
      tls_slot: RefCell::new(None),
      #[cfg(feature = "mariadb")]
      mariadb_init: Mutex::new(()),
      #[cfg(feature = "mariadb")]
      mariadb_runtime: RefCell::new(None),
      #[cfg(feature = "mariadb")]
      mariadb_plane: RefCell::new(None),
      #[cfg(feature = "valkey")]
      valkey_init: Mutex::new(()),
      #[cfg(feature = "valkey")]
      valkey_runtime: RefCell::new(None),
      #[cfg(feature = "valkey")]
      valkey_plane: RefCell::new(None),
      #[cfg(any(feature = "valkey", feature = "mariadb"))]
      module_usage: RefCell::new(None),
    }
  }

  /// Installs the core-level billing ring used by every module-engine session.
  #[cfg(any(feature = "valkey", feature = "mariadb"))]
  pub(crate) fn set_module_usage(&self, sender: UsageSender) {
    *self.module_usage.borrow_mut() = Some(sender);
  }
}

/// Shared login resolver and storage engine of one MariaDB core.
#[cfg(feature = "mariadb")]
#[derive(Clone)]
pub(crate) struct MariaDbRuntime {
  /// Shared login resolver and connection-slot accounting.
  pub(crate) auth: Rc<MariaDbAuthPlane>,
  /// Shared storage engine over the MariaDB data keyspace.
  pub(crate) engine: Rc<MariaDbEngine>,
}

/// Data-plane client and resolved keyspace of one Valkey runtime.
#[cfg(feature = "valkey")]
#[derive(Clone)]
pub(crate) struct ValkeyData {
  /// Cluster-backed client.
  pub(crate) client: TiKvClient,
  /// Keyspace identifier of the Valkey data view.
  pub(crate) keyspace_id: KeyspaceId,
  /// Keyspace prefix of the Valkey data view.
  pub(crate) prefix: String,
}

/// Auth plane, active-session registry and data plane of one core.
#[cfg(feature = "valkey")]
#[derive(Clone)]
pub(crate) struct ValkeyRuntime {
  /// Shared login resolver.
  pub(crate) auth: Rc<ValkeyAuth>,
  /// Shared active-session registry.
  pub(crate) active: Rc<ActiveSessionTable>,
  /// Shared store cache used by every listener and the background GC.
  pub(crate) backend: Rc<ValkeyBackend<TiKvClient>>,
  /// Resolved `<prefix>_sys` client used for control-plane metadata.
  pub(crate) control: TiKvClient,
  /// Billing ring every session of this runtime reports to.
  pub(crate) usage: UsageSender,
}
