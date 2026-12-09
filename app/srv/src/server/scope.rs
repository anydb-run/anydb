//! Bounded module scope of one `serve` call or pinned worker core.
//!
//! A scope owns the state that must outlive every listener of one event loop
//! but must never outlive the loop itself: one TLS acceptor slot shared by all
//! of the core's encrypted listeners and, for Valkey, one asynchronous
//! single-flight initializer plus the runtime it resolves. Dropping the scope
//! at the end of a run releases the acceptor reload watch and every gRPC
//! connection, so a later run on the same thread starts from clean state.

#[cfg(any(
  feature = "valkey",
  feature = "oracle",
  all(feature = "mariadb", feature = "mock")
))]
use core::cell::RefCell;
#[cfg(feature = "valkey")]
use std::rc::Rc;

#[cfg(feature = "valkey")]
use anydb::CoreClusterRuntime;
#[cfg(feature = "valkey")]
use anydb_base::KeyspaceId;
#[cfg(any(
  feature = "valkey",
  feature = "oracle",
  all(feature = "mariadb", feature = "mock")
))]
use anydb_net::TlsAcceptorSlot;
#[cfg(all(feature = "valkey", feature = "mock"))]
use anydb_valkey_server::SharedMockValkey;
#[cfg(feature = "valkey")]
use anydb_valkey_server::{ActiveSessionTable, TiKvClient, ValkeyAuth};
#[cfg(feature = "valkey")]
use hio::sync::Mutex;

/// Lifecycle scope shared by the listeners of one event loop.
pub(crate) struct ModuleScope {
  /// Certificate material loaded once and hot-reloaded once per scope.
  #[cfg(any(
    feature = "valkey",
    feature = "oracle",
    all(feature = "mariadb", feature = "mock")
  ))]
  pub(crate) tls_slot: RefCell<Option<TlsAcceptorSlot>>,
  /// Single-flight guard over the Valkey runtime initialization.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_init: Mutex<()>,
  /// Resolved Valkey runtime, installed once under `valkey_init`.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_runtime: RefCell<Option<ValkeyRuntime>>,
}

impl ModuleScope {
  /// Creates an empty scope.
  pub(crate) const fn new() -> Self {
    Self {
      #[cfg(any(
        feature = "valkey",
        feature = "oracle",
        all(feature = "mariadb", feature = "mock")
      ))]
      tls_slot: RefCell::new(None),
      #[cfg(feature = "valkey")]
      valkey_init: Mutex::new(()),
      #[cfg(feature = "valkey")]
      valkey_runtime: RefCell::new(None),
    }
  }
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

/// Storage plane backing one Valkey runtime.
#[cfg(feature = "valkey")]
#[derive(Clone)]
pub(crate) enum ValkeyPlane {
  /// Real PD/TiKV cluster connection, kept alive with the scope.
  Cluster(Rc<CoreClusterRuntime>),
  /// Deterministic in-process store of a standalone mock listener.
  #[cfg(feature = "mock")]
  Mock(SharedMockValkey),
}

/// Auth plane, active-session registry and data plane of one core.
#[cfg(feature = "valkey")]
#[derive(Clone)]
pub(crate) struct ValkeyRuntime {
  /// Storage plane the runtime was resolved from.
  pub(crate) plane: ValkeyPlane,
  /// Shared login resolver.
  pub(crate) auth: Rc<ValkeyAuth>,
  /// Shared active-session registry.
  pub(crate) active: Rc<ActiveSessionTable>,
  /// Resolved data plane, absent for a standalone mock listener.
  pub(crate) data: Option<ValkeyData>,
}
