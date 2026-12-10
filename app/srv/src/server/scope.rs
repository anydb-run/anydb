//! Bounded module scope of one `serve` call or pinned worker core.
//!
//! A scope owns the state that must outlive every listener of one event loop
//! but must never outlive the loop itself: one TLS acceptor slot shared by all
//! of the core's encrypted listeners and, for Valkey, one asynchronous
//! single-flight initializer plus the runtime it resolves. Dropping the scope
//! at the end of a run releases the acceptor reload watch and every gRPC
//! connection, so a later run on the same thread starts from clean state.

#[cfg(any(feature = "valkey", feature = "oracle"))]
use core::cell::RefCell;
#[cfg(feature = "valkey")]
use std::rc::Rc;

#[cfg(feature = "valkey")]
use anydb::CoreClusterRuntime;
#[cfg(feature = "valkey")]
use anydb_base::KeyspaceId;
#[cfg(any(feature = "valkey", feature = "oracle"))]
use anydb_net::TlsAcceptorSlot;
#[cfg(feature = "valkey")]
use anydb_usage::{UsageRollup, UsageSender};
#[cfg(feature = "valkey")]
use anydb_valkey_server::{ActiveSessionTable, TiKvClient, ValkeyAuth, ValkeyBackend};
#[cfg(feature = "valkey")]
use hio::sync::Mutex;

/// Lifecycle scope shared by the listeners of one event loop.
pub struct ModuleScope {
  /// Certificate material loaded once and hot-reloaded once per scope.
  #[cfg(any(feature = "valkey", feature = "oracle"))]
  pub(crate) tls_slot: RefCell<Option<TlsAcceptorSlot>>,
  /// Single-flight guard over the Valkey runtime initialization.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_init: Mutex<()>,
  /// Resolved Valkey runtime, installed once under `valkey_init`.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_runtime: RefCell<Option<ValkeyRuntime>>,
  /// Cluster connection kept alive while the Valkey runtime is installed.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_plane: RefCell<Option<Rc<CoreClusterRuntime>>>,
  /// Core-level billing ring every Valkey session of this scope reports to.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_usage: RefCell<Option<UsageSender>>,
  /// Rollup draining the billing ring when this scope owns it.
  #[cfg(feature = "valkey")]
  pub(crate) valkey_usage_rollup: RefCell<Option<Rc<RefCell<UsageRollup>>>>,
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
      #[cfg(any(feature = "valkey", feature = "oracle"))]
      tls_slot: RefCell::new(None),
      #[cfg(feature = "valkey")]
      valkey_init: Mutex::new(()),
      #[cfg(feature = "valkey")]
      valkey_runtime: RefCell::new(None),
      #[cfg(feature = "valkey")]
      valkey_plane: RefCell::new(None),
      #[cfg(feature = "valkey")]
      valkey_usage: RefCell::new(None),
      #[cfg(feature = "valkey")]
      valkey_usage_rollup: RefCell::new(None),
    }
  }

  /// Installs the core-level billing ring used by every Valkey session.
  #[cfg(all(feature = "valkey", feature = "pg"))]
  pub(crate) fn set_valkey_usage(&self, sender: UsageSender) {
    *self.valkey_usage.borrow_mut() = Some(sender);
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
  /// Billing ring every session of this runtime reports to.
  pub(crate) usage: UsageSender,
}
