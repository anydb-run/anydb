//! Node-level cluster listener seam of one server core.
//!
//! A standalone PostgreSQL server keeps only its per-core cancel registry: it
//! never polls a cluster change stream. An embedding application may attach a
//! node-level listener fed by the `SYS_NOTIFY_LOG` change stream and a
//! `SYS_CANCEL_SIGNAL` consumer instead. Both listeners are built through
//! [`ClusterHookSpi`], whose default implementation returns `None`.

use core::future::Future;

use anydb_catalog::WireSecret;

use crate::Result;

/// One wire cancel request whose secret the protocol server must verify.
///
/// The engine listener owns the signal row but not the active connection's
/// secret, so it hands the fixed-width presented value to the server that does.
pub struct WireCancel {
  /// Target backend process id.
  pub pid: u32,
  /// Secret bytes the client presented.
  pub secret: WireSecret,
}

/// One node-level notification fan-out listener.
///
/// The listener owns the node-level fan-out and delivers each matching
/// notification to the sessions subscribed to its `(tenant, database, channel)`.
pub trait NotifyListenerSpi {
  /// Polls one ordered change batch and enqueues every matching frame.
  ///
  /// # Errors
  ///
  /// Returns the CDC subscription or worker wake failure that ends the poll.
  fn poll(&mut self) -> impl Future<Output = Result<()>>;
}

/// One cross-node cancel-signal listener.
///
/// The listener consumes `SYS_CANCEL_SIGNAL` rows and aborts the local session
/// whose backend `pid` the signal targets.
pub trait CancelListenerSpi {
  /// Polls the live signals and aborts every matching local session.
  ///
  /// # Errors
  ///
  /// Returns the catalog read failure that ends the poll.
  fn poll(&mut self) -> impl Future<Output = Result<()>>;

  /// Drains the local backend pids aborted by the latest [`Self::poll`].
  ///
  /// The server aborts its per-core [`CancelRegistry`](anydb_net::CancelRegistry)
  /// for every returned pid, so a signal interrupts both an in-flight query
  /// and a session parked on `LISTEN`.
  fn take_pid_li(&mut self) -> Vec<u32> {
    Vec::new()
  }

  /// Drains the wire-secret signals the owning server must verify.
  ///
  /// A real wire session keeps its cancel secret in the server registry, so a
  /// signal that only carries `CancelAuth::WireSecret` has to reach
  /// [`Server`](crate::Server) before it can abort an active or parked
  /// connection. The default listener never delegates a signal.
  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel> {
    Vec::new()
  }
}

/// Builds the optional node-level listeners of one server core.
///
/// Both builders are empty by default: a standalone server never constructs a
/// cluster listener and therefore never polls `SYS_NOTIFY_LOG` or
/// `SYS_CANCEL_SIGNAL`. The `app/embed` assembly overrides them in `04s6b`.
pub trait ClusterHookSpi {
  /// Node-level notification listener type.
  type Notify: NotifyListenerSpi;
  /// Cross-node cancel-signal listener type.
  type Cancel: CancelListenerSpi;

  /// Builds the notification listener, or `None` when none is wired.
  fn notify_listener(&mut self) -> Option<Self::Notify> {
    None
  }

  /// Builds the cancel-signal listener, or `None` when none is wired.
  fn cancel_listener(&mut self) -> Option<Self::Cancel> {
    None
  }

  /// Persists one wire `CancelRequest` for the owning compute node.
  ///
  /// A standalone server never forwards a cancel request, so the default
  /// implementation succeeds without touching storage. A clustered hook writes
  /// the authenticated signal into the target node's `SYS_CANCEL_SIGNAL`
  /// prefix where that node's zero-polling listener consumes it.
  fn forward_cancel(
    &self,
    _target_node_id: u32,
    _pid: u32,
    _secret: &[u8],
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }
}

/// No-op listener used by the standalone [`NoClusterHook`].
pub struct NoClusterListener;

impl NotifyListenerSpi for NoClusterListener {
  async fn poll(&mut self) -> Result<()> {
    Ok(())
  }
}

impl CancelListenerSpi for NoClusterListener {
  async fn poll(&mut self) -> Result<()> {
    Ok(())
  }
}

/// Cluster hook of a standalone server: it builds no listener.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoClusterHook;

impl ClusterHookSpi for NoClusterHook {
  type Notify = NoClusterListener;
  type Cancel = NoClusterListener;
}
