//! Node-level cluster listener seam of one server core.
//!
//! A standalone PostgreSQL server keeps only its per-core cancel registry: it
//! never polls a cluster change stream. An embedding application may attach a
//! node-wide [`NotifyHub`](crate::notify::hub::NotifyHub) fed by the
//! `SYS_NOTIFY_LOG` change stream and a `SYS_CANCEL_SIGNAL` consumer instead.
//! Both listeners are built through [`ClusterHookSpi`], whose default
//! implementation returns `None`, so every existing call site keeps compiling
//! unchanged.

use core::future::Future;

use crate::Result;

/// One node-level notification fan-out listener.
///
/// The listener owns the node-wide hub and pushes each delivered frame into the
/// local session queue that subscribed to its `(tenant, database, channel)`.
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
