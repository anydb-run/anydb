//! Deterministic single-core TLS snapshot reload watcher backed by `hio_sync::watch`.

use std::cell::Cell;

use anydb_spi_net::{NetErr, NetResult, TlsReloadWatcher, TlsSnapshot};
use hio_sync::watch::{self, WatchTx};

/// In-memory TLS watcher supporting deterministic certificate rotation and version bumps.
pub struct MemTlsWatcher {
  tx: WatchTx<Option<TlsSnapshot>>,
  next_ver: Cell<u64>,
}

impl Default for MemTlsWatcher {
  fn default() -> Self {
    Self::new()
  }
}

impl MemTlsWatcher {
  /// Creates an empty watcher with no loaded certificate snapshot.
  pub fn new() -> Self {
    let (tx, _rx) = watch::channel(None);
    Self {
      tx,
      next_ver: Cell::new(0),
    }
  }

  /// Creates a watcher seeded with an initial TLS snapshot.
  pub fn with_initial(snapshot: TlsSnapshot) -> Self {
    let ver = snapshot.ver;
    let (tx, _rx) = watch::channel(Some(snapshot));
    Self {
      tx,
      next_ver: Cell::new(ver),
    }
  }

  /// Publishes a rotated certificate and ALPN list with a strictly incremented version.
  pub fn rotate(
    &self,
    cert_der: impl Into<Box<[u8]>>,
    alpn_li: impl Into<Box<[Box<str>]>>,
  ) -> NetResult<u64> {
    let ver = self.next_ver.get().saturating_add(1);
    self.next_ver.set(ver);
    let snapshot = TlsSnapshot {
      ver,
      cert_der: cert_der.into(),
      alpn_li: alpn_li.into(),
    };
    self.tx.send(Some(snapshot))?;
    Ok(ver)
  }

  /// Installs a caller-supplied TLS snapshot and wakes all waiting watchers.
  pub fn install(&self, snapshot: TlsSnapshot) -> NetResult<()> {
    if snapshot.ver > self.next_ver.get() {
      self.next_ver.set(snapshot.ver);
    }
    self.tx.send(Some(snapshot))?;
    Ok(())
  }

  /// Closes the watcher so subsequent waits without a newer snapshot return [`NetErr::Closed`].
  pub fn close(&self) {
    self.tx.close();
  }
}

impl TlsReloadWatcher for MemTlsWatcher {
  fn current(&self) -> Option<TlsSnapshot> {
    self.tx.borrow().clone()
  }

  async fn wait_changed(&self, after_ver: u64) -> NetResult<TlsSnapshot> {
    let mut rx = self.tx.subscribe();
    loop {
      {
        let guard = rx.borrow_and_update();
        if let Some(snapshot) = guard.as_ref()
          && snapshot.ver > after_ver
        {
          return Ok(snapshot.clone());
        }
      }
      rx.changed().await.map_err(|_| NetErr::Closed)?;
    }
  }
}
