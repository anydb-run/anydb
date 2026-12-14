//! Driver hook that releases the durable slot of a parked MariaDB socket.
//!
//! The driver never reopens the executor of a parked connection it closes, so
//! the `SYS_CONN_LEASE` row must be released here instead of in
//! [`crate::idle::MariaDbIdle`].

use core::cell::RefCell;
use std::rc::Rc;

use anydb_engine_spi::{ConnLease, EngineAuthSpi};
use anydb_kv::{KvClient, TiKvClient};
use anydb_net::CoreHook;
use ihash::HashMap;

use crate::{
  auth::MariaDbAuthPlane,
  engine::MariaDbEngine,
  server::{MariaDbConn, MariaDbServer},
};

/// Driver hook that releases the connection slot of a parked socket.
pub struct MariaDbHook<B: KvClient = TiKvClient> {
  /// Shared per-core login resolver.
  pub(crate) auth: Rc<MariaDbAuthPlane<B>>,
  /// Reserved connection slot of every live driver identifier.
  pub(crate) guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// Shared engine observed through the first started connection.
  pub(crate) engine: RefCell<Option<Rc<MariaDbEngine<B>>>>,
}

impl<B: KvClient> CoreHook<MariaDbServer<B>> for MariaDbHook<B> {
  fn conn_started(&self, id: u64, conn: &mut MariaDbConn<B>) {
    conn.id = id;
    conn.session.connection_id = id;
    let fresh = conn.session.register_process();
    if let Some(engine) = conn.session.engine.as_ref() {
      if fresh {
        engine.status().conn_opened(engine.process_cnt());
      }
      *self.engine.borrow_mut() = Some(Rc::clone(engine));
    }
    if let Some(lease) = conn.lease.take() {
      self.guard.borrow_mut().insert(id, lease);
    }
  }

  async fn conn_closed(&self, id: u64) {
    if let Some(engine) = self.engine.borrow().as_ref() {
      engine.process_unregister(id);
    }
    let lease = self.guard.borrow_mut().remove(&id);
    if let Some(lease) = lease {
      let _ = self.auth.release_conn_lease(lease).await;
    }
  }
}
