//! Recording [`CoreHook`] implementation backed by `hio_sync::Gate`.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_net::{CoreHook, NetResult};
use hio_sync::{Gate, GateCloseFut, GateGuardOwned};

/// Lifecycle event captured by [`MemCoreHook`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookEvent {
  /// Shard entered execution on `core_id`.
  CoreEnter {
    /// Core shard identifier.
    core_id: usize,
  },
  /// Connection was admitted into the gate.
  ConnAccept {
    /// Core shard identifier.
    core_id: usize,
    /// Accepted connection identifier.
    conn_id: u64,
  },
  /// Connection was rejected because the gate was draining.
  ConnReject {
    /// Core shard identifier.
    core_id: usize,
    /// Rejected connection identifier.
    conn_id: u64,
  },
  /// Admitted connection resumed after idle park.
  ConnResume {
    /// Core shard identifier.
    core_id: usize,
    /// Resumed connection identifier.
    conn_id: u64,
  },
  /// Admitted connection closed and released its gate guard.
  ConnClose {
    /// Core shard identifier.
    core_id: usize,
    /// Closed connection identifier.
    conn_id: u64,
  },
  /// Core began graceful drain and closed admission.
  DrainStart {
    /// Core shard identifier.
    core_id: usize,
  },
}

/// Deterministic single-core [`CoreHook`] recording events and gating graceful drain.
pub struct MemCoreHook {
  gate: Rc<Gate>,
  event_li: RefCell<Vec<HookEvent>>,
}

impl Default for MemCoreHook {
  fn default() -> Self {
    Self::new()
  }
}

impl MemCoreHook {
  /// Creates an open hook with zero active connections and an empty event log.
  pub fn new() -> Self {
    Self {
      gate: Rc::new(Gate::new()),
      event_li: RefCell::new(Vec::new()),
    }
  }

  /// Borrows the underlying [`Gate`] driving graceful drain.
  pub fn gate(&self) -> &Rc<Gate> {
    &self.gate
  }

  /// Returns the number of admitted connections still holding a gate guard.
  pub fn active_cnt(&self) -> usize {
    self.gate.active_cnt()
  }

  /// Returns `true` once draining has started and new admissions are rejected.
  pub fn is_draining(&self) -> bool {
    self.gate.is_closed()
  }

  /// Returns a snapshot copy of all recorded lifecycle events in order.
  pub fn event_li(&self) -> Vec<HookEvent> {
    self.event_li.borrow().clone()
  }

  /// Closes the gate immediately and waits until every admitted connection closes.
  pub fn drain(&self) -> GateCloseFut<'_> {
    self.gate.close()
  }
}

impl CoreHook for MemCoreHook {
  type Lease = GateGuardOwned;

  fn on_core_enter(&self, core_id: usize) {
    self.event_li.borrow_mut().push(HookEvent::CoreEnter { core_id });
  }

  fn on_conn_accept(&self, core_id: usize, conn_id: u64) -> NetResult<Self::Lease> {
    match self.gate.enter_owned() {
      Ok(guard) => {
        self.event_li.borrow_mut().push(HookEvent::ConnAccept {
          core_id,
          conn_id,
        });
        Ok(guard)
      }
      Err(closed) => {
        self.event_li.borrow_mut().push(HookEvent::ConnReject {
          core_id,
          conn_id,
        });
        Err(closed.into())
      }
    }
  }

  fn on_conn_resume(&self, core_id: usize, conn_id: u64) {
    self.event_li.borrow_mut().push(HookEvent::ConnResume {
      core_id,
      conn_id,
    });
  }

  fn on_conn_close(&self, core_id: usize, conn_id: u64) {
    self.event_li.borrow_mut().push(HookEvent::ConnClose {
      core_id,
      conn_id,
    });
  }

  fn on_drain_start(&self, core_id: usize) {
    self.event_li.borrow_mut().push(HookEvent::DrainStart { core_id });
    drop(self.gate.close());
  }
}
