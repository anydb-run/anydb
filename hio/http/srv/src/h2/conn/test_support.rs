//! Failure cleanup hooks for the HTTP/2 connection integration tests.

use core::cell::RefCell;
use std::{rc::Rc, time::Duration};

use hio_h2::{frame::INITIAL_WINDOW, gate::Gate, mux::pump::Writer};

use super::{
  Shared,
  state::{ServerSide, StreamSlot, new_slot},
};
use crate::{
  CompressCfg,
  h2::{H2Cfg, SharedWriter},
};

/// Connection with two active streams for failure cleanup checks.
pub struct FailConn {
  /// Connection state shared by the reader, writer and request tasks.
  shared: Rc<Shared>,
  /// Active stream slots installed for the test.
  slots: RefCell<Vec<Rc<StreamSlot>>>,
}

impl FailConn {
  /// Builds a connection with streams `1` and `3` installed.
  pub fn new() -> Self {
    let cfg = H2Cfg {
      max_head_len: 8 * 1024,
      max_header_cnt: 64,
      max_body_len: 1024,
      max_stream: 8,
      drain_timeout: Duration::from_secs(1),
      read_timeout: None,
      write_timeout: None,
      head_timeout: Duration::from_secs(1),
      body_timeout: Duration::from_secs(1),
      stream_body: false,
      #[cfg(any(
        feature = "compress-zstd",
        feature = "compress-br",
        feature = "compress-gzip"
      ))]
      compress: CompressCfg::new(),
    };
    let shared = Rc::new(Shared::new(&cfg));
    let slots: Vec<Rc<StreamSlot>> = [1, 3]
      .into_iter()
      .map(|id| {
        let permit = (
          shared.request.enter_owned().expect("stream permit"),
          shared.request.enter_owned().expect("connection permit"),
        );
        let slot = Rc::new(new_slot(id, INITIAL_WINDOW, permit));
        shared
          .state
          .borrow_mut()
          .stream_map
          .insert(id, Rc::clone(&slot));
        slot
      })
      .collect();
    Self {
      shared,
      slots: RefCell::new(slots),
    }
  }

  /// Injects one read-side connection failure.
  pub fn fail_read(&self) {
    self.shared.fail_link();
  }

  /// Injects one write-side connection failure through the shared writer.
  pub fn fail_write(&self) {
    let writer = SharedWriter {
      shared: Rc::clone(&self.shared),
      write_timeout: None,
    };
    <SharedWriter as Writer<ServerSide>>::fail_write(&writer);
  }

  /// Gate bumped when the writer has work or the connection closed.
  pub fn write_gate(&self) -> &Gate {
    &self.shared.write_gate
  }

  /// Whether the connection is marked closed.
  pub fn closed(&self) -> bool {
    self.shared.state.borrow().closed
  }

  /// Number of streams still tracked by the connection.
  pub fn stream_cnt(&self) -> usize {
    self.shared.state.borrow().stream_map.len()
  }

  /// Whether the connection state can be borrowed mutably right now.
  pub fn state_borrowable(&self) -> bool {
    self.shared.state.try_borrow_mut().is_ok()
  }

  /// Generation of the write, send and drain gates.
  pub fn gate_versions(&self) -> (u64, u64, u64) {
    (
      self.shared.write_gate.ver(),
      self.shared.send_gate.ver(),
      self.shared.drain_gate.ver(),
    )
  }

  /// Aborted flag and gate generation of every installed stream.
  pub fn stream_failures(&self) -> Vec<(bool, u64)> {
    self
      .slots
      .borrow()
      .iter()
      .map(|slot| (slot.extra.aborted.get(), slot.gate.ver()))
      .collect()
  }

  /// Drops the test's stream handles so permits return to the request gate.
  pub fn release_streams(&self) {
    self.slots.borrow_mut().clear();
  }

  /// Number of active request gate permits.
  pub fn active_cnt(&self) -> usize {
    self.shared.request.active_cnt()
  }
}

impl Default for FailConn {
  fn default() -> Self {
    Self::new()
  }
}
