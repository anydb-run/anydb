//! Packet-level replication connection double.
//!
//! Replies pop in FIFO order and every written payload lands in the shared
//! log, so a replication test asserts the exact upstream session bytes
//! without a socket.

use core::cell::RefCell;
use std::{collections::VecDeque, rc::Rc};

/// Write log shared between the double and its test.
pub type MockWriteLog = Rc<RefCell<Vec<Vec<u8>>>>;

/// Packet-queue double of one replication connection.
#[derive(Debug, Clone, Default)]
pub struct MockPacketIo {
  /// Replies queued for reads, most urgent first.
  reply_li: VecDeque<Vec<u8>>,
  /// Payloads recorded by `write_packet`.
  write_li: MockWriteLog,
}

impl MockPacketIo {
  /// Pairs the double with a fresh write log.
  #[must_use]
  pub fn new(reply_li: Vec<Vec<u8>>) -> (Self, MockWriteLog) {
    let write_li: MockWriteLog = Rc::new(RefCell::new(Vec::new()));
    (
      Self {
        reply_li: reply_li.into(),
        write_li: Rc::clone(&write_li),
      },
      write_li,
    )
  }

  /// Pops the next queued reply, or `None` once the queue drained.
  pub fn next_reply(&mut self) -> Option<Vec<u8>> {
    self.reply_li.pop_front()
  }

  /// Records one written payload.
  pub fn write_packet(&mut self, payload: &[u8]) {
    self.write_li.borrow_mut().push(payload.to_vec());
  }

  /// Snapshots every written payload in order.
  #[must_use]
  pub fn write_snapshot(&self) -> Vec<Vec<u8>> {
    self.write_li.borrow().clone()
  }

  /// Written payload count.
  #[must_use]
  pub fn write_cnt(&self) -> usize {
    self.write_li.borrow().len()
  }
}
