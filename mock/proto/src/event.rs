//! Mock `EventEmitSpi` double capturing emitted protocol events with fault injection.

use anydb_spi_proto::{EventEmitSpi, ProtoErr, ProtoEvent, ProtoResult};

/// Deterministic in-memory [`EventEmitSpi`] recorder.
#[derive(Debug, Default)]
pub struct MockEventEmit {
  event_li: Vec<ProtoEvent>,
  fail_next_cnt: u32,
}

impl MockEventEmit {
  /// Creates an empty event emitter recorder.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      event_li: Vec::new(),
      fail_next_cnt: 0,
    }
  }

  /// Injects `cnt` transient failures into subsequent `emit` calls.
  pub const fn set_fail_next_cnt(&mut self, cnt: u32) {
    self.fail_next_cnt = cnt;
  }

  /// Returns all accepted events in emission order.
  #[inline]
  #[must_use]
  pub fn event_li(&self) -> &[ProtoEvent] {
    &self.event_li
  }

  /// Clears all recorded events.
  #[inline]
  pub fn clear(&mut self) {
    self.event_li.clear();
  }
}

impl EventEmitSpi for MockEventEmit {
  async fn emit(&mut self, event: ProtoEvent) -> ProtoResult<()> {
    if self.fail_next_cnt > 0 {
      self.fail_next_cnt -= 1;
      return Err(ProtoErr::EmitFailed("injected emit failure".into()));
    }
    self.event_li.push(event);
    Ok(())
  }
}
