//! Replication handler and session-opener mocks.

use core::{cell::Cell, future::pending};
use std::{borrow::Cow, cell::RefCell, rc::Rc};

use anydb_base::{SqlType, TimeoutBudget};
use anydb_engine_spi::SessionIdentity;
use anydb_pg_proto::{
  FieldDescription, FormatCode, PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome, ReplStreamSpi,
};
use anydb_pg_server::SessionOpenSpi;
use hio::sync::AbortToken;

use super::session::{MockSession, Probe};

/// Replication handler mock.
pub struct MockRepl;

/// One outbound mock replication stream.
pub struct MockStream {
  /// Next frame index.
  step: usize,
  /// Payload echoed as one `CopyData`.
  data: Vec<u8>,
}

impl ReplStreamSpi for MockStream {
  async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
    let frame = match self.step {
      0 => ReplFrame::CopyBothStart,
      1 => ReplFrame::CopyData(&self.data),
      _ => return Ok(None),
    };
    self.step += 1;
    Ok(Some(frame))
  }

  async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
    Ok(())
  }

  async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
    Ok(())
  }
}

impl ReplHandlerSpi for MockRepl {
  type Stream = MockStream;

  async fn handle_command<'s>(
    &'s mut self,
    _session: &SessionIdentity,
    cmd: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
    let upper = cmd.trim().to_ascii_uppercase();
    if upper.starts_with("IDENTIFY_SYSTEM") {
      return Ok(ReplOutcome::RowSet {
        col_li: vec![FieldDescription::new(
          "systemid",
          SqlType::Text,
          FormatCode::Text,
        )],
        row_li: vec![Cow::Owned(vec![Some(b"anydb".as_slice())])],
        tag: "IDENTIFY_SYSTEM",
      });
    }
    if upper.starts_with("START_REPLICATION") {
      return Ok(ReplOutcome::Stream(MockStream {
        step: 0,
        data: b"wal".to_vec(),
      }));
    }
    Ok(ReplOutcome::Done { tag: "OK" })
  }
}

/// Opens the mock executor and replication handler.
pub struct MockOpen;

impl SessionOpenSpi for MockOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &mut self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    Ok(MockSession::new())
  }

  async fn open_repl(&mut self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}

/// Opens the mock executor and a replication handler gated by a shared flag.
///
/// The gate lets a test prove that `CopyBothResponse` was flushed before the
/// server waits for the next outbound frame: the stream cannot advance until
/// the client has observed the response and set the gate.
pub struct GatedOpen {
  /// Set by the client once it observed `CopyBothResponse`.
  pub gate: Rc<Cell<bool>>,
}

impl SessionOpenSpi for GatedOpen {
  type Session = MockSession;
  type Repl = GatedRepl;

  async fn open_session(
    &mut self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    Ok(MockSession::new())
  }

  async fn open_repl(&mut self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(GatedRepl {
      gate: Rc::clone(&self.gate),
    })
  }
}

/// Replication handler whose stream waits on the shared gate after start.
pub struct GatedRepl {
  /// Gate set by the client.
  gate: Rc<Cell<bool>>,
}

impl ReplHandlerSpi for GatedRepl {
  type Stream = GatedStream;

  async fn handle_command<'s>(
    &'s mut self,
    _session: &SessionIdentity,
    cmd: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
    if cmd
      .trim()
      .to_ascii_uppercase()
      .starts_with("START_REPLICATION")
    {
      return Ok(ReplOutcome::Stream(GatedStream {
        step: 0,
        gate: Rc::clone(&self.gate),
      }));
    }
    Ok(ReplOutcome::Done { tag: "OK" })
  }
}

/// Outbound stream that pauses after `CopyBothStart`.
pub struct GatedStream {
  /// Next frame index.
  step: usize,
  /// Gate set by the client.
  gate: Rc<Cell<bool>>,
}

impl ReplStreamSpi for GatedStream {
  async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
    let frame = match self.step {
      0 => ReplFrame::CopyBothStart,
      1 => {
        // Wait for the subscriber status before producing the next frame, so
        // an outbound frame can never overtake an unread inbound frame.
        while !self.gate.get() {
          pending::<()>().await;
        }
        ReplFrame::CopyData(b"wal")
      }
      _ => return Ok(None),
    };
    self.step += 1;
    Ok(Some(frame))
  }

  async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
    // The client's status is what unlocks the next outbound frame.
    self.gate.set(true);
    Ok(())
  }

  async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
    Ok(())
  }
}

/// Opens the mock executor with an observation sink.
pub struct ProbeOpen {
  /// Sink shared with the test.
  pub probe: Rc<RefCell<Probe>>,
}

impl SessionOpenSpi for ProbeOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &mut self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    Ok(MockSession::with_probe(Rc::clone(&self.probe)))
  }

  async fn open_repl(&mut self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}
