//! Batch outcomes produced by one idle-pool sweep or drain.

use anydb_engine_spi::ResumedConn;

use crate::error::Error;

/// Result of removing one connection from the idle pool.
pub enum IdleTake<S> {
  /// The connection is ready to resume execution.
  Resumed(Box<ResumedConn<S>>),
  /// The peer hung up while parked; caller releases resources for `id`.
  Closed(u64),
}

/// Outcome of resolving one idle readiness event.
pub struct IdleResume<S> {
  /// Resumed connection or peer hangup notification.
  pub take: Option<IdleTake<S>>,
  /// Connection identifier whose slot must still be released after an unpark or rehydrate error.
  pub lost_id: Option<u64>,
  /// Unpark or rehydrate failure, if any.
  pub err: Option<Error>,
}

impl<S> Default for IdleResume<S> {
  fn default() -> Self {
    Self {
      take: None,
      lost_id: None,
      err: None,
    }
  }
}

impl<S> IdleResume<S> {
  /// Reports a connection removed because the peer hung up.
  pub(super) fn closed(id: u64) -> Self {
    Self {
      take: Some(IdleTake::Closed(id)),
      lost_id: None,
      err: None,
    }
  }

  /// Reports a connection resumed cleanly.
  pub(super) fn resumed(conn: ResumedConn<S>) -> Self {
    Self {
      take: Some(IdleTake::Resumed(Box::new(conn))),
      lost_id: None,
      err: None,
    }
  }

  /// Reports an unpark or rehydrate failure without leaking `id`.
  pub(super) fn failed(id: u64, err: Error) -> Self {
    Self {
      take: None,
      lost_id: Some(id),
      err: Some(err),
    }
  }
}

/// Batch outcome returned by an idle sweep or a shutdown drain batch.
pub struct IdleSweep<S> {
  /// Aborted or drained connections returned for graceful termination.
  pub resumed_li: Vec<ResumedConn<S>>,
  /// Connections whose parked idle deadline elapsed; they must be closed
  /// without reopening their executor session.
  pub expired_li: Vec<ResumedConn<S>>,
  /// Removed connection identifiers whose slot must still be released.
  pub lost_id_li: Vec<u64>,
  /// First deep-sleep, unpark or rehydrate error encountered, if any.
  pub first_err: Option<Error>,
}

impl<S> Default for IdleSweep<S> {
  fn default() -> Self {
    Self {
      resumed_li: Vec::new(),
      expired_li: Vec::new(),
      lost_id_li: Vec::new(),
      first_err: None,
    }
  }
}

impl<S> IdleSweep<S> {
  /// Folds one aborted or drained connection into this sweep outcome.
  pub(super) fn absorb(&mut self, outcome: IdleResume<S>) {
    self.absorb_as(outcome, false);
  }

  /// Folds one idle-expired connection into this sweep outcome.
  pub(super) fn absorb_expired(&mut self, outcome: IdleResume<S>) {
    self.absorb_as(outcome, true);
  }

  /// Folds one resolved connection into the resumed or expired list.
  fn absorb_as(&mut self, outcome: IdleResume<S>, expired: bool) {
    match outcome.take {
      Some(IdleTake::Resumed(resumed)) => {
        if expired {
          self.expired_li.push(*resumed);
        } else {
          self.resumed_li.push(*resumed);
        }
      }
      Some(IdleTake::Closed(id)) => self.lost_id_li.push(id),
      None => {}
    }
    if let Some(id) = outcome.lost_id {
      self.lost_id_li.push(id);
    }
    if self.first_err.is_none() {
      self.first_err = outcome.err;
    }
  }
}
