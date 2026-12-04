//! Inbound `pgoutput` source driven by the shared `ReplSourceSpi` contract.
//!
//! [`PgReplSource`] applies the decoded upstream change records of one
//! `CREATE SUBSCRIPTION` batch through [`ReplSourceSpi::apply_batch`]. Every
//! record must carry [`CdcOrigin::Replica`] with the source's own tag, so a
//! local `engine/cdc` feed filters the applied writes and bidirectional
//! replication can never echo.

use std::io::Error as IoError;

use anydb_base::{EngineKind, Error as BaseError, Result as BaseResult, Tso};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, ReplSourceSpi};
use hio_sync::AbortToken;

use crate::{
  error::Error,
  subscriber::{InboundSink, InboundState},
};

/// Non-zero `txn_source` low byte written by every inbound replication txn.
///
/// TiKV CDC drops events whose `txn_source & 0xFF != 0` when loop filtering is
/// on, which is what keeps two-way replication from echoing forever.
pub const REPL_SOURCE_TAG: u8 = 1;

/// TiKV `txn_source` value of one inbound replication transaction.
pub const REPL_INBOUND_SOURCE: u64 = REPL_SOURCE_TAG as u64;

/// Applies decoded upstream change records to the inbound sink.
///
/// The batch mutation `value` holds one decoded upstream record. Ordering and
/// the `resolved_ts` checkpoint belong to the publisher stream; the sink only
/// replays them in the publisher's commit order.
pub struct PgReplSource<'a, S: InboundSink> {
  state: &'a mut InboundState,
  sink: &'a mut S,
  checkpoint: Tso,
}

impl<'a, S: InboundSink> PgReplSource<'a, S> {
  /// Creates an applier over one decoding state and inbound sink.
  #[must_use]
  pub const fn new(state: &'a mut InboundState, sink: &'a mut S) -> Self {
    let checkpoint = Tso::new(state.applied_lsn());
    Self {
      state,
      sink,
      checkpoint,
    }
  }

  /// Last durably applied upstream position.
  #[inline]
  pub const fn applied_lsn(&self) -> u64 {
    self.state.applied_lsn()
  }
}

impl<S: InboundSink> ReplSourceSpi for PgReplSource<'_, S> {
  const ENGINE: EngineKind = EngineKind::Pg;

  #[inline]
  fn txn_source_tag(&self) -> u8 {
    REPL_SOURCE_TAG
  }

  async fn apply_batch(&mut self, batch: &LogicalBatch<'_>, abort: &AbortToken) -> BaseResult<Tso> {
    if batch.engine != Self::ENGINE {
      return Err(base_error(Error::Protocol(
        "logical batch belongs to another engine".into(),
      )));
    }
    for mutation in batch.mutation_li {
      if abort.is_aborted() {
        return Err(base_error(Error::Protocol(
          "inbound apply aborted before the batch completed".into(),
        )));
      }
      if mutation.origin != CdcOrigin::Replica(REPL_SOURCE_TAG) {
        return Err(base_error(Error::Protocol(
          "inbound batch mutation is not tagged as a replica write".into(),
        )));
      }
      if mutation.op != ChangeOp::Put {
        return Err(base_error(Error::Protocol(
          "inbound pgoutput record must be a put".into(),
        )));
      }
      let record = mutation.value.ok_or_else(|| {
        base_error(Error::Protocol(
          "inbound pgoutput record carries no payload".into(),
        ))
      })?;
      self
        .state
        .apply_with_tag(record, self.sink, REPL_SOURCE_TAG)
        .await
        .map_err(base_error)?;
    }
    self.checkpoint = batch.resolved_ts;
    Ok(self.checkpoint)
  }

  #[inline]
  fn checkpoint_ts(&self) -> Tso {
    self.checkpoint
  }
}

/// Maps a replication failure onto the engine SPI error surface.
fn base_error(err: Error) -> BaseError {
  BaseError::Io(IoError::other(err.to_string()))
}
