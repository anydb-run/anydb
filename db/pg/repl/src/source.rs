//! Inbound `pgoutput` source driven by the shared `ReplSourceSpi` contract.
//!
//! [`PgReplSource`] applies the decoded upstream change records of one
//! `CREATE SUBSCRIPTION` batch through [`ReplSourceSpi::apply_batch`]. Every
//! record must carry [`CdcOrigin::Replica`] with the source's own tag, so a
//! local `engine/cdc` feed filters the applied writes and bidirectional
//! replication can never echo.

use std::io::Error as IoError;

use anydb_base::{EngineKind, Error as BaseError, Result as BaseResult};
use anydb_engine_spi::{ReplSourceSpi, ReplicaTag};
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

/// Native batch of decoded `pgoutput` records from one publisher transaction.
pub struct PgReplBatch<'a> {
  /// Anti-loop tag the applier writes onto the resulting TiKV mutations.
  pub source_tag: ReplicaTag,
  /// Decoded `pgoutput` frames in publisher order.
  pub record_li: &'a [&'a [u8]],
  /// Publisher WAL position after the last record of this batch.
  pub checkpoint_lsn: u64,
}

/// Applies decoded upstream change records to the inbound sink.
///
/// The batch carries native `pgoutput` frames and a WAL LSN checkpoint; the
/// TiKV-shaped `LogicalBatch` never reaches the inbound side.
pub struct PgReplSource<'a, S: InboundSink> {
  state: &'a mut InboundState,
  sink: &'a mut S,
  checkpoint: u64,
}

impl<'a, S: InboundSink> PgReplSource<'a, S> {
  /// Creates an applier over one decoding state and inbound sink.
  #[must_use]
  pub const fn new(state: &'a mut InboundState, sink: &'a mut S) -> Self {
    let checkpoint = state.applied_lsn();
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
  type Batch<'a>
    = PgReplBatch<'a>
  where
    Self: 'a;
  type Checkpoint = u64;

  #[inline]
  fn txn_source_tag(&self) -> ReplicaTag {
    ReplicaTag::new(REPL_SOURCE_TAG).expect("the PostgreSQL replica tag is in 1..=15")
  }

  async fn apply_batch<'a>(
    &'a mut self,
    batch: &'a Self::Batch<'a>,
    abort: &'a AbortToken,
  ) -> BaseResult<u64> {
    if batch.source_tag != self.txn_source_tag() {
      return Err(base_error(Error::Protocol(
        "inbound batch is not tagged as a replica write".into(),
      )));
    }
    for record in batch.record_li {
      if abort.is_aborted() {
        return Err(base_error(Error::Protocol(
          "inbound apply aborted before the batch completed".into(),
        )));
      }
      self
        .state
        .apply_with_tag(record, self.sink, REPL_SOURCE_TAG)
        .await
        .map_err(base_error)?;
    }
    self.checkpoint = batch.checkpoint_lsn;
    Ok(self.checkpoint)
  }

  #[inline]
  fn checkpoint(&self) -> u64 {
    self.checkpoint
  }
}

/// Maps a replication failure onto the engine SPI error surface.
fn base_error(err: Error) -> BaseError {
  BaseError::Io(IoError::other(err.to_string()))
}
