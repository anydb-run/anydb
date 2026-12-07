//! Outbound CDC batch encoder for PSYNC2 subscribers.

use anydb_base::{EngineKind, Error, TimeoutBudget, Tso};
use anydb_engine_spi::{LogicalBatch, ReplSinkSpi};
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use hio_sync::AbortToken;

/// Encoded RESP frame plus the number of replicated mutations it carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RespFrameBytes {
  /// Complete wire bytes of the frame.
  pub bytes: Vec<u8>,
  /// Mutations reflected in the frame.
  pub mutation_cnt: usize,
}

/// Outbound Valkey replication emitter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValkeyReplSink {
  ack: Tso,
  version: RespVersion,
}

impl Default for ValkeyReplSink {
  #[inline]
  fn default() -> Self {
    Self::new(RespVersion::Resp2)
  }
}

impl ValkeyReplSink {
  /// Builds an emitter for one negotiated dialect.
  #[inline]
  #[must_use]
  pub const fn new(version: RespVersion) -> Self {
    Self {
      ack: Tso::ZERO,
      version,
    }
  }

  /// Last watermark confirmed by the downstream subscriber.
  #[inline]
  #[must_use]
  pub const fn ack(&self) -> Tso {
    self.ack
  }

  /// Dialect used for outbound frames.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> RespVersion {
    self.version
  }
}

impl ReplSinkSpi for ValkeyReplSink {
  const ENGINE: EngineKind = EngineKind::Valkey;
  type Frame<'a> = RespFrameBytes;

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    // Replica-origin mutations already arrived from an upstream primary and
    // must never be handed back to one, so they are dropped here as well.
    let local_li: Vec<_> = batch
      .mutation_li
      .iter()
      .filter(|mutation| !mutation.origin.is_replica())
      .collect();
    if local_li.is_empty() {
      return Ok(None);
    }
    let mut frame_li = Vec::with_capacity(local_li.len());
    for mutation in &local_li {
      frame_li.push(RespFrame::Bulk(Some(mutation.key)));
    }
    let frame = RespFrame::Array(Some(frame_li));
    Ok(Some(RespFrameBytes {
      bytes: encode_vec(&frame, self.version)?,
      mutation_cnt: local_li.len(),
    }))
  }

  async fn ack_watermark(
    &mut self,
    confirmed_ts: Tso,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<(), Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    self.ack = confirmed_ts;
    Ok(())
  }
}
