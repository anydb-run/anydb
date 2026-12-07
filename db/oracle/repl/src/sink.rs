//! Outbound TNS batch encoder for Oracle logical-change subscribers.

use anydb_base::{EngineKind, Error, TimeoutBudget, Tso};
use anydb_engine_spi::{LogicalBatch, ReplSinkSpi};
use anydb_oracle_proto::{TNS_DATA, TNS_HEADER_LEN, TnsHeader};
use hio_sync::AbortToken;

/// Encoded TNS packet plus the number of replicated mutations it carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TnsFrame {
  /// Complete wire encoding of the packet.
  pub wire: Vec<u8>,
  /// Mutations reflected in the packet.
  pub mutation_cnt: usize,
}

/// Outbound Oracle replication emitter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OracleReplSink {
  ack: Tso,
}

impl OracleReplSink {
  /// Last watermark confirmed by the downstream subscriber.
  #[inline]
  #[must_use]
  pub const fn ack(&self) -> Tso {
    self.ack
  }
}

impl ReplSinkSpi for OracleReplSink {
  const ENGINE: EngineKind = EngineKind::Oracle;
  type Frame<'a> = TnsFrame;

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    if batch.mutation_li.is_empty() {
      return Ok(None);
    }
    let mut payload = Vec::new();
    for mutation in batch.mutation_li {
      let key_len = u16::try_from(mutation.key.len())
        .map_err(|_| Error::Protocol("oracle replication key exceeds one TNS packet"))?;
      payload.extend_from_slice(&key_len.to_be_bytes());
      payload.extend_from_slice(mutation.key);
    }
    let total_len = u16::try_from(TNS_HEADER_LEN + payload.len())
      .map_err(|_| Error::Protocol("oracle replication batch exceeds one TNS packet"))?;
    let mut bytes = vec![0_u8; TNS_HEADER_LEN];
    TnsHeader::new(TNS_DATA, total_len).encode(&mut bytes)?;
    bytes.extend_from_slice(&payload);
    Ok(Some(TnsFrame {
      wire: bytes,
      mutation_cnt: batch.mutation_li.len(),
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
