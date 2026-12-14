use anydb_base::{EngineKind, Error, TimeoutBudget, Tso};
use anydb_engine_spi::{LogicalBatch, ReplSinkSpi};
use anydb_mariadb_proto::BINLOG_MAGIC;
use hio_sync::AbortToken;

/// One v4 binlog frame emitted for a CDC batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinlogFrame {
  /// Event magic.
  pub magic: [u8; 4],
  /// Number of mutations carried by the frame.
  pub mutation_cnt: usize,
}

/// Outbound MariaDB binlog emitter.
#[derive(Debug, Clone, Copy, Default)]
pub struct MariaDbReplSink {
  ack: Tso,
}

impl MariaDbReplSink {
  /// Builds an emitter with no acknowledged watermark.
  #[must_use]
  pub const fn new() -> Self {
    Self { ack: Tso::ZERO }
  }

  /// Last watermark confirmed by the downstream subscriber.
  #[must_use]
  pub const fn ack(&self) -> Tso {
    self.ack
  }
}

impl ReplSinkSpi for MariaDbReplSink {
  const ENGINE: EngineKind = EngineKind::MariaDb;
  type Frame<'a> = BinlogFrame;

  async fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
    _timeout: TimeoutBudget,
    abort: &'b AbortToken,
  ) -> Result<Option<Self::Frame<'a>>, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    Ok((!batch.mutation_li.is_empty()).then_some(BinlogFrame {
      magic: BINLOG_MAGIC,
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
