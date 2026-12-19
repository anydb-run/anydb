//! One source watermark per engine writer. Retain the last safe boundary
//! across an unclean takeover, even if later batches continue to arrive.
use anydb_base::{EngineKind, TimeoutBudget, tso_physical_ms};
use anydb_kv::KvClient;
use hio_sync::AbortToken;

use crate::{
  Error, FlushState, FlushToken, HOUR_MS, InterruptedBatch, RecoveryAudit, Result,
  SYS_USAGE_FLUSH_SEQ, TiKvUsageStore, UsageTarget,
  cancel::{boxed_fut, cold_fut, race},
  key::{UNBOUND_EVIDENCE_HASH, writer_id},
  table_range,
  tikv::Snapshot,
};

/// Durable source state. Each hour is the exclusive end of the last safe interval.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Progress {
  #[default]
  /// Data arrived without a registered source.
  Unknown,
  /// Registration has fenced old epochs but cannot yet accept traffic.
  Starting(u64),
  /// A registered writer, possibly waiting to flush.
  Active(u64),
  /// All producers drained and no more events may arrive under this epoch.
  Closed(u64),
  /// An interrupted writer requires reconciliation.
  Gap(u64),
}

impl Progress {
  pub(crate) fn encode(self) -> (u8, u64) {
    match self {
      Self::Unknown => (0, 0),
      Self::Active(hour) => (1, hour),
      Self::Closed(hour) => (2, hour),
      Self::Gap(hour) => (3, hour),
      Self::Starting(hour) => (4, hour),
    }
  }

  pub(crate) fn decode(tag: u8, hour: u64) -> Result<Self> {
    if hour > u64::MAX / HOUR_MS {
      return Err(Error::CorruptValue);
    }
    match tag {
      0 if hour == 0 => Ok(Self::Unknown),
      1 => Ok(Self::Active(hour)),
      2 => Ok(Self::Closed(hour)),
      3 => Ok(Self::Gap(hour)),
      4 => Ok(Self::Starting(hour)),
      _ => Err(Error::CorruptValue),
    }
  }
}

/// Read-only source state exposed to the trusted backend.
///
/// Carries the engine, node and last safe hour together with the process
/// epoch and the chunks of the latest batch that actually committed. An
/// interrupted batch preserves the original process identity so an authorized
/// operator can compare a supplied original batch against committed chunks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceProgress {
  /// Engine keyspace that owns this source.
  pub engine: EngineKind,
  /// Cluster node identifier.
  pub node_id: u64,
  /// Current source progress.
  pub progress: Progress,
  /// Process epoch of the current writer state.
  pub boot_epoch: u64,
  /// Sequence of the latest batch in the current writer state.
  pub seq: u64,
  /// Chunk count of the latest batch.
  pub chunk_cnt: u32,
  /// Committed chunk mask of the latest batch.
  pub chunk_mask: Vec<u8>,
  /// Interrupted process batch retained across a takeover.
  pub interrupted: Option<InterruptedBatch>,
  /// Latest authorized recovery audit, when one ran.
  pub recovery: Option<RecoveryAudit>,
}

impl SourceProgress {
  /// Exclusive last safe hour recorded by this source.
  #[must_use]
  pub fn last_safe_hour(&self) -> u64 {
    match self.progress {
      Progress::Unknown => 0,
      Progress::Starting(hour)
      | Progress::Active(hour)
      | Progress::Closed(hour)
      | Progress::Gap(hour) => hour,
    }
  }

  /// Number of committed chunks in the current writer state.
  #[must_use]
  pub fn committed_chunk_cnt(&self) -> u32 {
    self
      .chunk_mask
      .iter()
      .map(|byte| byte.count_ones())
      .sum::<u32>()
      .min(self.chunk_cnt)
  }

  /// Whether every chunk of the current writer state committed.
  #[must_use]
  pub fn complete(&self) -> bool {
    self.committed_chunk_cnt() == self.chunk_cnt
  }
}

#[derive(Clone, Copy)]
pub(crate) enum Checkpoint {
  Open,
  Seal,
  Close,
  Lost,
}

/// Captures the latest committed batch of a state as interrupted evidence.
fn capture_batch(state: &FlushState) -> Option<InterruptedBatch> {
  if state.seq == 0 || state.chunk_cnt == 0 {
    return None;
  }
  Some(InterruptedBatch {
    boot_epoch: state.boot_epoch,
    seq: state.seq,
    chunk_cnt: state.chunk_cnt,
    chunk_mask: state.chunk_mask.clone(),
    evidence_hash: UNBOUND_EVIDENCE_HASH,
  })
}

/// A single engine's registered producer. Only the collector consuming
/// this handle may advance its watermark.
pub struct MeterWriter {
  pub(crate) engine: EngineKind,
  pub(crate) node_id: u64,
  pub(crate) epoch: u64,
  pub(crate) hour: u64,
}

impl MeterWriter {
  pub(crate) const fn token(&self, seq: u64) -> FlushToken {
    FlushToken {
      node_id: self.node_id,
      boot_epoch: self.epoch,
      seq,
    }
  }
}

impl FlushState {
  // Checkpoints never consume a sequence or replace a partial mask.
  pub(crate) fn checkpoint(
    previous: Option<Self>,
    token: FlushToken,
    action: Checkpoint,
    hour: u64,
  ) -> Result<Option<Self>> {
    if matches!(action, Checkpoint::Open) {
      let mut state = Self::new(token.boot_epoch, 0, 0);
      state.progress = match previous {
        None => Progress::Starting(hour),
        Some(prev) if prev.boot_epoch >= token.boot_epoch => return Err(Error::StaleWriter),
        Some(prev) => {
          state.recovery = prev.recovery.clone();
          match prev.progress {
            Progress::Closed(last) | Progress::Starting(last) => Progress::Starting(hour.max(last)),
            Progress::Unknown => Progress::Gap(0),
            Progress::Gap(last) => {
              state.interrupted = prev.interrupted.clone().or_else(|| capture_batch(&prev));
              Progress::Gap(last)
            }
            Progress::Active(last) => {
              state.interrupted = prev.interrupted.clone().or_else(|| capture_batch(&prev));
              Progress::Gap(last)
            }
          }
        }
      };
      return Ok(Some(state));
    }
    let mut state = previous.ok_or(Error::StaleWriter)?;
    if state.boot_epoch != token.boot_epoch || state.seq != token.seq {
      return Err(Error::StaleWriter);
    }
    let last = match state.progress {
      Progress::Starting(last) if matches!(action, Checkpoint::Seal) => last,
      Progress::Active(last) => last,
      Progress::Closed(_) if matches!(action, Checkpoint::Close) => return Ok(None),
      // Only reconciliation may lift an inherited gap.
      Progress::Gap(_) => return Ok(None),
      _ => return Err(Error::StaleWriter),
    };
    if hour < last || !state.complete() {
      return Err(Error::InvalidUsage);
    }
    let next = match action {
      Checkpoint::Close => {
        state.interrupted = None;
        Progress::Closed(hour)
      }
      Checkpoint::Lost => {
        if state.interrupted.is_none() {
          state.interrupted = capture_batch(&state);
        }
        Progress::Gap(last)
      }
      Checkpoint::Seal => Progress::Active(hour),
      Checkpoint::Open => return Err(Error::InvalidUsage),
    };
    if state.progress == next {
      return Ok(None);
    }
    state.progress = next;
    Ok(Some(state))
  }
}

/// Exclusive hour safe for publication from one source scan.
///
/// An empty source set yields no hour. An unreconciled gap is rejected so a
/// missing report is reconciled before the scheduler advances, and an unknown
/// source is corrupt.
fn publishable_hour_from(source_li: &[SourceProgress]) -> Result<Option<u64>> {
  let mut starting = u64::MAX;
  let mut active: Option<u64> = None;
  let mut closed: Option<u64> = None;
  for source in source_li {
    match source.progress {
      Progress::Unknown => return Err(Error::InvalidUsage),
      Progress::Starting(hour) => starting = starting.min(hour),
      Progress::Active(hour) => active = Some(active.map_or(hour, |last| last.min(hour))),
      // Missing source data belongs to gap reconciliation, never the scheduler.
      Progress::Gap(_) => return Err(Error::InvalidUsage),
      Progress::Closed(hour) => closed = Some(closed.map_or(hour, |last| last.max(hour))),
    }
  }
  let Some(hour) = active.or(closed) else {
    return Ok(None);
  };
  Ok(Some(hour.min(starting)))
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Exclusive hour safe for automatic publication.
  ///
  /// Returns `None` when no writer is registered and rejects an unreconciled
  /// gap so the caller pauses instead of advancing from wall time.
  ///
  /// # Errors
  /// Returns store failures or rejects unknown and gapped source progress.
  pub async fn publishable_hour(
    &self,
    engine: EngineKind,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<u64>> {
    let source_li = self.source_progress(engine, budget, abort).await?;
    publishable_hour_from(&source_li)
  }

  /// Current PD TSO physical millisecond for billing hour boundaries.
  ///
  /// # Errors
  /// Returns a missing backend, timeout, cancellation or backend failure.
  pub(crate) async fn physical_now_ms(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<u64> {
    let backend = self.client(UsageTarget::Sys)?;
    let ts = cold_fut(|| {
      race(budget, abort, async {
        let ts = backend.tso().await?;
        Ok::<u64, Error>(ts)
      })
    })
    .await??;
    Ok(tso_physical_ms(ts))
  }

  /// Register before serving requests. A replacement fences the old writer
  /// and preserves a gap unless the previous process closed cleanly.
  ///
  /// # Errors
  /// Returns a store error or rejects a stale epoch or regressing clock.
  pub async fn register_writer(
    &self,
    engine: EngineKind,
    node_id: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<MeterWriter> {
    boxed_fut(|| async move {
      race(budget, abort, async {
        let epoch = cold_fut(|| self.snapshot(UsageTarget::Engine(engine), budget, abort))
          .await?
          .ts;
        let hour = tso_physical_ms(epoch) / HOUR_MS;
        let mut writer = MeterWriter {
          engine,
          node_id,
          epoch,
          hour,
        };
        cold_fut(|| self.checkpoint(&writer, 0, (Checkpoint::Open, hour), budget, abort)).await?;
        // After registration every concurrent reader sees our checkpoint.
        // A reader that started earlier may have confirmed a later hour than
        // the local clock. Never let a slow or newly joined writer reopen it.
        let snapshot =
          cold_fut(|| self.snapshot(UsageTarget::Engine(engine), budget, abort)).await?;
        cold_fut(|| {
          snapshot.visit_source(|_, state| {
            if let Progress::Starting(last)
            | Progress::Active(last)
            | Progress::Closed(last)
            | Progress::Gap(last) = state.progress
            {
              writer.hour = writer.hour.max(last);
            }
            Ok(())
          })
        })
        .await?;
        // A canceled scan leaves a retryable reservation. Only hand out
        // the producer after this epoch owns the validated lower bound.
        cold_fut(|| self.checkpoint(&writer, 0, (Checkpoint::Seal, writer.hour), budget, abort))
          .await?;
        Ok(writer)
      })
      .await?
    })
    .await
  }
  /// Inspect the registered source set when billing is stalled. This scan is
  /// scoped to the requested engine even if multiple targets share a backend.
  ///
  /// # Errors
  /// Returns incomplete or corrupt records and store failures as errors.
  pub async fn source_progress(
    &self,
    engine: EngineKind,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<SourceProgress>> {
    cold_fut(|| {
      race(budget, abort, async {
        let snapshot = self
          .snapshot(UsageTarget::Engine(engine), budget, abort)
          .await?;
        let mut source_li = Vec::new();
        snapshot
          .visit_source(|id, state| {
            source_li.push(SourceProgress {
              engine,
              node_id: id,
              progress: state.progress,
              boot_epoch: state.boot_epoch,
              seq: state.seq,
              chunk_cnt: state.chunk_cnt,
              chunk_mask: state.chunk_mask,
              interrupted: state.interrupted,
              recovery: state.recovery,
            });
            Ok(())
          })
          .await?;
        Ok(source_li)
      })
    })
    .await?
  }
}

impl<B: KvClient> Snapshot<'_, B> {
  pub(crate) async fn visit_source(
    &self,
    mut visit: impl FnMut(u64, FlushState) -> Result<()>,
  ) -> Result<()> {
    self
      .scan(&table_range(SYS_USAGE_FLUSH_SEQ), |row| {
        if let Some(id) = writer_id(&row.key, row.target)? {
          visit(id, crate::decode_flush_state(&row.value)?)?;
        }
        Ok(())
      })
      .await
  }

  /// Active and interrupted writers limit completeness. A retired source
  /// no longer receives events. Never certify an empty directory.
  pub(crate) async fn confirmed_hour(&self) -> Result<u64> {
    self.confirmed_hour_opt().await?.ok_or(Error::InvalidUsage)
  }

  /// Trusted exclusive hour, or `None` when no source has confirmed a time.
  pub(crate) async fn confirmed_hour_opt(&self) -> Result<Option<u64>> {
    let mut starting = u64::MAX;
    let mut active: Option<u64> = None;
    let mut closed: Option<u64> = None;
    self
      .visit_source(|_, state| {
        match state.progress {
          // An unknown source can never certify an hour; report it as zero.
          Progress::Unknown => active = Some(0),
          // A reservation can constrain a confirmed interval, never certify it.
          Progress::Starting(hour) => starting = starting.min(hour),
          Progress::Active(hour) | Progress::Gap(hour) => {
            active = Some(active.map_or(hour, |v| v.min(hour)));
          }
          Progress::Closed(hour) => {
            closed = Some(closed.map_or(hour, |v| v.max(hour)));
          }
        }
        Ok(())
      })
      .await?;
    Ok(active.or(closed).map(|hour| hour.min(starting)))
  }
}
