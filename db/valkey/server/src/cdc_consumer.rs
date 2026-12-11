//! Ordered CDC consumption shared by the daemon and its HA suites.
//!
//! A feed body stays a static generic behind [`CdcRowFeed`], so the consumer
//! never erases it behind a trait object. Every batch is applied to every
//! worker-core handle of the node, which keeps the plaintext and TLS listeners
//! of one core on the exact same pub/sub, Lua and blocked-consumer state.

use core::{future::Future, time::Duration};

use anydb_base::{Result as BaseResult, TenantId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::KvClient;
use anydb_net::Shutdown;
use anydb_valkey_store::{DbSpace, PhysDb};
use hio::{Either, select, time::sleep};

use crate::cdc_handle::ValkeyCdcHandle;

/// Idle pause between two empty feed polls.
///
/// The feed itself blocks on the storage stream, so this only avoids a busy
/// loop when a feed reports an empty batch.
pub const CDC_FEED_IDLE: Duration = Duration::from_millis(10);

/// Precise data-plane ranges a Valkey core subscribes to.
///
/// The pub/sub registry, the script cache and the function registry are the
/// only system row families the core needs; every user data row is excluded
/// until a blocked consumer asks for its metadata interval.
pub type CdcRange = (&'static [u8], &'static [u8]);

/// Precise data-plane ranges a Valkey core subscribes to.
pub const DATA_CDC_RANGE_LI: [CdcRange; 3] = [
  (
    anydb_valkey_store::SYS_VALKEY_PUBSUB,
    anydb_valkey_store::SYS_VALKEY_PUBSUB_END,
  ),
  (
    anydb_valkey_store::SYS_VALKEY_SCRIPT,
    anydb_valkey_store::SYS_VALKEY_SCRIPT_END,
  ),
  (
    anydb_valkey_store::SYS_VALKEY_FUNC,
    anydb_valkey_store::SYS_VALKEY_FUNC_END,
  ),
];

/// Physical database scope of one blocked consumer.
///
/// The scope keeps the identity or rotation namespace of the database, so a
/// consumer of a rotated database subscribes to the range its rows live in
/// without the caller having to name the storage type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PhysScope {
  space: DbSpace,
  db_id: u64,
}

impl PhysScope {
  /// Wraps one resolved physical database.
  #[inline]
  #[must_use]
  pub const fn new(phys_db: PhysDb) -> Self {
    Self {
      space: phys_db.space(),
      db_id: phys_db.id(),
    }
  }

  /// Resolves the wrapped physical database.
  #[inline]
  #[must_use]
  pub const fn phys_db(self) -> PhysDb {
    match self.space {
      DbSpace::Identity => PhysDb::identity(self.db_id),
      DbSpace::Rotation => PhysDb::rotation(self.db_id),
    }
  }
}

/// Metadata interval of one physical scope that holds a blocked consumer.
#[must_use]
pub fn meta_cdc_range(tenant_id: TenantId, scope: PhysScope) -> (Vec<u8>, Vec<u8>) {
  let phys_db = scope.phys_db();
  (
    anydb_valkey_store::meta_db_prefix(tenant_id, phys_db),
    anydb_valkey_store::meta_db_end(tenant_id, phys_db),
  )
}

/// One committed change projected onto the fields a Valkey core consumes.
#[derive(Debug, Clone)]
pub struct CdcRow {
  /// Physical or logical key of the committed row.
  pub key: Vec<u8>,
  /// New value, or `None` for a delete.
  pub value: Option<Vec<u8>>,
  /// Commit timestamp of the row.
  pub commit_ts: Tso,
}

/// One ordered batch projected onto the fields a Valkey core consumes.
#[derive(Debug, Clone)]
pub struct CdcBatch {
  /// Watermark below which no later row can arrive.
  pub resolved_ts: Tso,
  /// Ordered committed rows.
  pub row_li: Vec<CdcRow>,
}

/// Static feed contract of one already-opened CDC stream.
pub trait CdcRowFeed {
  /// Returns the next ordered batch, or `None` when nothing is ready.
  fn next_row_batch(&mut self) -> impl Future<Output = BaseResult<Option<CdcBatch>>>;

  /// Cancels the feed and releases its background resources.
  fn abort(&mut self);
}

/// Why one feed drain returned to its reconnection loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcDrainOutcome {
  /// The worker is shutting down, so the task stops instead of reconnecting.
  Stop,
  /// The feed broke; `progressed` reports whether this connection advanced.
  Reconnect { progressed: bool },
}

/// Applies one ordered batch to every handle of one worker core.
///
/// # Errors
///
/// Returns the first cross-core wake failure instead of dropping it.
pub fn apply_cdc_batch<B: KvClient + 'static>(
  handle_li: &[ValkeyCdcHandle<B>],
  batch: &CdcBatch,
) -> BaseResult<usize> {
  let mut applied = 0_usize;
  for row in &batch.row_li {
    let change = CdcChange {
      op: if row.value.is_some() {
        ChangeOp::Put
      } else {
        ChangeOp::Delete
      },
      key: row.key.clone(),
      value: row.value.clone(),
      old_value: None,
      start_ts: Tso::ZERO,
      commit_ts: row.commit_ts,
      origin: CdcOrigin::Local,
    };
    for handle in handle_li {
      applied = applied.saturating_add(handle.apply_cdc_change(&change)?);
    }
  }
  Ok(applied)
}

/// Drains one feed into `handle_li` until `stop` fires or the feed fails.
///
/// `resume_ts` belongs to this stream alone: only this feed advances it, so a
/// reconnect of one range can never move another range's cursor. The returned
/// outcome tells the caller whether to stop or reopen, and whether this
/// connection delivered any batch so the reconnect backoff can reset.
///
/// # Errors
///
/// Returns the first cross-core wake failure raised while applying a batch.
pub async fn consume_cdc_row_feed<F: CdcRowFeed, B: KvClient + 'static>(
  feed: &mut F,
  handle_li: &[ValkeyCdcHandle<B>],
  stop: &Shutdown,
  resume_ts: &mut Tso,
) -> BaseResult<CdcDrainOutcome> {
  let mut progressed = false;
  loop {
    match select(stop.wait(), feed.next_row_batch()).await {
      Either::Left(()) => {
        feed.abort();
        return Ok(CdcDrainOutcome::Stop);
      }
      Either::Right(Ok(Some(batch))) => {
        if let Err(err) = apply_cdc_batch(handle_li, &batch) {
          feed.abort();
          return Err(err);
        }
        if batch.resolved_ts.get() > resume_ts.get() {
          *resume_ts = batch.resolved_ts;
          progressed = true;
        }
        if !batch.row_li.is_empty() {
          progressed = true;
        }
        // A simulator feed can answer with an empty batch without waiting, so
        // an idle round always yields instead of starving the executor.
        if batch.row_li.is_empty()
          && let Either::Left(()) = select(stop.wait(), sleep(CDC_FEED_IDLE)).await
        {
          feed.abort();
          return Ok(CdcDrainOutcome::Stop);
        }
      }
      Either::Right(Ok(None)) => {
        if let Either::Left(()) = select(stop.wait(), sleep(CDC_FEED_IDLE)).await {
          feed.abort();
          return Ok(CdcDrainOutcome::Stop);
        }
      }
      Either::Right(Err(_)) => {
        feed.abort();
        return Ok(CdcDrainOutcome::Reconnect { progressed });
      }
    }
  }
}
