//! Per-core epoch-window allocator for high-frequency S3 blob/upload ids and jittered backoff.

use anydb_base::hio_ctrl::cas_backoff_wait;
use anydb_spi_kv::{KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_rel::RelErr;
use anydb_spi_tenant::TenantErr;
use anydb_tenant::Error as TenantError;

use crate::error::{S3Error, S3Result, is_retryable_kv_err};

const EPOCH_SEQ_BITS: u32 = 20;
const EPOCH_SEQ_CAP: u32 = 1 << EPOCH_SEQ_BITS;
const EPOCH_HIGH_BIT: u64 = 1_u64 << 63;
const EPOCH_MASK: u64 = 0x7ff_ffff_ffff;

pub(crate) const EPOCH_ALLOC_RETRIES: usize = 12;

#[derive(Debug, Default)]
pub(crate) struct EpochAllocWindow {
  epoch: u64,
  next_seq: u32,
  active: bool,
}

impl EpochAllocWindow {
  #[inline]
  const fn encode(epoch: u64, seq: u32) -> u64 {
    EPOCH_HIGH_BIT | ((epoch & EPOCH_MASK) << EPOCH_SEQ_BITS) | (seq as u64)
  }

  /// Takes the next id from the active per-core epoch window without touching KV.
  pub(crate) fn take_cached(&mut self) -> Option<u64> {
    if self.active && self.next_seq < EPOCH_SEQ_CAP {
      let id = Self::encode(self.epoch, self.next_seq);
      self.next_seq += 1;
      Some(id)
    } else {
      None
    }
  }

  /// Installs a freshly allocated global epoch (unless another concurrent fiber populated one)
  /// and hands out sequence `0` of `epoch`.
  pub(crate) fn install_and_take(&mut self, epoch: u64) -> u64 {
    if self.active && self.next_seq < EPOCH_SEQ_CAP {
      return Self::encode(epoch, 0);
    }
    self.epoch = epoch;
    self.next_seq = 1;
    self.active = true;
    Self::encode(epoch, 0)
  }
}

pub(crate) fn is_retryable_tenant_err(err: &TenantError) -> bool {
  match err {
    TenantError::Conflict => true,
    TenantError::Kv(kv) => is_retryable_kv_err(kv),
    TenantError::Rel(RelErr::Kv(kv)) => is_retryable_kv_err(kv),
    TenantError::Spi(spi) => matches!(spi, TenantErr::Unavailable(_) | TenantErr::Timeout),
    _ => false,
  }
}

/// Bounded jittered exponential backoff delegated to `anydb_base`/`hio_ctrl`.
pub(crate) async fn jitter_backoff_sleep(attempt: usize) {
  let attempt_u32 = u32::try_from(attempt).unwrap_or(u32::MAX);
  let _ = cas_backoff_wait(attempt_u32, None).await;
}

/// Begins a transaction and acquires shared and exclusive keys in order, rolling back on failure.
pub(crate) async fn begin_locked_txn<B: KvStore>(
  kv: &B,
  shared_keys: &[&[u8]],
  excl_keys: &[&[u8]],
) -> S3Result<B::Txn> {
  let mut txn = kv.begin(None).await?;
  if !shared_keys.is_empty()
    && let Err(err) = txn
      .lock_keys(shared_keys, LockMode::Shared, LockWaitPolicy::Block, None)
      .await
  {
    let _ = txn.rollback().await;
    return Err(err.into());
  }
  if !excl_keys.is_empty()
    && let Err(err) = txn
      .lock_keys(excl_keys, LockMode::Exclusive, LockWaitPolicy::Block, None)
      .await
  {
    let _ = txn.rollback().await;
    return Err(err.into());
  }
  Ok(txn)
}

/// Rolls back `txn` and sleeps if `err` is retryable within `max_attempts`; otherwise returns `err`.
pub(crate) async fn should_retry_after_rollback<T: KvTxn>(
  txn: T,
  err: S3Error,
  attempt: usize,
  max_attempts: usize,
) -> S3Result<()> {
  let _ = txn.rollback().await;
  if err.is_retryable() && attempt + 1 < max_attempts {
    jitter_backoff_sleep(attempt).await;
    Ok(())
  } else {
    Err(err)
  }
}
