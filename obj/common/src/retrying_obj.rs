//! Single-core `!Send`, lock-free retrying [`ObjStore`] decorator with jittered
//! exponential backoff and `IfAbsent` timeout idempotency verification via `head`.

use core::{cell::Cell, future::Future};

use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, PutMatch, RangeSpec,
  StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio_ctrl::ExpBackoff;
use hio_exec::sleep;

const DEFAULT_MAX_ATTEMPTS: u32 = 5;
const DEFAULT_BASE_BACKOFF_MS: u64 = 2;
const DEFAULT_MAX_BACKOFF_MS: u64 = 128;

/// Retry budget and exponential backoff configuration for [`RetryingObj`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryCfg {
  /// Maximum total attempts per operation (minimum `1`, default `5`).
  pub max_attempts: u32,
  /// Base backoff cap in milliseconds before exponential growth and jitter (default `2`).
  pub base_backoff_ms: u64,
  /// Maximum backoff sleep cap in milliseconds between retries (default `128`).
  pub max_backoff_ms: u64,
}

impl Default for RetryCfg {
  fn default() -> Self {
    Self {
      max_attempts: DEFAULT_MAX_ATTEMPTS,
      base_backoff_ms: DEFAULT_BASE_BACKOFF_MS,
      max_backoff_ms: DEFAULT_MAX_BACKOFF_MS,
    }
  }
}

/// Single-core `!Send`, lock-free [`ObjStore`] decorator performing bounded jittered backoff on
/// transient failures and `head`-based idempotency recovery on `IfAbsent` write timeouts.
#[derive(Debug, Clone)]
pub struct RetryingObj<O> {
  inner: O,
  cfg: RetryCfg,
  backoff: ExpBackoff,
}

impl<O> RetryingObj<O> {
  /// Wraps `inner` with default retry bounds (`5` attempts, `2ms..=128ms` jittered backoff).
  #[inline]
  pub fn new(inner: O) -> Self {
    Self::with_cfg(inner, RetryCfg::default())
  }

  /// Wraps `inner` with explicit [`RetryCfg`].
  #[inline]
  pub fn with_cfg(inner: O, cfg: RetryCfg) -> Self {
    let base_us = cfg.base_backoff_ms.max(1).saturating_mul(1_000);
    let cap_us = cfg.max_backoff_ms.max(1).saturating_mul(1_000);
    Self {
      inner,
      cfg,
      backoff: ExpBackoff::new(base_us, cap_us, 16),
    }
  }

  /// Unwraps the inner [`ObjStore`].
  #[inline]
  pub fn into_inner(self) -> O {
    self.inner
  }

  async fn backoff_sleep(&self, attempt: u32) {
    sleep(self.backoff.equal_jitter_delay(attempt)).await;
  }
}

macro_rules! retry_idempotent {
  ($self:expr, $op:expr) => {{
    let max_attempts = $self.cfg.max_attempts.max(1);
    let mut attempt = 0_u32;
    loop {
      match $op.await {
        Ok(val) => return Ok(val),
        Err(err) if err.is_retryable() && attempt + 1 < max_attempts => {
          $self.backoff_sleep(attempt).await;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }};
}

impl<O: ObjStore> RetryingObj<O> {
  async fn verify_if_absent_head(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: &PutCond,
  ) -> ObjResult<ObjMeta> {
    let remote = match self.head(key).await {
      Ok(meta) => meta,
      Err(ObjErr::NotFound) => return Err(ObjErr::AlreadyExists),
      Err(head_err) => return Err(head_err),
    };
    let same_epoch = cond
      .fence
      .as_ref()
      .is_none_or(|fence| remote.epoch == fence.epoch);
    let same_size = remote.size_byte == data.len() as u64;
    if same_epoch && same_size && remote.checksum.verify(data).is_ok() {
      return Ok(remote);
    }
    if let Some(ref fence) = cond.fence
      && remote.epoch > fence.epoch
    {
      return Err(ObjErr::StaleEpoch {
        expected: remote.epoch,
        actual: fence.epoch,
      });
    }
    Err(ObjErr::AlreadyExists)
  }
}

impl<O: ObjStore> ObjStore for RetryingObj<O> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let max_attempts = self.cfg.max_attempts.max(1);
    let mut saw_transient = false;
    let mut attempt = 0_u32;
    loop {
      match self.inner.put(key, data, cond.clone()).await {
        Ok(meta) => return Ok(meta),
        Err(ObjErr::AlreadyExists) if saw_transient && cond.match_cond == PutMatch::IfAbsent => {
          return self.verify_if_absent_head(key, data, &cond).await;
        }
        Err(err) if err.is_retryable() && attempt + 1 < max_attempts => {
          saw_transient = true;
          self.backoff_sleep(attempt).await;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    retry_idempotent!(self, self.inner.get(key))
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    retry_idempotent!(self, self.inner.range_read(key, range))
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    retry_idempotent!(self, self.inner.head(key))
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    retry_idempotent!(self, self.inner.delete(key, cond.clone()))
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    retry_idempotent!(self, self.inner.open_read_session(key))
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    retry_idempotent!(self, self.inner.range_read_with_session(session, range))
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    retry_idempotent!(self, self.inner.list_page(req))
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    retry_idempotent!(self, self.inner.prefix_empty(prefix, start_after))
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    retry_idempotent!(self, self.inner.fence_epoch(scope, epoch))
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    self.inner.max_stream_obj_bytes()
  }
}

impl<O: ObjStore + ObjStreamStore> ObjStreamStore for RetryingObj<O> {
  type PinnedFile = O::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    let max_attempts = self.cfg.max_attempts.max(1);
    let delivered = Cell::new(false);
    let mut attempt = 0_u32;
    loop {
      let mut cb = |chunk: Vec<u8>| {
        delivered.set(true);
        on_chunk(chunk)
      };
      match self.inner.get_stream(req.clone(), &mut cb).await {
        Ok(total) => return Ok(total),
        Err(err) if !delivered.get() && err.is_retryable() && attempt + 1 < max_attempts => {
          self.backoff_sleep(attempt).await;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    retry_idempotent!(self, self.inner.probe_direct_transfer(key, range))
  }
}

/// Borrowed [`ObjStore`] adapter that stays `Clone` and `Copy` regardless of the inner store.
pub struct ObjRef<'a, O>(pub &'a O);

impl<O> Clone for ObjRef<'_, O> {
  #[inline]
  fn clone(&self) -> Self {
    *self
  }
}

impl<O> Copy for ObjRef<'_, O> {}

impl<O: ObjStore> ObjStore for ObjRef<'_, O> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.0.delete(key, cond).await
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self.0.open_read_session(key).await
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self.0.range_read_with_session(session, range).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.0.prefix_empty(prefix, start_after).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    self.0.max_stream_obj_bytes()
  }
}

impl<O: ObjStore + ObjStreamStore> ObjStreamStore for ObjRef<'_, O> {
  type PinnedFile = O::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.0.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.0.get_stream(req, on_chunk).await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    self.0.probe_direct_transfer(key, range).await
  }
}
