//! Single-core `!Send`, lock-free retrying [`ObjStore`] wrapper with jittered exponential backoff
//! and `IfAbsent` timeout idempotency verification via `head`.

use core::{cell::Cell, future::Future, time::Duration};

use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio_exec::{sleep, try_now_ns};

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

/// Returns `true` only for transient I/O or transport/availability `Backend` failures.
///
/// Deterministic errors (`StaleEpoch`, `Corrupt`, `InvalidKey`, `InvalidArg`, `AlreadyExists`,
/// `VersionConflict`, `NotFound`, `Cancelled`, `Protocol`, arithmetic/injected failures) never retry.
#[inline]
pub fn is_retryable_obj_err(err: &ObjErr) -> bool {
  match err {
    ObjErr::Io(_) => true,
    ObjErr::Backend(msg) => is_retryable_backend_msg(msg),
    _ => false,
  }
}

fn is_retryable_backend_msg(msg: &str) -> bool {
  const TRANSIENT_MARKERS: [&str; 16] = [
    "timeout",
    "timed out",
    "stalled",
    "temporar",
    "unavailable",
    "retry",
    "busy",
    "throttle",
    "overload",
    "connection",
    "reset",
    "broken pipe",
    "eof",
    "offline",
    "unreachable",
    "quorum",
  ];
  let lower = msg.to_ascii_lowercase();
  TRANSIENT_MARKERS.iter().any(|m| lower.contains(m))
}

/// Single-core `!Send`, lock-free [`ObjStore`] decorator performing bounded jittered backoff on
/// transient failures and `head`-based idempotency recovery on `IfAbsent` write timeouts.
#[derive(Debug, Clone)]
pub struct RetryingObj<O> {
  inner: O,
  cfg: RetryCfg,
  rng_state: Cell<u64>,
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
    let seed = try_now_ns().unwrap_or(0x517c_c1b7_2722_0a95) ^ 0x9E37_79B9_7F4A_7C15;
    Self {
      inner,
      cfg,
      rng_state: Cell::new(if seed == 0 {
        0x9E37_79B9_7F4A_7C15
      } else {
        seed
      }),
    }
  }

  /// Borrows the underlying [`ObjStore`].
  #[inline]
  pub const fn inner(&self) -> &O {
    &self.inner
  }

  /// Returns the configured [`RetryCfg`].
  #[inline]
  pub const fn cfg(&self) -> RetryCfg {
    self.cfg
  }

  /// Unwraps the inner [`ObjStore`].
  #[inline]
  pub fn into_inner(self) -> O {
    self.inner
  }

  fn next_jitter_ms(&self, attempt: u32) -> u64 {
    let exp = 1_u64 << attempt.min(16);
    let cap = self
      .cfg
      .base_backoff_ms
      .max(1)
      .saturating_mul(exp)
      .min(self.cfg.max_backoff_ms.max(1));
    let min_wait = (cap / 2).max(1);
    let span = cap.saturating_sub(min_wait).saturating_add(1);

    let mut x = self.rng_state.get();
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    if x == 0 {
      x = 0x9E37_79B9_7F4A_7C15;
    }
    self.rng_state.set(x);
    min_wait.saturating_add(x % span)
  }

  async fn backoff_sleep(&self, attempt: u32) {
    let ms = self.next_jitter_ms(attempt);
    sleep(Duration::from_millis(ms)).await;
  }
}

macro_rules! retry_idempotent {
  ($self:expr, $op:expr) => {{
    let max_attempts = $self.cfg.max_attempts.max(1);
    let mut attempt = 0_u32;
    loop {
      match $op.await {
        Ok(val) => return Ok(val),
        Err(err) if is_retryable_obj_err(&err) && attempt + 1 < max_attempts => {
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
        Err(err) if is_retryable_obj_err(&err) && attempt + 1 < max_attempts => {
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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    retry_idempotent!(self, self.inner.fence_epoch(scope, epoch))
  }
}

impl<O: ObjStore + ObjStreamStore> ObjStreamStore for RetryingObj<O> {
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
        Err(err)
          if !delivered.get() && is_retryable_obj_err(&err) && attempt + 1 < max_attempts =>
        {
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
  ) -> ObjResult<DirectTransferProbe> {
    retry_idempotent!(self, self.inner.probe_direct_transfer(key, range))
  }
}
