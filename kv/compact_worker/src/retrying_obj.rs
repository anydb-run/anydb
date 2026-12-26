//! Bounded exponential-backoff retrying `ObjStore`/`ObjStreamStore` wrappers for compaction.

use core::{cell::Cell, future::Future, time::Duration};

use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::time::{sleep, try_now_ms};

const RETRY_MAX_ATTEMPTS: u32 = 5;
const RETRY_BASE_MS: u64 = 2;
const RETRY_MAX_MS: u64 = 128;

pub(crate) struct ObjRef<'a, O>(pub(crate) &'a O);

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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

impl<O: ObjStore + ObjStreamStore> ObjStreamStore for ObjRef<'_, O> {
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
  ) -> ObjResult<DirectTransferProbe> {
    self.0.probe_direct_transfer(key, range).await
  }
}

#[inline]
fn is_retryable_obj_err(err: &ObjErr) -> bool {
  match err {
    ObjErr::Io(_) => true,
    ObjErr::Backend(msg) => {
      let lower = msg.to_ascii_lowercase();
      [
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
      ]
      .iter()
      .any(|m| lower.contains(m))
    }
    _ => false,
  }
}

fn next_jitter_ms(rng: &Cell<u64>, attempt: u32, base_ms: u64, max_ms: u64) -> u64 {
  let exp = 1_u64 << attempt.min(16);
  let cap = base_ms.max(1).saturating_mul(exp).min(max_ms.max(1));
  let min_wait = (cap / 2).max(1);
  let span = cap.saturating_sub(min_wait).saturating_add(1);
  let mut x = rng.get();
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  if x == 0 {
    x = 0x9E37_79B9_7F4A_7C15;
  }
  rng.set(x);
  min_wait.saturating_add(x % span)
}

#[derive(Clone)]
pub(crate) struct WorkerRetryingObj<O> {
  inner: O,
  rng: Cell<u64>,
}

impl<O> WorkerRetryingObj<O> {
  pub(crate) fn new(inner: O) -> Self {
    let seed = try_now_ms().unwrap_or(0x517c_c1b7_2722_0a95) ^ 0x9E37_79B9_7F4A_7C15;
    Self {
      inner,
      rng: Cell::new(if seed == 0 {
        0x9E37_79B9_7F4A_7C15
      } else {
        seed
      }),
    }
  }
}

macro_rules! worker_retry_op {
  ($self:expr, $op:expr) => {{
    let mut attempt = 0_u32;
    loop {
      match $op.await {
        Ok(val) => return Ok(val),
        Err(err) if is_retryable_obj_err(&err) && attempt + 1 < RETRY_MAX_ATTEMPTS => {
          let wait = next_jitter_ms(&$self.rng, attempt, RETRY_BASE_MS, RETRY_MAX_MS);
          sleep(Duration::from_millis(wait)).await;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }};
}

impl<O: ObjStore> ObjStore for WorkerRetryingObj<O> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let mut saw_transient = false;
    let mut attempt = 0_u32;
    loop {
      match self.inner.put(key, data, cond.clone()).await {
        Ok(meta) => return Ok(meta),
        Err(ObjErr::AlreadyExists) if saw_transient && cond.match_cond == PutMatch::IfAbsent => {
          let remote = match self.head(key).await {
            Ok(meta) => meta,
            Err(ObjErr::NotFound) => return Err(ObjErr::AlreadyExists),
            Err(head_err) => return Err(head_err),
          };
          let same_epoch = cond
            .fence
            .as_ref()
            .is_none_or(|fence| remote.epoch == fence.epoch);
          if same_epoch
            && remote.size_byte == data.len() as u64
            && remote.checksum.verify(data).is_ok()
          {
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
          return Err(ObjErr::AlreadyExists);
        }
        Err(err) if is_retryable_obj_err(&err) && attempt + 1 < RETRY_MAX_ATTEMPTS => {
          saw_transient = true;
          let wait = next_jitter_ms(&self.rng, attempt, RETRY_BASE_MS, RETRY_MAX_MS);
          sleep(Duration::from_millis(wait)).await;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    worker_retry_op!(self, self.inner.get(key))
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    worker_retry_op!(self, self.inner.range_read(key, range))
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    worker_retry_op!(self, self.inner.head(key))
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    worker_retry_op!(self, self.inner.delete(key, cond.clone()))
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    worker_retry_op!(self, self.inner.open_read_session(key))
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    worker_retry_op!(self, self.inner.range_read_with_session(session, range))
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    worker_retry_op!(self, self.inner.list_page(req))
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    worker_retry_op!(self, self.inner.fence_epoch(scope, epoch))
  }
}

impl<O: ObjStore + ObjStreamStore> ObjStreamStore for WorkerRetryingObj<O> {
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
          if !delivered.get() && is_retryable_obj_err(&err) && attempt + 1 < RETRY_MAX_ATTEMPTS =>
        {
          let wait = next_jitter_ms(&self.rng, attempt, RETRY_BASE_MS, RETRY_MAX_MS);
          sleep(Duration::from_millis(wait)).await;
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
    worker_retry_op!(self, self.inner.probe_direct_transfer(key, range))
  }
}

pub(crate) async fn backoff_cas_sleep(attempt: u32) {
  let seed = try_now_ms().unwrap_or(0x517c_c1b7_2722_0a95) ^ u64::from(attempt).wrapping_add(1);
  let rng = Cell::new(if seed == 0 {
    0x9E37_79B9_7F4A_7C15
  } else {
    seed
  });
  let wait = next_jitter_ms(&rng, attempt, RETRY_BASE_MS, 32);
  sleep(Duration::from_millis(wait)).await;
}
