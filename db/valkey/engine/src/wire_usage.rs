//! Worker metering helper and the VALKEY collector pump.

use core::{mem, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_base::{RawUsageDelta, TimeoutBudget, now_ms};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::EngineId;
use anydb_usage::{KvUsageStore, boot_epoch_from, channel_pair};
use anydb_usage_worker::FLUSH_INTERVAL_MS;
use anydb_valkey_proto::put_error;
use hio_buf::{BufPool, LocalBufMut, PooledBuf, SizeClass, Slice, WriteRentExt};
use hio_exec::{
  Either, ReclaimId, select, sleep, try_now_ns, try_register_reclaim, unregister_reclaim,
};
use hio_sync::{AbortSource, Semaphore};
use hio_trait::{AsyncReadRent, AsyncWriteRent, IoBufMut, ReclaimHook};

use super::{Acceptor, ConnCtx, OVERSIZE_ERR, ServeSetup, accept_loop};
use crate::{
  METERING_ENABLED, Meter, Session, UsageDelta, blocking,
  pubsub::{PubSubHub, PubSubLimits},
  replica::ReaderBoard,
  tracking::{TrackingHub, TrackingLimits},
};

pub(super) struct MeteredUsage<'a> {
  meter: &'a Meter,
  acc: UsageDelta,
}

impl<'a> MeteredUsage<'a> {
  pub(super) fn new(meter: &'a Meter) -> Self {
    Self {
      meter,
      acc: UsageDelta::new(),
    }
  }

  pub(super) fn prepare(&mut self, session: &Session) {
    let now = if METERING_ENABLED { now_ms() } else { 0 };
    self
      .acc
      .prepare(self.meter, session.org, session.resource, session.user, now);
  }

  pub(super) fn add_bytes(&mut self, read_byte: u64, write_byte: u64) {
    self.acc.add_bytes(read_byte, write_byte);
  }

  pub(super) fn delta_mut(&mut self) -> &mut RawUsageDelta {
    self.acc.delta_mut()
  }

  pub(super) fn settle(&mut self) {
    self.acc.settle(self.meter);
  }
}

impl Drop for MeteredUsage<'_> {
  fn drop(&mut self) {
    self.settle();
  }
}

const MAX_RETAINED_BUF_CAP: usize = 64 * 1024;
const MIN_TAIL_READ: usize = 4 * 1024;

thread_local! {
  pub(super) static READ_POOL: BufPool = BufPool::new();
}

enum RecvStorage {
  Pooled(PooledBuf),
  Heap(Vec<u8>),
}

impl RecvStorage {
  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Pooled(buf) => buf.as_slice(),
      Self::Heap(vec) => vec.as_slice(),
    }
  }

  fn cap(&self) -> usize {
    match self {
      Self::Pooled(buf) => buf.cap(),
      Self::Heap(vec) => vec.capacity(),
    }
  }

  fn copy_within_front(&mut self, from: usize, len: usize) {
    let live = len - from;
    match self {
      Self::Pooled(buf) => {
        buf.as_mut_slice().copy_within(from..len, 0);
        buf.truncate(live);
      }
      Self::Heap(vec) => {
        vec.copy_within(from..len, 0);
        vec.truncate(live);
      }
    }
  }
}

/// Single contiguous receive window eliminating double-copying across pipeline batches.
///
/// Empty reads lease a 16 KiB `PooledBuf` directly from `READ_POOL`. Unconsumed
/// partial frames remain in place across `OUTPUT_WATERMARK` flushes and grow to
/// 64 KiB pooled or heap storage only when needed, releasing oversized heap
/// storage back to `READ_POOL` once fully consumed.
pub(super) struct RecvWindow {
  storage: RecvStorage,
  pos: usize,
  len: usize,
}

impl RecvWindow {
  pub(super) fn new(pool: &BufPool) -> Self {
    Self {
      storage: RecvStorage::Pooled(pool.alloc(SizeClass::K16)),
      pos: 0,
      len: 0,
    }
  }

  #[inline]
  pub(super) fn is_empty(&self) -> bool {
    self.pos >= self.len
  }

  #[inline]
  pub(super) fn unread_len(&self) -> usize {
    self.len.saturating_sub(self.pos)
  }

  #[inline]
  pub(super) fn unread(&self) -> &[u8] {
    &self.storage.as_slice()[self.pos..self.len]
  }

  pub(super) fn consume(&mut self, count: usize, pool: &BufPool) {
    self.pos = self.pos.saturating_add(count).min(self.len);
    if self.pos >= self.len {
      self.reset(pool);
      return;
    }
    let unread = self.len - self.pos;
    if unread <= SizeClass::K16.block_size() && self.storage.cap() > SizeClass::K16.block_size() {
      self.shrink_to_k16(pool);
    }
  }

  fn shrink_to_k16(&mut self, pool: &BufPool) {
    let live = self.len - self.pos;
    let mut pooled = pool.alloc(SizeClass::K16);
    if live > 0 {
      pooled.open_mut(0, live).copy_from_slice(self.unread());
    }
    self.storage = RecvStorage::Pooled(pooled);
    self.pos = 0;
    self.len = live;
  }

  fn reset(&mut self, pool: &BufPool) {
    self.pos = 0;
    self.len = 0;
    match &mut self.storage {
      RecvStorage::Pooled(buf) => {
        if buf.cap() > SizeClass::K16.block_size() {
          self.storage = RecvStorage::Pooled(pool.alloc(SizeClass::K16));
        } else {
          buf.clear();
        }
      }
      RecvStorage::Heap(_) => {
        self.storage = RecvStorage::Pooled(pool.alloc(SizeClass::K16));
      }
    }
  }

  fn compact(&mut self, pool: &BufPool) {
    if self.pos == 0 {
      return;
    }
    if self.pos >= self.len {
      self.reset(pool);
      return;
    }
    let live = self.len - self.pos;
    if live <= SizeClass::K16.block_size() && self.storage.cap() > SizeClass::K16.block_size() {
      self.shrink_to_k16(pool);
      return;
    }
    self.storage.copy_within_front(self.pos, self.len);
    self.pos = 0;
    self.len = live;
  }

  fn ensure_room(&mut self, need: usize, max_pending: usize, pool: &BufPool) -> bool {
    let unread = self.unread_len();
    if unread.saturating_add(need) > max_pending {
      return false;
    }
    if self.storage.cap().saturating_sub(self.len) >= need {
      return true;
    }
    if self.pos > 0 {
      self.compact(pool);
      if self.storage.cap().saturating_sub(self.len) >= need {
        return true;
      }
    }
    let want = self
      .len
      .saturating_add(need)
      .max(self.storage.cap().saturating_mul(2))
      .min(max_pending);
    let mut next = if want <= SizeClass::K64.block_size()
      && let Some(mut pooled) = pool.alloc_for(want)
    {
      if unread > 0 {
        pooled.open_mut(0, unread).copy_from_slice(self.unread());
      }
      RecvStorage::Pooled(pooled)
    } else {
      let mut vec = Vec::with_capacity(want);
      if unread > 0 {
        vec.extend_from_slice(self.unread());
      }
      RecvStorage::Heap(vec)
    };
    mem::swap(&mut self.storage, &mut next);
    self.pos = 0;
    self.len = unread;
    true
  }

  pub(super) fn append(&mut self, src: &[u8], max_pending: usize, pool: &BufPool) -> bool {
    if src.is_empty() {
      return true;
    }
    if !self.ensure_room(src.len(), max_pending, pool) {
      return false;
    }
    match &mut self.storage {
      RecvStorage::Pooled(buf) => {
        buf.open_mut(self.len, src.len()).copy_from_slice(src);
      }
      RecvStorage::Heap(vec) => {
        vec.extend_from_slice(src);
      }
    }
    self.len += src.len();
    true
  }

  /// Takes an empty `PooledBuf` for zero-copy reading; caller must call `finish_empty_read` or
  /// `reinstall_empty` if cancelled.
  pub(super) fn take_empty_pooled(&mut self, pool: &BufPool) -> PooledBuf {
    self.pos = 0;
    self.len = 0;
    let prev = mem::replace(&mut self.storage, RecvStorage::Heap(Vec::new()));
    match prev {
      RecvStorage::Pooled(mut buf) => {
        buf.clear();
        buf
      }
      RecvStorage::Heap(_) => pool.alloc(SizeClass::K16),
    }
  }

  pub(super) fn finish_empty_read(&mut self, buf: PooledBuf, read_n: usize) {
    self.storage = RecvStorage::Pooled(buf);
    self.pos = 0;
    self.len = read_n;
  }

  pub(super) fn reinstall_empty(&mut self, pool: &BufPool) {
    self.storage = RecvStorage::Pooled(pool.alloc(SizeClass::K16));
    self.pos = 0;
    self.len = 0;
  }

  /// Reads directly into the tail of a non-empty window without copying when the
  /// caller will not cancel the future (unauthenticated connections).
  pub(super) async fn read_tail<S: AsyncReadRent>(
    &mut self,
    stream: &mut S,
    max_pending: usize,
    timeout: Duration,
    pool: &BufPool,
  ) -> Option<usize> {
    let min_need = MIN_TAIL_READ.min(max_pending.saturating_sub(self.unread_len()));
    if min_need == 0 || !self.ensure_room(min_need, max_pending, pool) {
      return None;
    }
    let unread = self.unread_len();
    let max_add = max_pending.saturating_sub(unread);
    if max_add == 0 {
      return None;
    }
    let start = self.len;
    let end = start.saturating_add(self.storage.cap().saturating_sub(start).min(max_add));
    let owned = mem::replace(&mut self.storage, RecvStorage::Heap(Vec::new()));
    let (n, restored) = match owned {
      RecvStorage::Pooled(buf) => {
        let (n, buf) = read_into_slice(stream, buf, start, end, timeout).await?;
        (n, RecvStorage::Pooled(buf))
      }
      RecvStorage::Heap(buf) => {
        let (n, buf) = read_into_slice(stream, buf, start, end, timeout).await?;
        (n, RecvStorage::Heap(buf))
      }
    };
    self.storage = restored;
    self.len = start.saturating_add(n);
    Some(n)
  }
}

async fn read_into_slice<S: AsyncReadRent, B: IoBufMut>(
  stream: &mut S,
  buf: B,
  start: usize,
  end: usize,
  timeout: Duration,
) -> Option<(usize, B)> {
  let Ok(view) = Slice::new_mut_keep(buf, start, end) else {
    return None;
  };
  let (read, view) = match select(stream.read(view), sleep(timeout)).await {
    Either::Left(pair) => pair,
    Either::Right(()) => return None,
  };
  let Ok(n) = read else {
    return None;
  };
  Some((n, view.into_inner()))
}

#[inline]
pub(super) fn shrink_vec_buf(buf: &mut Vec<u8>) {
  if buf.capacity() > MAX_RETAINED_BUF_CAP && buf.len() <= MAX_RETAINED_BUF_CAP {
    if buf.is_empty() {
      *buf = Vec::new();
    } else {
      buf.shrink_to(MAX_RETAINED_BUF_CAP);
    }
  }
}

#[inline]
fn shrink_out_buf(out: &mut LocalBufMut) {
  if out.is_empty() && out.cap() > MAX_RETAINED_BUF_CAP {
    *out = LocalBufMut::new();
  }
}

pub(super) fn trim_read_pool(now_ns: u64) {
  READ_POOL.with(|pool| pool.on_reclaim(now_ns));
}

pub(super) fn has_read_pool_reclaim() -> bool {
  READ_POOL.with(ReclaimHook::has_reclaim)
}

pub(super) async fn read_chunk<S: AsyncReadRent>(
  stream: &mut S,
  mut buf: PooledBuf,
  timeout: Duration,
) -> Option<(usize, PooledBuf)> {
  buf.clear();
  let (read, buf) = match select(stream.read(buf), sleep(timeout)).await {
    Either::Left(pair) => pair,
    Either::Right(()) => return None,
  };
  Some((read.ok()?, buf))
}

pub(super) async fn flush_out<S: AsyncWriteRent>(
  stream: &mut S,
  out: LocalBufMut,
  timeout: Duration,
) -> Option<LocalBufMut> {
  let (written, mut out) = match select(stream.write_all(out), sleep(timeout)).await {
    Either::Left(pair) => pair,
    Either::Right(()) => return None,
  };
  written.ok()?;
  out.clear();
  shrink_out_buf(&mut out);
  Some(out)
}

pub(super) async fn reject_oversize<S: AsyncWriteRent>(
  stream: &mut S,
  out: LocalBufMut,
  keep: usize,
  meter: &Meter,
  session: Option<&Session>,
  timeout: Duration,
) -> Option<()> {
  let mut err = LocalBufMut::new();
  if let Some(prefix) = out.get(..keep) {
    err.put_slice(prefix);
  }
  drop(out);
  let before = err.len();
  put_error(&mut err, OVERSIZE_ERR).ok()?;
  let error_len = err.len().saturating_sub(before);
  if let Some(session) = session {
    let delta = RawUsageDelta::default().with_io_byte(0, error_len as u64);
    meter.record(session.org, session.resource, session.user, now_ms(), delta);
  }
  flush_out(stream, err, timeout).await?;
  None
}

struct ReadPoolReclaim;

impl ReclaimHook for ReadPoolReclaim {
  fn on_reclaim(&self, now_ns: u64) {
    trim_read_pool(now_ns);
  }

  fn has_reclaim(&self) -> bool {
    has_read_pool_reclaim()
  }
}

struct ReclaimGuard(Option<ReclaimId>);

impl Drop for ReclaimGuard {
  fn drop(&mut self) {
    if let Some(id) = self.0.take() {
      unregister_reclaim(id);
    }
    if let Ok(now_ns) = try_now_ns() {
      trim_read_pool(now_ns);
    }
  }
}

pub(super) async fn run_serve<P, K, A, S>(setup: ServeSetup<P, K, A>) -> Result<(), String>
where
  P: TenantPlaneSpi + 'static,
  K: KvStore + Clone + 'static,
  A: Acceptor<S> + 'static,
  S: AsyncReadRent + AsyncWriteRent + 'static,
{
  let ServeSetup {
    plane,
    kv,
    sys,
    cfg,
    stop,
    require_tls,
    refresh,
    max_output,
    io_timeout,
    max_connections,
    accept,
    plain,
    tls,
  } = setup;
  if max_connections == 0 {
    return Err(String::from("max_connections must be greater than zero"));
  }
  if max_output == 0 {
    return Err(String::from("max_output must be greater than zero"));
  }
  let max_connections = max_connections.min(hio_sync::MAX_PERMIT);
  let reclaim_id = match try_register_reclaim(Rc::new(ReadPoolReclaim)) {
    Ok(id) => Some(id),
    Err(err) => {
      log::debug!("anydb: valkey failed to register read pool reclaim hook: {err}");
      None
    }
  };
  let _reclaim_guard = ReclaimGuard(reclaim_id);
  let (tx, rx) = channel_pair(64);
  let epoch = boot_epoch_from(anydb_base::random_fill).map_err(|err| err.to_string())?;
  let mut collector = rx.into_collector_with_id(cfg.node_id, epoch, EngineId::VALKEY);
  let store = KvUsageStore::new(sys).with_engine(EngineId::VALKEY, kv.clone());
  let board = ReaderBoard::new(cfg.node_id, cfg.worker_core);
  let board_kv = kv.clone();
  let board_pump = board.clone();
  let meter = Rc::new(Meter::new(tx.sink()));
  let ctx = Rc::new(ConnCtx {
    plane,
    kv,
    meter: Rc::clone(&meter),
    abort: stop.clone(),
    require_tls,
    refresh,
    max_output,
    io_timeout,
    limit: Rc::new(Semaphore::new(max_connections)),
    board,
    pubsub: PubSubHub::new(PubSubLimits::default()),
    tracking: TrackingHub::new(TrackingLimits::default()),
    waiters: blocking::waiter_hub(),
  });
  let accept = Rc::new(accept);
  let plain_loop = accept_loop::<P, K, A, S>(plain, false, Rc::clone(&accept), Rc::clone(&ctx));
  let listen = async move {
    match tls {
      Some(listener) => {
        let tls_loop = accept_loop::<P, K, A, S>(listener, true, accept, Rc::clone(&ctx));
        match select(plain_loop, tls_loop).await {
          Either::Left(result) | Either::Right(result) => result,
        }
      }
      None => plain_loop.await,
    }
  };
  let drain = AbortSource::new();
  let interval = Duration::from_millis(cfg.flush_interval_ms.max(1));
  let handoff = Duration::from_millis(FLUSH_INTERVAL_MS);
  let pump = async {
    let mut next_meter = Instant::now() + interval;
    let mut next_board = Instant::now() + handoff;
    loop {
      let now = Instant::now();
      let wait = next_meter
        .saturating_duration_since(now)
        .min(next_board.saturating_duration_since(now))
        .min(collector.flush_in(now, interval).unwrap_or(Duration::MAX));
      if matches!(select(sleep(wait), stop.aborted()).await, Either::Right(())) {
        break;
      }
      let now = Instant::now();
      if now >= next_meter {
        meter.flush();
        next_meter = now + interval;
      }
      if now >= next_board {
        if let Err(err) = board_pump.refresh(&board_kv, anydb_base::now_ms()).await {
          log::warn!("anydb: valkey reader board refresh failed: {err}");
        }
        next_board = now + handoff;
      }
      let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(30)), None, None);
      if let Err(err) = collector
        .flush_ready(&store, interval, false, budget, &stop)
        .await
      {
        log::debug!("anydb: valkey periodic usage flush failed: {err}");
      }
    }
  };
  let result = match select(listen, pump).await {
    Either::Left(result) => result.map_err(|err| err.to_string()),
    Either::Right(()) => Ok(()),
  };
  meter.shutdown().await.map_err(|e| e.to_string())?;
  collector.finish_input();
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(30)), None, None);
  collector
    .flush_ready(&store, interval, true, budget, &drain.token())
    .await
    .map_err(|e| e.to_string())?;
  result
}
