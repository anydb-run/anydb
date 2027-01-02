//! Single-core `!Send` per-drive read timeout, adaptive windowing, and hedged quorum helpers.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};
use std::rc::Rc;

mod write;

use anydb_obj_common::next_k_subset;
use anydb_spi_obj::{ObjErr, ObjResult};
use hio_exec::{Sleep, sleep, timeout, try_now_ns};
use hio_sync::Notify;
pub(crate) use write::{WriteQuorumCfg, WriteQuorumOutcome, join_writes_quorum_with_tail};

const INLINE_SLOTS: usize = 16;
const MIN_ADAPTIVE_HEDGE: Duration = Duration::from_millis(8);
const ADAPTIVE_DEFAULT_CEIL: Duration = Duration::from_millis(25);
const MIN_HEDGE_STAGGER: Duration = Duration::from_millis(2);
const MIN_WRITE_TAIL_WINDOW: Duration = Duration::from_millis(15);
const DEFAULT_COLD_WRITE_TAIL_WINDOW: Duration = Duration::from_millis(50);
const MAX_WRITE_TAIL_WINDOW: Duration = Duration::from_millis(200);
pub(crate) const DEFAULT_WRITE_TAIL_HARD_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const MAX_WRITE_TAIL_HARD_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const MAX_INFLIGHT_WRITE_TAILS: usize = 256;

#[inline]
fn median_p95_ns(p95_li: &mut [u64]) -> Option<u64> {
  if p95_li.is_empty() {
    return None;
  }
  p95_li.sort_unstable();
  Some(p95_li[(p95_li.len() - 1) / 2])
}

/// Resolves an adaptive read hedge delay from target healthy drives' per-drive P95 samples.
pub(crate) fn resolve_hedge_delay_from_p95(
  p95_li: &mut [u64],
  hedge_delay: Duration,
  slow_threshold: Duration,
) -> Duration {
  if hedge_delay.is_zero() {
    return Duration::ZERO;
  }
  let Some(p95_ns) = median_p95_ns(p95_li) else {
    return hedge_delay;
  };
  let target = Duration::from_nanos(p95_ns.saturating_mul(2));
  if hedge_delay == ADAPTIVE_DEFAULT_CEIL {
    let floor = MIN_ADAPTIVE_HEDGE.min(hedge_delay);
    target.max(floor).min(hedge_delay)
  } else if hedge_delay >= slow_threshold {
    target.max(slow_threshold).min(hedge_delay)
  } else {
    hedge_delay
  }
}

/// Resolves an aggressive `2 * P95` early hedge timeout for sub-shard range reads.
pub(crate) fn resolve_range_p95_hedge(p95_li: &mut [u64], hedge_delay: Duration) -> Duration {
  if hedge_delay.is_zero() {
    return Duration::ZERO;
  }
  let Some(p95_ns) = median_p95_ns(p95_li) else {
    return hedge_delay;
  };
  let target = Duration::from_nanos(p95_ns.saturating_mul(2));
  target.max(Duration::from_millis(1)).min(hedge_delay)
}

/// Resolves an adaptive write tail window from target healthy drives' per-drive P95 samples.
pub(crate) fn resolve_write_tail_from_p95(p95_li: &mut [u64], hard_timeout: Duration) -> Duration {
  let Some(p95_ns) = median_p95_ns(p95_li) else {
    return DEFAULT_COLD_WRITE_TAIL_WINDOW.min(hard_timeout);
  };
  let target = Duration::from_nanos(p95_ns.saturating_mul(2));
  target
    .clamp(MIN_WRITE_TAIL_WINDOW, MAX_WRITE_TAIL_WINDOW)
    .min(hard_timeout)
}

/// Single-write cancellation and completion signal shared with async tail tasks.
pub(crate) struct TailCancelToken {
  cancelled: Cell<bool>,
  committed: Cell<bool>,
  any_failed: Cell<bool>,
  notify: Notify,
}

impl TailCancelToken {
  pub(crate) fn new() -> Self {
    Self {
      cancelled: Cell::new(false),
      committed: Cell::new(false),
      any_failed: Cell::new(false),
      notify: Notify::new(),
    }
  }

  pub(crate) fn cancel(&self) {
    self.cancelled.set(true);
    self.notify.notify_waiter_li();
  }

  #[inline]
  pub(crate) const fn is_cancelled(&self) -> bool {
    self.cancelled.get()
  }

  #[inline]
  pub(crate) fn mark_committed(&self) {
    self.committed.set(true);
  }

  #[inline]
  pub(crate) const fn is_committed(&self) -> bool {
    self.committed.get()
  }

  #[inline]
  pub(crate) fn mark_failed(&self) {
    self.any_failed.set(true);
  }

  #[inline]
  pub(crate) const fn has_failed(&self) -> bool {
    self.any_failed.get()
  }

  pub(crate) async fn notified(&self) {
    self.notify.notified().await;
  }
}

/// Bounded per-cluster registry tracking in-flight async write tail tasks for shutdown and draining.
pub(crate) struct WriteTailGate {
  pub(crate) inflight_writes: usize,
  pub(crate) closed: bool,
  pub(crate) shutdown_notify: Rc<Notify>,
  pub(crate) idle_notify: Rc<Notify>,
}

impl WriteTailGate {
  pub(crate) fn new() -> Self {
    Self {
      inflight_writes: 0,
      closed: false,
      shutdown_notify: Rc::new(Notify::new()),
      idle_notify: Rc::new(Notify::new()),
    }
  }

  pub(crate) fn shutdown(&mut self) {
    self.closed = true;
    self.shutdown_notify.notify_waiter_li();
  }
}

/// RAII guard decrementing [`WriteTailGate::inflight_writes`] and waking drain waiters on drop.
pub(crate) struct WriteTailTaskGuard {
  gate: Rc<RefCell<WriteTailGate>>,
  count: usize,
}

impl WriteTailTaskGuard {
  pub(crate) fn try_acquire(
    gate: &Rc<RefCell<WriteTailGate>>,
    count: usize,
  ) -> Option<(Self, Rc<Notify>)> {
    let mut g = gate.borrow_mut();
    if g.closed || g.inflight_writes.saturating_add(count) > MAX_INFLIGHT_WRITE_TAILS {
      return None;
    }
    g.inflight_writes += count;
    let shutdown_notify = Rc::clone(&g.shutdown_notify);
    drop(g);
    Some((
      Self {
        gate: Rc::clone(gate),
        count,
      },
      shutdown_notify,
    ))
  }
}

impl Drop for WriteTailTaskGuard {
  fn drop(&mut self) {
    if self.count == 0 {
      return;
    }
    let idle_notify = {
      let mut g = self.gate.borrow_mut();
      g.inflight_writes = g.inflight_writes.saturating_sub(self.count);
      (g.inflight_writes == 0).then(|| Rc::clone(&g.idle_notify))
    };
    if let Some(notify) = idle_notify {
      notify.notify_waiter_li();
    }
  }
}

pub(crate) struct InFlightTailWrite<Fut> {
  pub(crate) endpoint: Box<str>,
  pub(crate) started: ClockMark,
  pub(crate) fut: Pin<Box<Fut>>,
}

#[derive(Clone, Copy)]
pub(crate) struct ClockMark {
  wheel_ns: Option<u64>,
}

impl ClockMark {
  #[inline]
  pub(crate) fn now() -> Self {
    Self {
      wheel_ns: try_now_ns().ok(),
    }
  }

  #[inline]
  pub(crate) fn elapsed(self, later: Self) -> Duration {
    if let (Some(start), Some(end)) = (self.wheel_ns, later.wheel_ns) {
      Duration::from_nanos(end.saturating_sub(start))
    } else {
      Duration::ZERO
    }
  }
}

pub(crate) struct HedgeCandidate<'a, C> {
  pub(crate) shard_idx: usize,
  pub(crate) endpoint: &'a str,
  pub(crate) ctx: C,
}

#[derive(Clone, Copy)]
pub(crate) struct HedgeOpts {
  pub(crate) quorum: usize,
  pub(crate) total_slots: usize,
  pub(crate) read_timeout: Duration,
  pub(crate) hedge_delay: Duration,
  pub(crate) slow_threshold: Duration,
}

#[derive(Clone, Copy)]
pub(crate) struct ReadQuorumOpts {
  pub(crate) hedge: HedgeOpts,
  pub(crate) is_hedge_slice: bool,
}

#[derive(Clone, Copy)]
pub(super) struct SlotMeta<'a> {
  shard_idx: usize,
  endpoint: &'a str,
  started: ClockMark,
}

enum DriveOut {
  Ok(Vec<u8>),
  TimedOut,
  Err,
}

pub(crate) async fn read_with_timeout<T, F>(timeout_dur: Duration, fut: F) -> ObjResult<T>
where
  F: Future<Output = ObjResult<T>>,
{
  if try_now_ns().is_ok() && !timeout_dur.is_zero() {
    match timeout(timeout_dur, fut).await {
      Ok(res) => res,
      Err(_) => Err(ObjErr::Backend("drive read timeout".into())),
    }
  } else {
    fut.await
  }
}

async fn run_drive_fut<F>(timeout_dur: Duration, fut: F) -> DriveOut
where
  F: Future<Output = ObjResult<Vec<u8>>>,
{
  if try_now_ns().is_ok() && !timeout_dur.is_zero() {
    match timeout(timeout_dur, fut).await {
      Ok(Ok(buf)) => DriveOut::Ok(buf),
      Ok(Err(_)) => DriveOut::Err,
      Err(_) => DriveOut::TimedOut,
    }
  } else {
    match fut.await {
      Ok(buf) => DriveOut::Ok(buf),
      Err(_) => DriveOut::Err,
    }
  }
}

pub(super) type BoxedSlotList<F> = Vec<Option<Pin<Box<F>>>>;

fn alloc_slot<'a, F>(
  metas: &mut Vec<Option<SlotMeta<'a>>>,
  futs: &mut BoxedSlotList<F>,
  meta: SlotMeta<'a>,
  fut: F,
) {
  for (i, slot) in metas.iter_mut().enumerate() {
    if slot.is_none() {
      *slot = Some(meta);
      futs[i] = Some(Box::pin(fut));
      return;
    }
  }
  metas.push(Some(meta));
  futs.push(Some(Box::pin(fut)));
}

pub(crate) async fn read_quorum_hedged<'a, C, Fut>(
  opts: HedgeOpts,
  candidates: &[HedgeCandidate<'a, C>],
  make_fut: impl FnMut(C, usize) -> Fut,
  on_ok: impl FnMut(&str, Duration),
  on_slow: impl FnMut(&str),
  on_err: impl FnMut(&str),
) -> Vec<Option<Vec<u8>>>
where
  C: Copy,
  Fut: Future<Output = ObjResult<Vec<u8>>>,
{
  read_quorum_hedged_opts(
    ReadQuorumOpts {
      hedge: opts,
      is_hedge_slice: false,
    },
    candidates,
    make_fut,
    on_ok,
    on_slow,
    on_err,
  )
  .await
}

pub(crate) async fn read_quorum_hedged_opts<'a, C, Fut>(
  quorum_opts: ReadQuorumOpts,
  candidates: &[HedgeCandidate<'a, C>],
  mut make_fut: impl FnMut(C, usize) -> Fut,
  mut on_ok: impl FnMut(&str, Duration),
  mut on_slow: impl FnMut(&str),
  mut on_err: impl FnMut(&str),
) -> Vec<Option<Vec<u8>>>
where
  C: Copy,
  Fut: Future<Output = ObjResult<Vec<u8>>>,
{
  let opts = quorum_opts.hedge;
  let mut results = vec![None; opts.total_slots];
  if opts.quorum == 0 || candidates.is_empty() {
    return results;
  }

  let init_cap = opts.quorum.min(candidates.len());
  let mut futs = Vec::with_capacity(init_cap);
  let mut metas: Vec<Option<SlotMeta<'a>>> = Vec::with_capacity(init_cap);
  let mut active_cnt = 0_usize;
  let mut next_cand = 0_usize;

  let mut launch_next = |next_cand: &mut usize,
                         futs: &mut BoxedSlotList<_>,
                         metas: &mut Vec<Option<SlotMeta<'a>>>,
                         active_cnt: &mut usize|
   -> bool {
    let Some(cand) = candidates.get(*next_cand) else {
      return false;
    };
    *next_cand += 1;
    let meta = SlotMeta {
      shard_idx: cand.shard_idx,
      endpoint: cand.endpoint,
      started: ClockMark::now(),
    };
    let wrapped = run_drive_fut(opts.read_timeout, make_fut(cand.ctx, cand.shard_idx));
    alloc_slot(metas, futs, meta, wrapped);
    *active_cnt += 1;
    true
  };

  let initial_n = opts.quorum.min(candidates.len());
  for _ in 0..initial_n {
    launch_next(&mut next_cand, &mut futs, &mut metas, &mut active_cnt);
  }

  let effective_hedge = opts.hedge_delay;
  let timer_ready = try_now_ns().is_ok();
  let mut hedge_sleep = pin!(None::<Sleep>);
  if next_cand < candidates.len() && timer_ready {
    if effective_hedge.is_zero() {
      while launch_next(&mut next_cand, &mut futs, &mut metas, &mut active_cnt) {}
    } else {
      hedge_sleep.as_mut().set(Some(sleep(effective_hedge)));
    }
  }

  let mut ok_cnt = 0_usize;
  poll_fn(|cx| {
    loop {
      let mut launched = false;
      for slot_idx in 0..futs.len() {
        let ready = match futs[slot_idx].as_mut() {
          Some(fut) => match fut.as_mut().poll(cx) {
            Poll::Ready(out) => {
              futs[slot_idx] = None;
              Some((out, metas[slot_idx].take()))
            }
            Poll::Pending => None,
          },
          None => None,
        };

        let Some((out, Some(meta))) = ready else {
          continue;
        };
        active_cnt -= 1;
        let now = ClockMark::now();
        let elapsed = meta.started.elapsed(now);
        match out {
          DriveOut::Ok(buf) => {
            on_ok(meta.endpoint, elapsed);
            if results[meta.shard_idx].is_none() {
              results[meta.shard_idx] = Some(buf);
              ok_cnt += 1;
            }
          }
          DriveOut::TimedOut => {
            if opts.read_timeout >= opts.slow_threshold || elapsed >= opts.slow_threshold {
              on_slow(meta.endpoint);
            } else if !quorum_opts.is_hedge_slice {
              on_err(meta.endpoint);
            }
            if ok_cnt < opts.quorum
              && launch_next(&mut next_cand, &mut futs, &mut metas, &mut active_cnt)
            {
              launched = true;
              if next_cand >= candidates.len() {
                hedge_sleep.as_mut().set(None);
              }
            }
          }
          DriveOut::Err => {
            if elapsed >= opts.slow_threshold {
              on_slow(meta.endpoint);
            } else {
              on_err(meta.endpoint);
            }
            if ok_cnt < opts.quorum
              && launch_next(&mut next_cand, &mut futs, &mut metas, &mut active_cnt)
            {
              launched = true;
              if next_cand >= candidates.len() {
                hedge_sleep.as_mut().set(None);
              }
            }
          }
        }
      }

      if ok_cnt >= opts.quorum {
        let now = ClockMark::now();
        for (i, slot) in metas.iter_mut().enumerate() {
          if let Some(meta) = slot.take() {
            futs[i] = None;
            if meta.started.elapsed(now) >= opts.slow_threshold {
              on_slow(meta.endpoint);
            }
          }
        }
        return Poll::Ready(());
      }

      if active_cnt == 0 && next_cand >= candidates.len() {
        return Poll::Ready(());
      }

      if let Some(hs) = hedge_sleep.as_mut().as_pin_mut()
        && hs.poll(cx).is_ready()
      {
        hedge_sleep.as_mut().set(None);
        let missing = opts.quorum.saturating_sub(ok_cnt).max(1);
        let mut launched_now = 0_usize;
        while launched_now < missing
          && launch_next(&mut next_cand, &mut futs, &mut metas, &mut active_cnt)
        {
          launched = true;
          launched_now += 1;
        }
        if next_cand < candidates.len() {
          let stagger = (effective_hedge / 2).max(MIN_HEDGE_STAGGER);
          hedge_sleep.as_mut().set(Some(sleep(stagger)));
        }
      }

      if !launched {
        return Poll::Pending;
      }
    }
  })
  .await;

  results
}

pub(crate) fn merge_shard_slots(dst_li: &mut [Option<Vec<u8>>], src_li: &mut [Option<Vec<u8>>]) {
  for (dst, src) in dst_li.iter_mut().zip(src_li.iter_mut()) {
    if dst.is_none() {
      *dst = src.take();
    }
  }
}

pub(crate) fn find_valid_k_subset<T, E>(
  present: &[usize],
  quorum: usize,
  max_trials: usize,
  init_err: E,
  mut try_fn: impl FnMut(&[usize]) -> Result<T, E>,
) -> Result<(T, Vec<usize>), E> {
  let mut last_err = init_err;
  if present.len() < quorum {
    return Err(last_err);
  }
  let mut combo: Vec<usize> = (0..quorum).collect();
  let mut subset = vec![0_usize; quorum];
  for _ in 0..max_trials {
    for (dst, &pos) in subset.iter_mut().zip(&combo) {
      *dst = present[pos];
    }
    match try_fn(&subset) {
      Ok(val) => return Ok((val, subset)),
      Err(err) => last_err = err,
    }
    if !next_k_subset(&mut combo, present.len()) {
      break;
    }
  }
  Err(last_err)
}

pub(crate) const CONCURRENT_BATCH_MAX: usize = INLINE_SLOTS;
