//! Single-core `!Send` per-drive read timeout and hedged quorum reconstruction helpers.

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  mem,
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};

use anydb_obj_common::next_k_subset;
use anydb_spi_obj::{ObjErr, ObjMeta, ObjResult};
use hio_exec::{Sleep, sleep, timeout, try_now_ns};

const INLINE_SLOTS: usize = 16;
const ADAPTIVE_WINDOW_LEN: usize = 64;
const MIN_ADAPTIVE_SAMPLES: usize = 8;
const MIN_ADAPTIVE_HEDGE: Duration = Duration::from_millis(8);
const ADAPTIVE_DEFAULT_CEIL: Duration = Duration::from_millis(25);
const MIN_HEDGE_STAGGER: Duration = Duration::from_millis(2);

/// Bounded per-core latency tracker computing a P95-derived adaptive hedge delay.
pub(crate) struct AdaptiveHedgeWindow {
  samples_ns: [u64; ADAPTIVE_WINDOW_LEN],
  cursor: usize,
  len: usize,
}

impl AdaptiveHedgeWindow {
  pub(crate) const fn new() -> Self {
    Self {
      samples_ns: [0; ADAPTIVE_WINDOW_LEN],
      cursor: 0,
      len: 0,
    }
  }

  pub(crate) fn record_ok(&mut self, elapsed: Duration) {
    let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    self.samples_ns[self.cursor] = ns;
    self.cursor = (self.cursor + 1) % ADAPTIVE_WINDOW_LEN;
    if self.len < ADAPTIVE_WINDOW_LEN {
      self.len += 1;
    }
  }

  pub(crate) fn p95_ns(&self) -> Option<u64> {
    if self.len < MIN_ADAPTIVE_SAMPLES {
      return None;
    }
    let mut scratch = self.samples_ns;
    let valid = &mut scratch[..self.len];
    let idx = (valid.len() * 95) / 100;
    let pos = idx.min(valid.len() - 1);
    let (_, val, _) = valid.select_nth_unstable(pos);
    Some(*val)
  }

  pub(crate) fn resolve_delay(&self, opts: HedgeOpts) -> Duration {
    if opts.hedge_delay.is_zero() {
      return Duration::ZERO;
    }
    let Some(p95_ns) = self.p95_ns() else {
      return opts.hedge_delay;
    };
    let target = Duration::from_nanos(p95_ns.saturating_mul(2));
    if opts.hedge_delay >= opts.slow_threshold {
      target.max(opts.slow_threshold).min(opts.hedge_delay)
    } else if opts.hedge_delay == ADAPTIVE_DEFAULT_CEIL {
      let floor = MIN_ADAPTIVE_HEDGE.min(opts.hedge_delay);
      target.max(floor).min(opts.hedge_delay)
    } else {
      opts.hedge_delay
    }
  }
}

thread_local! {
  static CORE_HEDGE_WINDOW: RefCell<AdaptiveHedgeWindow> = const { RefCell::new(AdaptiveHedgeWindow::new()) };
}

fn record_adaptive_sample(elapsed: Duration) {
  CORE_HEDGE_WINDOW.with(|win| win.borrow_mut().record_ok(elapsed));
}

fn resolve_adaptive_hedge(opts: HedgeOpts) -> Duration {
  CORE_HEDGE_WINDOW.with(|win| win.borrow().resolve_delay(opts))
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
struct SlotMeta<'a> {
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

type BoxedSlotList<F> = Vec<Option<Pin<Box<F>>>>;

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

  let effective_hedge = resolve_adaptive_hedge(opts);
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
            if timer_ready && !opts.hedge_delay.is_zero() {
              record_adaptive_sample(elapsed);
            }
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

pub(crate) enum WriteQuorumOutcome {
  Confirmed {
    confirmed_slots: Vec<usize>,
    complete: bool,
    abandoned_inflight: bool,
  },
  Fatal {
    err: ObjErr,
    abandoned_inflight: bool,
  },
  QuorumImpossible {
    succeeded: usize,
    confirmed_slots: Vec<usize>,
    abandoned_inflight: bool,
  },
}

#[derive(Clone, Copy)]
pub(crate) struct WriteQuorumCfg {
  pub(crate) needed: usize,
  pub(crate) tail_window: Duration,
}

/// Concurrently executes shard writes, finishing after `cfg.tail_window` once `cfg.needed`
/// succeed (or immediately on fatal error / impossible quorum) without hanging on stalled drives.
pub(crate) async fn join_writes_quorum_with_tail<'a, Fut>(
  cfg: WriteQuorumCfg,
  jobs: impl IntoIterator<Item = (usize, &'a str, Fut)>,
  mut is_durable: impl FnMut(&[usize]) -> bool,
  mut on_ok: impl FnMut(&str, Duration),
  mut on_err: impl FnMut(&str),
  mut on_tail_timeout: impl FnMut(&str),
) -> WriteQuorumOutcome
where
  Fut: Future<Output = ObjResult<ObjMeta>>,
{
  let WriteQuorumCfg {
    needed,
    tail_window,
  } = cfg;
  if needed == 0 {
    return WriteQuorumOutcome::Confirmed {
      confirmed_slots: Vec::new(),
      complete: true,
      abandoned_inflight: false,
    };
  }

  let mut futs: BoxedSlotList<Fut> = Vec::new();
  let mut metas: Vec<Option<SlotMeta<'a>>> = Vec::new();
  let mut total = 0_usize;
  let mut all_job_slots = Vec::new();

  for (shard_idx, ep, fut) in jobs {
    all_job_slots.push(shard_idx);
    metas.push(Some(SlotMeta {
      shard_idx,
      endpoint: ep,
      started: ClockMark::now(),
    }));
    futs.push(Some(Box::pin(fut)));
    total += 1;
  }

  if total == 0 {
    return WriteQuorumOutcome::QuorumImpossible {
      succeeded: 0,
      confirmed_slots: Vec::new(),
      abandoned_inflight: false,
    };
  }

  let initial_possible = total >= needed && is_durable(&all_job_slots);
  let timer_ready = try_now_ns().is_ok();
  let mut tail_sleep = pin!(None::<Sleep>);
  let mut remaining = total;
  let mut ok_cnt = 0_usize;
  let mut had_err = false;
  let mut confirmed_slots: Vec<usize> = Vec::with_capacity(total);

  poll_fn(|cx| {
    let now = ClockMark::now();
    for slot_idx in 0..futs.len() {
      if metas[slot_idx].is_none() {
        continue;
      }
      if let Some(fut) = futs[slot_idx].as_mut()
        && let Poll::Ready(res) = fut.as_mut().poll(cx)
      {
        futs[slot_idx] = None;
        let meta = metas[slot_idx].take();
        remaining -= 1;
        if let Some(m) = meta {
          match res {
            Ok(_) => {
              on_ok(m.endpoint, m.started.elapsed(now));
              ok_cnt += 1;
              confirmed_slots.push(m.shard_idx);
            }
            Err(err) => {
              had_err = true;
              on_err(m.endpoint);
              if matches!(
                err,
                ObjErr::Corrupt { .. } | ObjErr::StaleEpoch { .. } | ObjErr::VersionConflict { .. }
              ) {
                return Poll::Ready(WriteQuorumOutcome::Fatal {
                  err,
                  abandoned_inflight: remaining > 0,
                });
              }
            }
          }
        }
      }
    }

    if remaining == 0 {
      return if confirmed_slots.len() >= needed && is_durable(&confirmed_slots) {
        Poll::Ready(WriteQuorumOutcome::Confirmed {
          confirmed_slots: mem::take(&mut confirmed_slots),
          complete: ok_cnt == total,
          abandoned_inflight: false,
        })
      } else {
        Poll::Ready(WriteQuorumOutcome::QuorumImpossible {
          succeeded: ok_cnt,
          confirmed_slots: mem::take(&mut confirmed_slots),
          abandoned_inflight: false,
        })
      };
    }

    if had_err && remaining > 0 {
      let mut optimistic = confirmed_slots.clone();
      for meta in metas.iter().flatten() {
        optimistic.push(meta.shard_idx);
      }
      if ok_cnt + remaining < needed || !is_durable(&optimistic) {
        let abandoned_inflight = remaining > 0;
        for (i, slot) in metas.iter_mut().enumerate() {
          if slot.take().is_some() {
            futs[i] = None;
          }
        }
        return Poll::Ready(WriteQuorumOutcome::QuorumImpossible {
          succeeded: ok_cnt,
          confirmed_slots: mem::take(&mut confirmed_slots),
          abandoned_inflight,
        });
      }
    }

    if ((ok_cnt >= needed && is_durable(&confirmed_slots)) || !initial_possible) && timer_ready {
      let timed_out = if tail_window.is_zero() {
        true
      } else {
        if tail_sleep.as_mut().as_pin_mut().is_none() {
          tail_sleep.as_mut().set(Some(sleep(tail_window)));
        }
        tail_sleep
          .as_mut()
          .as_pin_mut()
          .is_some_and(|s| s.poll(cx).is_ready())
      };
      if timed_out {
        let mut abandoned_inflight = false;
        for (i, slot) in metas.iter_mut().enumerate() {
          if let Some(m) = slot.take() {
            abandoned_inflight = true;
            futs[i] = None;
            on_tail_timeout(m.endpoint);
          }
        }
        return Poll::Ready(if ok_cnt >= needed && is_durable(&confirmed_slots) {
          WriteQuorumOutcome::Confirmed {
            confirmed_slots: mem::take(&mut confirmed_slots),
            complete: ok_cnt == total,
            abandoned_inflight,
          }
        } else {
          WriteQuorumOutcome::QuorumImpossible {
            succeeded: ok_cnt,
            confirmed_slots: mem::take(&mut confirmed_slots),
            abandoned_inflight,
          }
        });
      }
    }

    Poll::Pending
  })
  .await
}
