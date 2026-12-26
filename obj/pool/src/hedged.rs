//! Single-core `!Send` per-drive read timeout and hedged quorum reconstruction helpers.

use core::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};
use std::time::Instant;

use anydb_spi_obj::{ObjErr, ObjMeta, ObjResult};
use hio_exec::{Sleep, sleep, timeout, try_now_ns};

const INLINE_SLOTS: usize = 16;

#[derive(Clone, Copy)]
pub(crate) struct ClockMark {
  wheel_ns: Option<u64>,
  inst: Instant,
}

impl ClockMark {
  #[inline]
  pub(crate) fn now() -> Self {
    Self {
      wheel_ns: try_now_ns().ok(),
      inst: Instant::now(),
    }
  }

  #[inline]
  pub(crate) fn elapsed(self, later: Self) -> Duration {
    if let (Some(start), Some(end)) = (self.wheel_ns, later.wheel_ns) {
      Duration::from_nanos(end.saturating_sub(start))
    } else {
      later.inst.saturating_duration_since(self.inst)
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

macro_rules! pin_inline_16 {
  ($name:ident) => {
    let mut s0 = pin!(None);
    let mut s1 = pin!(None);
    let mut s2 = pin!(None);
    let mut s3 = pin!(None);
    let mut s4 = pin!(None);
    let mut s5 = pin!(None);
    let mut s6 = pin!(None);
    let mut s7 = pin!(None);
    let mut s8 = pin!(None);
    let mut s9 = pin!(None);
    let mut s10 = pin!(None);
    let mut s11 = pin!(None);
    let mut s12 = pin!(None);
    let mut s13 = pin!(None);
    let mut s14 = pin!(None);
    let mut s15 = pin!(None);
    let mut $name: [Pin<&mut Option<_>>; INLINE_SLOTS] = [
      s0.as_mut(),
      s1.as_mut(),
      s2.as_mut(),
      s3.as_mut(),
      s4.as_mut(),
      s5.as_mut(),
      s6.as_mut(),
      s7.as_mut(),
      s8.as_mut(),
      s9.as_mut(),
      s10.as_mut(),
      s11.as_mut(),
      s12.as_mut(),
      s13.as_mut(),
      s14.as_mut(),
      s15.as_mut(),
    ];
  };
}

type OverflowFutList<F> = Vec<Pin<Box<Option<F>>>>;

fn find_free_slot<'a, F>(
  inline: &[Option<SlotMeta<'a>>; INLINE_SLOTS],
  overflow_meta: &[Option<SlotMeta<'a>>],
  overflow_fut: &mut OverflowFutList<F>,
) -> usize {
  for (i, slot) in inline.iter().enumerate() {
    if slot.is_none() {
      return i;
    }
  }
  for (i, slot) in overflow_meta.iter().enumerate() {
    if slot.is_none() {
      return INLINE_SLOTS + i;
    }
  }
  let idx = INLINE_SLOTS + overflow_fut.len();
  overflow_fut.push(Box::pin(None));
  idx
}

pub(crate) async fn read_quorum_hedged<'a, C, Fut>(
  opts: HedgeOpts,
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
  let mut results = vec![None; opts.total_slots];
  if opts.quorum == 0 || candidates.is_empty() {
    return results;
  }

  pin_inline_16!(inline_futs);
  let mut inline_meta: [Option<SlotMeta<'a>>; INLINE_SLOTS] = [None; INLINE_SLOTS];
  let extra_cap = candidates.len().saturating_sub(INLINE_SLOTS);
  let mut overflow_futs = Vec::with_capacity(extra_cap);
  let mut overflow_meta: Vec<Option<SlotMeta<'a>>> = vec![None; extra_cap];
  let mut active_cnt = 0_usize;
  let mut next_cand = 0_usize;

  let mut launch_next = |next_cand: &mut usize,
                         inline_futs: &mut [Pin<&mut Option<_>>; INLINE_SLOTS],
                         inline_meta: &mut [Option<SlotMeta<'a>>; INLINE_SLOTS],
                         overflow_futs: &mut OverflowFutList<_>,
                         overflow_meta: &mut Vec<Option<SlotMeta<'a>>>,
                         active_cnt: &mut usize|
   -> bool {
    let Some(cand) = candidates.get(*next_cand) else {
      return false;
    };
    *next_cand += 1;
    let slot_idx = find_free_slot(inline_meta, overflow_meta, overflow_futs);
    let meta = SlotMeta {
      shard_idx: cand.shard_idx,
      endpoint: cand.endpoint,
      started: ClockMark::now(),
    };
    let wrapped = run_drive_fut(opts.read_timeout, make_fut(cand.ctx, cand.shard_idx));
    if slot_idx < INLINE_SLOTS {
      inline_meta[slot_idx] = Some(meta);
      inline_futs[slot_idx].as_mut().set(Some(wrapped));
    } else {
      let ov = slot_idx - INLINE_SLOTS;
      if ov >= overflow_meta.len() {
        overflow_meta.resize(ov + 1, None);
      }
      overflow_meta[ov] = Some(meta);
      overflow_futs[ov].as_mut().set(Some(wrapped));
    }
    *active_cnt += 1;
    true
  };

  let initial_n = opts.quorum.min(candidates.len());
  for _ in 0..initial_n {
    launch_next(
      &mut next_cand,
      &mut inline_futs,
      &mut inline_meta,
      &mut overflow_futs,
      &mut overflow_meta,
      &mut active_cnt,
    );
  }

  let timer_ready = try_now_ns().is_ok();
  let mut hedge_sleep = pin!(None::<Sleep>);
  if next_cand < candidates.len() && timer_ready {
    if opts.hedge_delay.is_zero() {
      while launch_next(
        &mut next_cand,
        &mut inline_futs,
        &mut inline_meta,
        &mut overflow_futs,
        &mut overflow_meta,
        &mut active_cnt,
      ) {}
    } else {
      hedge_sleep.as_mut().set(Some(sleep(opts.hedge_delay)));
    }
  }

  let mut ok_cnt = 0_usize;
  poll_fn(|cx| {
    loop {
      let mut launched = false;
      let total_slots = INLINE_SLOTS + overflow_futs.len();
      for slot_idx in 0..total_slots {
        let ready = if slot_idx < INLINE_SLOTS {
          match inline_futs[slot_idx].as_mut().as_pin_mut() {
            Some(fut) => match fut.poll(cx) {
              Poll::Ready(out) => {
                inline_futs[slot_idx].as_mut().set(None);
                Some((out, inline_meta[slot_idx].take()))
              }
              Poll::Pending => None,
            },
            None => None,
          }
        } else {
          let ov = slot_idx - INLINE_SLOTS;
          match overflow_futs[ov].as_mut().as_pin_mut() {
            Some(fut) => match fut.poll(cx) {
              Poll::Ready(out) => {
                overflow_futs[ov].as_mut().set(None);
                Some((out, overflow_meta[ov].take()))
              }
              Poll::Pending => None,
            },
            None => None,
          }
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
            } else {
              on_err(meta.endpoint);
            }
            if ok_cnt < opts.quorum
              && launch_next(
                &mut next_cand,
                &mut inline_futs,
                &mut inline_meta,
                &mut overflow_futs,
                &mut overflow_meta,
                &mut active_cnt,
              )
            {
              launched = true;
            }
          }
          DriveOut::Err => {
            if elapsed >= opts.slow_threshold {
              on_slow(meta.endpoint);
            } else {
              on_err(meta.endpoint);
            }
            if ok_cnt < opts.quorum
              && launch_next(
                &mut next_cand,
                &mut inline_futs,
                &mut inline_meta,
                &mut overflow_futs,
                &mut overflow_meta,
                &mut active_cnt,
              )
            {
              launched = true;
            }
          }
        }
      }

      if ok_cnt >= opts.quorum {
        let now = ClockMark::now();
        for (i, slot) in inline_meta.iter_mut().enumerate() {
          if let Some(meta) = slot.take() {
            inline_futs[i].as_mut().set(None);
            if meta.started.elapsed(now) >= opts.slow_threshold {
              on_slow(meta.endpoint);
            }
          }
        }
        for (ov, slot) in overflow_meta.iter_mut().enumerate() {
          if let Some(meta) = slot.take() {
            overflow_futs[ov].as_mut().set(None);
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
        while launch_next(
          &mut next_cand,
          &mut inline_futs,
          &mut inline_meta,
          &mut overflow_futs,
          &mut overflow_meta,
          &mut active_cnt,
        ) {
          launched = true;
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

pub(crate) fn next_k_subset(idx_li: &mut [usize], n: usize) -> bool {
  let k = idx_li.len();
  for pos in (0..k).rev() {
    if idx_li[pos] < n - k + pos {
      idx_li[pos] += 1;
      for next in (pos + 1)..k {
        idx_li[next] = idx_li[next - 1] + 1;
      }
      return true;
    }
  }
  false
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

async fn poll_overflow_list<Fut, Out>(mut futs: OverflowFutList<Fut>) -> Vec<Out>
where
  Fut: Future<Output = Out>,
{
  let total = futs.len();
  if total == 0 {
    return Vec::new();
  }
  let mut active: Vec<bool> = vec![true; total];
  let mut results: Vec<Option<Out>> = (0..total).map(|_| None).collect();
  let mut remaining = total;

  poll_fn(|cx| {
    for idx in 0..total {
      if !active[idx] {
        continue;
      }
      if let Some(fut) = futs[idx].as_mut().as_pin_mut()
        && let Poll::Ready(out) = fut.poll(cx)
      {
        futs[idx].as_mut().set(None);
        active[idx] = false;
        results[idx] = Some(out);
        remaining -= 1;
      }
    }
    if remaining == 0 {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;

  results.into_iter().flatten().collect()
}

/// Drives all `futs` concurrently on the current single-threaded executor without `Arc`/`Mutex`,
/// keeping up to `INLINE_SLOTS` (16) futures inline on the stack before spilling to `Vec<Pin<Box<_>>>`.
pub(crate) async fn join_all_concurrent<Fut, Out>(futs: impl IntoIterator<Item = Fut>) -> Vec<Out>
where
  Fut: Future<Output = Out>,
{
  pin_inline_16!(inline_futs);
  let mut inline_idx: [Option<usize>; INLINE_SLOTS] = [None; INLINE_SLOTS];
  let mut overflow_futs: OverflowFutList<Fut> = Vec::new();
  let mut overflow_idx: Vec<Option<usize>> = Vec::new();
  let mut total = 0_usize;

  for fut in futs {
    if total < INLINE_SLOTS {
      inline_idx[total] = Some(total);
      inline_futs[total].as_mut().set(Some(fut));
    } else {
      overflow_idx.push(Some(total));
      overflow_futs.push(Box::pin(Some(fut)));
    }
    total += 1;
  }

  if total == 0 {
    return Vec::new();
  }

  let mut results: Vec<Option<Out>> = (0..total).map(|_| None).collect();
  let mut remaining = total;

  poll_fn(|cx| {
    let slot_cnt = total.min(INLINE_SLOTS);
    for (slot_idx, orig_slot) in inline_idx.iter_mut().enumerate().take(slot_cnt) {
      let Some(orig_idx) = *orig_slot else {
        continue;
      };
      if let Some(fut) = inline_futs[slot_idx].as_mut().as_pin_mut()
        && let Poll::Ready(out) = fut.poll(cx)
      {
        inline_futs[slot_idx].as_mut().set(None);
        *orig_slot = None;
        results[orig_idx] = Some(out);
        remaining -= 1;
      }
    }
    for (ov_idx, orig_slot) in overflow_idx.iter_mut().enumerate() {
      let Some(orig_idx) = *orig_slot else {
        continue;
      };
      if let Some(fut) = overflow_futs[ov_idx].as_mut().as_pin_mut()
        && let Poll::Ready(out) = fut.poll(cx)
      {
        overflow_futs[ov_idx].as_mut().set(None);
        *orig_slot = None;
        results[orig_idx] = Some(out);
        remaining -= 1;
      }
    }
    if remaining == 0 {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;

  results.into_iter().flatten().collect()
}

/// Drives heavy composite futures (e.g., nested hedged chunk reads) concurrently via pinned heap
/// slots so stack usage stays O(1) per batch regardless of future size.
pub(crate) async fn join_boxed_concurrent<Fut, Out>(futs: impl IntoIterator<Item = Fut>) -> Vec<Out>
where
  Fut: Future<Output = Out>,
{
  let overflow_futs: OverflowFutList<Fut> = futs.into_iter().map(|f| Box::pin(Some(f))).collect();
  poll_overflow_list(overflow_futs).await
}

pub(crate) enum WriteQuorumOutcome {
  QuorumReached { complete: bool },
  Fatal(ObjErr),
  QuorumImpossible { succeeded: usize },
}

/// Concurrently executes shard writes, finishing after `tail_window` once `needed`
/// succeed (or immediately on fatal error / impossible quorum) without hanging on stalled drives.
pub(crate) async fn join_writes_quorum_with_tail<'a, Fut>(
  needed: usize,
  tail_window: Duration,
  jobs: impl IntoIterator<Item = (&'a str, Fut)>,
  mut on_ok: impl FnMut(&str, Duration),
  mut on_err: impl FnMut(&str),
  mut on_tail_timeout: impl FnMut(&str),
) -> WriteQuorumOutcome
where
  Fut: Future<Output = ObjResult<ObjMeta>>,
{
  if needed == 0 {
    return WriteQuorumOutcome::QuorumReached { complete: true };
  }

  pin_inline_16!(inline_futs);
  let mut inline_meta: [Option<SlotMeta<'a>>; INLINE_SLOTS] = [None; INLINE_SLOTS];
  let mut overflow_futs: OverflowFutList<Fut> = Vec::new();
  let mut overflow_meta: Vec<Option<SlotMeta<'a>>> = Vec::new();
  let mut total = 0_usize;

  for (shard_idx, (ep, fut)) in jobs.into_iter().enumerate() {
    let meta = SlotMeta {
      shard_idx,
      endpoint: ep,
      started: ClockMark::now(),
    };
    if total < INLINE_SLOTS {
      inline_meta[total] = Some(meta);
      inline_futs[total].as_mut().set(Some(fut));
    } else {
      overflow_meta.push(Some(meta));
      overflow_futs.push(Box::pin(Some(fut)));
    }
    total += 1;
  }

  if total == 0 {
    return WriteQuorumOutcome::QuorumImpossible { succeeded: 0 };
  }

  let timer_ready = try_now_ns().is_ok();
  let mut tail_sleep = pin!(None::<Sleep>);
  let mut remaining = total;
  let mut ok_cnt = 0_usize;
  let mut had_err = false;
  let inline_cnt = total.min(INLINE_SLOTS);

  poll_fn(|cx| {
    let now = ClockMark::now();
    for slot_idx in 0..inline_cnt {
      if inline_meta[slot_idx].is_none() {
        continue;
      }
      if let Some(fut) = inline_futs[slot_idx].as_mut().as_pin_mut()
        && let Poll::Ready(res) = fut.poll(cx)
      {
        inline_futs[slot_idx].as_mut().set(None);
        let meta = inline_meta[slot_idx].take();
        remaining -= 1;
        if let Some(m) = meta {
          match res {
            Ok(_) => {
              on_ok(m.endpoint, m.started.elapsed(now));
              ok_cnt += 1;
            }
            Err(err) => {
              had_err = true;
              on_err(m.endpoint);
              if matches!(
                err,
                ObjErr::Corrupt { .. } | ObjErr::StaleEpoch { .. } | ObjErr::VersionConflict { .. }
              ) {
                return Poll::Ready(WriteQuorumOutcome::Fatal(err));
              }
            }
          }
        }
      }
    }

    for ov_idx in 0..overflow_futs.len() {
      if overflow_meta[ov_idx].is_none() {
        continue;
      }
      if let Some(fut) = overflow_futs[ov_idx].as_mut().as_pin_mut()
        && let Poll::Ready(res) = fut.poll(cx)
      {
        overflow_futs[ov_idx].as_mut().set(None);
        let meta = overflow_meta[ov_idx].take();
        remaining -= 1;
        if let Some(m) = meta {
          match res {
            Ok(_) => {
              on_ok(m.endpoint, m.started.elapsed(now));
              ok_cnt += 1;
            }
            Err(err) => {
              had_err = true;
              on_err(m.endpoint);
              if matches!(
                err,
                ObjErr::Corrupt { .. } | ObjErr::StaleEpoch { .. } | ObjErr::VersionConflict { .. }
              ) {
                return Poll::Ready(WriteQuorumOutcome::Fatal(err));
              }
            }
          }
        }
      }
    }

    if remaining == 0 {
      return if ok_cnt >= needed {
        Poll::Ready(WriteQuorumOutcome::QuorumReached {
          complete: ok_cnt == total,
        })
      } else {
        Poll::Ready(WriteQuorumOutcome::QuorumImpossible { succeeded: ok_cnt })
      };
    }

    if had_err && ok_cnt + remaining < needed {
      for (i, slot) in inline_meta.iter_mut().enumerate().take(inline_cnt) {
        if slot.take().is_some() {
          inline_futs[i].as_mut().set(None);
        }
      }
      for (ov, slot) in overflow_meta.iter_mut().enumerate() {
        if slot.take().is_some() {
          overflow_futs[ov].as_mut().set(None);
        }
      }
      return Poll::Ready(WriteQuorumOutcome::QuorumImpossible { succeeded: ok_cnt });
    }

    if (ok_cnt >= needed || total < needed) && timer_ready {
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
        for (i, slot) in inline_meta.iter_mut().enumerate().take(inline_cnt) {
          if let Some(m) = slot.take() {
            inline_futs[i].as_mut().set(None);
            on_tail_timeout(m.endpoint);
          }
        }
        for (ov, slot) in overflow_meta.iter_mut().enumerate() {
          if let Some(m) = slot.take() {
            overflow_futs[ov].as_mut().set(None);
            on_tail_timeout(m.endpoint);
          }
        }
        return Poll::Ready(if ok_cnt >= needed {
          WriteQuorumOutcome::QuorumReached {
            complete: ok_cnt == total,
          }
        } else {
          WriteQuorumOutcome::QuorumImpossible { succeeded: ok_cnt }
        });
      }
    }

    Poll::Pending
  })
  .await
}
