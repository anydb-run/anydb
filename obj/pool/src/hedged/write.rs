//! Bounded-tail-window EC write quorum coordinator.

use core::{
  future::{Future, poll_fn},
  mem,
  pin::pin,
  task::Poll,
  time::Duration,
};

use anydb_spi_obj::{ObjErr, ObjMeta, ObjResult};
use hio_exec::{Sleep, sleep, try_now_ns};

use super::{BoxedSlotList, ClockMark, InFlightTailWrite, SlotMeta};

pub(crate) enum WriteQuorumOutcome<Fut> {
  Confirmed {
    confirmed_slots: Vec<usize>,
    sync_failed: bool,
    tail_writes: Vec<InFlightTailWrite<Fut>>,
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

/// Concurrently executes shard writes, returning immediately after `cfg.tail_window` once
/// `cfg.needed` + durability succeed and yielding any still-in-flight tail futures for
/// bounded async completion.
pub(crate) async fn join_writes_quorum_with_tail<'a, Fut>(
  cfg: WriteQuorumCfg,
  jobs: impl IntoIterator<Item = (usize, &'a str, Fut)>,
  mut is_durable: impl FnMut(&[usize]) -> bool,
  mut on_ok: impl FnMut(&str, Duration),
  mut on_err: impl FnMut(&str),
  mut on_tail_timeout: impl FnMut(&str),
) -> WriteQuorumOutcome<Fut>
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
      sync_failed: false,
      tail_writes: Vec::new(),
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
          sync_failed: had_err,
          tail_writes: Vec::new(),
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

    let quorum_met = ok_cnt >= needed && is_durable(&confirmed_slots);
    let effective_window = if quorum_met {
      Some(tail_window)
    } else if !initial_possible {
      if tail_window.is_zero() {
        Some(Duration::ZERO)
      } else {
        // Bound hung drives when quorum is impossible, while giving fast RPCs ample room under load.
        Some(tail_window.max(Duration::from_millis(150)))
      }
    } else {
      None
    };
    if let Some(window) = effective_window
      && (window.is_zero() || timer_ready)
    {
      let timed_out = if window.is_zero() {
        true
      } else {
        if tail_sleep.as_mut().as_pin_mut().is_none() {
          tail_sleep.as_mut().set(Some(sleep(window)));
        }
        tail_sleep
          .as_mut()
          .as_pin_mut()
          .is_some_and(|s| s.poll(cx).is_ready())
      };
      if timed_out {
        if ok_cnt >= needed && is_durable(&confirmed_slots) {
          let mut tail_writes = Vec::with_capacity(remaining);
          for (i, slot) in metas.iter_mut().enumerate() {
            if let Some(m) = slot.take()
              && let Some(fut) = futs[i].take()
            {
              tail_writes.push(InFlightTailWrite {
                endpoint: Box::from(m.endpoint),
                started: m.started,
                fut,
              });
            }
          }
          return Poll::Ready(WriteQuorumOutcome::Confirmed {
            confirmed_slots: mem::take(&mut confirmed_slots),
            sync_failed: had_err,
            tail_writes,
          });
        }
        let mut abandoned_inflight = false;
        for (i, slot) in metas.iter_mut().enumerate() {
          if let Some(m) = slot.take() {
            abandoned_inflight = true;
            futs[i] = None;
            on_tail_timeout(m.endpoint);
          }
        }
        return Poll::Ready(WriteQuorumOutcome::QuorumImpossible {
          succeeded: ok_cnt,
          confirmed_slots: mem::take(&mut confirmed_slots),
          abandoned_inflight,
        });
      }
    }

    Poll::Pending
  })
  .await
}
