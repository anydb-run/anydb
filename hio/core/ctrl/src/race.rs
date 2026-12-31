//! Stack-inline homogeneous future racing shared by quorum and hedged I/O paths.

use core::{
  future::{Future, poll_fn},
  ops::ControlFlow,
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};

use hio_exec::{Sleep, sleep};

/// Number of inline stack slots pinned before falling back to boxed futures.
pub const INLINE_RACE_SLOTS: usize = 8;

/// Pins eight optional future slots on the caller stack.
#[macro_export]
macro_rules! pin_inline_slots {
  ($name:ident) => {
    let mut s0 = core::pin::pin!(None);
    let mut s1 = core::pin::pin!(None);
    let mut s2 = core::pin::pin!(None);
    let mut s3 = core::pin::pin!(None);
    let mut s4 = core::pin::pin!(None);
    let mut s5 = core::pin::pin!(None);
    let mut s6 = core::pin::pin!(None);
    let mut s7 = core::pin::pin!(None);
    let mut $name: [core::pin::Pin<&mut Option<_>>; $crate::INLINE_RACE_SLOTS] = [
      s0.as_mut(),
      s1.as_mut(),
      s2.as_mut(),
      s3.as_mut(),
      s4.as_mut(),
      s5.as_mut(),
      s6.as_mut(),
      s7.as_mut(),
    ];
  };
}

/// Polls concrete homogeneous futures over `items` without per-item `dyn` boxing.
///
/// Uses inline stack-pinned slots up to [`INLINE_RACE_SLOTS`] and exits early as soon
/// as `on_ready` returns `ControlFlow::Break`, dropping all remaining futures in place.
pub async fn race_slice<'a, I, Fut, T, Out>(
  items: &'a [I],
  mut make_fut: impl FnMut(usize, &'a I) -> Fut,
  mut on_ready: impl FnMut(usize, T) -> ControlFlow<Out>,
) -> Option<Out>
where
  Fut: Future<Output = T>,
{
  let total = items.len();
  if total == 0 {
    return None;
  }

  pin_inline_slots!(inline);
  let extra_cnt = total.saturating_sub(INLINE_RACE_SLOTS);
  let mut overflow: Vec<Pin<Box<Option<Fut>>>> = Vec::with_capacity(extra_cnt);

  for (idx, item) in items.iter().enumerate() {
    let fut = make_fut(idx, item);
    if idx < INLINE_RACE_SLOTS {
      inline[idx].as_mut().set(Some(fut));
    } else {
      overflow.push(Box::pin(Some(fut)));
    }
  }

  let mut active = total;
  poll_fn(|cx| {
    for idx in 0..total {
      let ready = if idx < INLINE_RACE_SLOTS {
        match inline[idx].as_mut().as_pin_mut() {
          Some(fut) => match fut.poll(cx) {
            Poll::Ready(val) => {
              inline[idx].as_mut().set(None);
              Some(val)
            }
            Poll::Pending => None,
          },
          None => None,
        }
      } else {
        let ov = idx - INLINE_RACE_SLOTS;
        match overflow[ov].as_mut().as_pin_mut() {
          Some(fut) => match fut.poll(cx) {
            Poll::Ready(val) => {
              overflow[ov].as_mut().set(None);
              Some(val)
            }
            Poll::Pending => None,
          },
          None => None,
        }
      };

      if let Some(val) = ready {
        active -= 1;
        if let ControlFlow::Break(out) = on_ready(idx, val) {
          for slot in &mut inline {
            slot.as_mut().set(None);
          }
          for slot in &mut overflow {
            slot.as_mut().set(None);
          }
          return Poll::Ready(Some(out));
        }
      }
    }

    if active == 0 {
      Poll::Ready(None)
    } else {
      Poll::Pending
    }
  })
  .await
}

/// Result of [`race_slice_budget`].
pub enum RaceBudgetOutcome<Out> {
  /// An item triggered `ControlFlow::Break`.
  Done(Out),
  /// Every item completed without a break.
  Exhausted,
  /// The budget elapsed before completion.
  TimedOut,
}

/// Polls concrete homogeneous futures over `items` up to `budget`, stopping on
/// `ControlFlow::Break`, completion of all items, or budget expiry.
pub async fn race_slice_budget<'a, I, Fut, T, Out>(
  items: &'a [I],
  budget: Duration,
  mut make_fut: impl FnMut(usize, &'a I) -> Fut,
  mut on_ready: impl FnMut(usize, T) -> ControlFlow<Out>,
) -> RaceBudgetOutcome<Out>
where
  Fut: Future<Output = T>,
{
  let total = items.len();
  if total == 0 {
    return RaceBudgetOutcome::Exhausted;
  }

  pin_inline_slots!(inline);
  let extra_cnt = total.saturating_sub(INLINE_RACE_SLOTS);
  let mut overflow: Vec<Pin<Box<Option<Fut>>>> = Vec::with_capacity(extra_cnt);

  for (idx, item) in items.iter().enumerate() {
    let fut = make_fut(idx, item);
    if idx < INLINE_RACE_SLOTS {
      inline[idx].as_mut().set(Some(fut));
    } else {
      overflow.push(Box::pin(Some(fut)));
    }
  }

  let mut budget_sleep = pin!(if budget.is_zero() {
    None::<Sleep>
  } else {
    Some(sleep(budget))
  });
  let mut active = total;

  poll_fn(|cx| {
    for idx in 0..total {
      let ready = if idx < INLINE_RACE_SLOTS {
        match inline[idx].as_mut().as_pin_mut() {
          Some(fut) => match fut.poll(cx) {
            Poll::Ready(val) => {
              inline[idx].as_mut().set(None);
              Some(val)
            }
            Poll::Pending => None,
          },
          None => None,
        }
      } else {
        let ov = idx - INLINE_RACE_SLOTS;
        match overflow[ov].as_mut().as_pin_mut() {
          Some(fut) => match fut.poll(cx) {
            Poll::Ready(val) => {
              overflow[ov].as_mut().set(None);
              Some(val)
            }
            Poll::Pending => None,
          },
          None => None,
        }
      };

      if let Some(val) = ready {
        active -= 1;
        if let ControlFlow::Break(out) = on_ready(idx, val) {
          for slot in &mut inline {
            slot.as_mut().set(None);
          }
          for slot in &mut overflow {
            slot.as_mut().set(None);
          }
          budget_sleep.as_mut().set(None);
          return Poll::Ready(RaceBudgetOutcome::Done(out));
        }
      }
    }

    if active == 0 {
      budget_sleep.as_mut().set(None);
      return Poll::Ready(RaceBudgetOutcome::Exhausted);
    }

    let timed_out = match budget_sleep.as_mut().as_pin_mut() {
      Some(timer) => timer.poll(cx).is_ready(),
      None => true,
    };
    if timed_out {
      for slot in &mut inline {
        slot.as_mut().set(None);
      }
      for slot in &mut overflow {
        slot.as_mut().set(None);
      }
      budget_sleep.as_mut().set(None);
      return Poll::Ready(RaceBudgetOutcome::TimedOut);
    }

    Poll::Pending
  })
  .await
}
