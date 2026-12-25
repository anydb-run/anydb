//! Single-core concurrent quorum racing and per-key async FIFO serialization.

use std::{
  cell::RefCell,
  collections::BTreeMap,
  future::{Future, poll_fn},
  ops::ControlFlow,
  pin::{Pin, pin},
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_spi_obj::ObjErr;
use hio::time::{Sleep, sleep};
use ihash::HashMap;

pub(crate) const INLINE_QUORUM_SLOTS: usize = 8;

#[macro_export]
macro_rules! pin_inline_slots {
  ($name:ident) => {
    let mut s0 = pin!(None);
    let mut s1 = pin!(None);
    let mut s2 = pin!(None);
    let mut s3 = pin!(None);
    let mut s4 = pin!(None);
    let mut s5 = pin!(None);
    let mut s6 = pin!(None);
    let mut s7 = pin!(None);
    let mut $name: [Pin<&mut Option<_>>; $crate::quorum::INLINE_QUORUM_SLOTS] = [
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

/// Polls concrete homogeneous futures over `items` without per-replica `dyn` boxing.
///
/// Uses inline stack-pinned slots up to `INLINE_QUORUM_SLOTS` and exits early as soon
/// as `on_ready` returns `ControlFlow::Break`, dropping all remaining futures in place.
pub(crate) async fn race_slice<'a, I, Fut, T, Out>(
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
  let extra_cnt = total.saturating_sub(INLINE_QUORUM_SLOTS);
  let mut overflow: Vec<Pin<Box<Option<Fut>>>> = Vec::with_capacity(extra_cnt);

  for (idx, item) in items.iter().enumerate() {
    let fut = make_fut(idx, item);
    if idx < INLINE_QUORUM_SLOTS {
      inline[idx].as_mut().set(Some(fut));
    } else {
      overflow.push(Box::pin(Some(fut)));
    }
  }

  let mut active = total;
  poll_fn(|cx| {
    for idx in 0..total {
      let ready = if idx < INLINE_QUORUM_SLOTS {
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
        let ov = idx - INLINE_QUORUM_SLOTS;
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

pub(crate) enum RaceBudgetOutcome<Out> {
  Done(Out),
  Exhausted,
  TimedOut,
}

/// Polls concrete homogeneous futures over `items` up to `budget`, stopping on
/// `ControlFlow::Break`, completion of all items, or budget expiry.
pub(crate) async fn race_slice_budget<'a, I, Fut, T, Out>(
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
  let extra_cnt = total.saturating_sub(INLINE_QUORUM_SLOTS);
  let mut overflow: Vec<Pin<Box<Option<Fut>>>> = Vec::with_capacity(extra_cnt);

  for (idx, item) in items.iter().enumerate() {
    let fut = make_fut(idx, item);
    if idx < INLINE_QUORUM_SLOTS {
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
      let ready = if idx < INLINE_QUORUM_SLOTS {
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
        let ov = idx - INLINE_QUORUM_SLOTS;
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

#[derive(Default)]
struct KeyGateEntry {
  held: bool,
  next_ticket: u64,
  waiters: BTreeMap<u64, Option<Waker>>,
}

type KeyLockMap = HashMap<Box<str>, KeyGateEntry>;

/// Per-key `!Send` asynchronous FIFO gate serializing writers on the same handle.
#[derive(Clone, Default)]
pub(crate) struct KeyGate {
  map: Rc<RefCell<KeyLockMap>>,
}

struct KeyGateGuard {
  map: Rc<RefCell<KeyLockMap>>,
  key: Box<str>,
}

impl Drop for KeyGateGuard {
  fn drop(&mut self) {
    let wake = {
      let mut map = self.map.borrow_mut();
      let Some(entry) = map.get_mut(self.key.as_ref()) else {
        return;
      };
      entry.held = false;
      if let Some((_, w_opt)) = entry.waiters.iter_mut().next() {
        w_opt.take()
      } else {
        map.remove(self.key.as_ref());
        None
      }
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }
}

struct KeyWaitDrop {
  map: Rc<RefCell<KeyLockMap>>,
  key: Box<str>,
  ticket: Option<u64>,
}

impl Drop for KeyWaitDrop {
  fn drop(&mut self) {
    let Some(ticket) = self.ticket.take() else {
      return;
    };
    let wake = {
      let mut map = self.map.borrow_mut();
      let Some(entry) = map.get_mut(self.key.as_ref()) else {
        return;
      };
      entry.waiters.remove(&ticket);
      if !entry.held {
        if let Some((_, w_opt)) = entry.waiters.iter_mut().next() {
          w_opt.take()
        } else {
          map.remove(self.key.as_ref());
          None
        }
      } else {
        None
      }
    };
    if let Some(waker) = wake {
      waker.wake();
    }
  }
}

impl KeyGate {
  pub(crate) fn stats(&self) -> (usize, usize) {
    let map = self.map.borrow();
    let waiter_cnt: usize = map.values().map(|e| e.waiters.len()).sum();
    (map.len(), waiter_cnt)
  }

  pub(crate) async fn with_lock<R>(&self, key: &str, f: impl Future<Output = R>) -> R {
    let key_box: Box<str> = key.into();
    let mut wait_drop = KeyWaitDrop {
      map: Rc::clone(&self.map),
      key: key_box.clone(),
      ticket: None,
    };
    let _guard = poll_fn(|cx| {
      let mut map = wait_drop.map.borrow_mut();
      let entry = map.entry(key_box.clone()).or_default();
      match wait_drop.ticket {
        None => {
          if !entry.held && entry.waiters.is_empty() {
            entry.held = true;
            return Poll::Ready(KeyGateGuard {
              map: Rc::clone(&wait_drop.map),
              key: key_box.clone(),
            });
          }
          let ticket = entry.next_ticket;
          entry.next_ticket = ticket.saturating_add(1);
          entry.waiters.insert(ticket, Some(cx.waker().clone()));
          wait_drop.ticket = Some(ticket);
          Poll::Pending
        }
        Some(ticket) => {
          let is_head = entry
            .waiters
            .first_key_value()
            .is_some_and(|(&head, _)| head == ticket);
          if !entry.held && is_head {
            entry.waiters.remove(&ticket);
            entry.held = true;
            wait_drop.ticket = None;
            return Poll::Ready(KeyGateGuard {
              map: Rc::clone(&wait_drop.map),
              key: key_box.clone(),
            });
          }
          if let Some(slot) = entry.waiters.get_mut(&ticket) {
            let replace = slot.as_ref().is_none_or(|w| !w.will_wake(cx.waker()));
            if replace {
              *slot = Some(cx.waker().clone());
            }
          }
          Poll::Pending
        }
      }
    })
    .await;
    f.await
  }
}

/// Retains the highest `StaleEpoch` observed across quorum responses.
pub(crate) fn pick_higher_stale(current: Option<ObjErr>, incoming: ObjErr) -> Option<ObjErr> {
  match (current, incoming) {
    (
      Some(ObjErr::StaleEpoch {
        expected: cur_exp,
        actual: cur_act,
      }),
      ObjErr::StaleEpoch {
        expected: new_exp,
        actual: new_act,
      },
    ) => {
      if new_exp > cur_exp {
        Some(ObjErr::StaleEpoch {
          expected: new_exp,
          actual: new_act,
        })
      } else {
        Some(ObjErr::StaleEpoch {
          expected: cur_exp,
          actual: cur_act,
        })
      }
    }
    (Some(err @ ObjErr::StaleEpoch { .. }), _) => Some(err),
    (_, err) => Some(err),
  }
}
