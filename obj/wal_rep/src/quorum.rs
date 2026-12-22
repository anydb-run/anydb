//! Single-core concurrent quorum racing and per-key async FIFO serialization.

use std::{
  cell::RefCell,
  collections::VecDeque,
  future::{Future, poll_fn},
  ops::ControlFlow,
  pin::Pin,
  rc::Rc,
  task::{Poll, Waker},
};

use anydb_spi_obj::ObjErr;
use ihash::HashMap;

/// Boxed single-core future without a `Send` bound.
pub(crate) type LocalFut<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;
/// List of optional concurrent single-core futures for [`race_until`].
pub(crate) type FutList<'a, T> = Vec<Option<LocalFut<'a, T>>>;

/// Polls all provided futures concurrently, returning early as soon as `on_ready` breaks.
///
/// Any still-pending slow-tail futures are dropped immediately on early exit.
pub(crate) async fn race_until<'a, T, Out, F>(
  mut futs: Vec<Option<LocalFut<'a, T>>>,
  mut on_ready: F,
) -> Option<Out>
where
  F: FnMut(usize, T) -> ControlFlow<Out>,
{
  let mut active = futs.iter().filter(|slot| slot.is_some()).count();
  if active == 0 {
    return None;
  }
  poll_fn(|cx| {
    for (idx, slot) in futs.iter_mut().enumerate() {
      let Some(fut) = slot.as_mut() else {
        continue;
      };
      if let Poll::Ready(val) = fut.as_mut().poll(cx) {
        *slot = None;
        active -= 1;
        if let ControlFlow::Break(out) = on_ready(idx, val) {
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

#[derive(Default)]
struct KeyLockEntry {
  held: bool,
  waiters: VecDeque<Rc<RefCell<Option<Waker>>>>,
}

type KeyLockMap = HashMap<Box<str>, KeyLockEntry>;

/// Per-key `!Send` asynchronous FIFO gate serializing writers on the same handle.
#[derive(Clone, Default)]
pub(crate) struct KeyGate {
  map: Rc<RefCell<KeyLockMap>>,
}

impl KeyGate {
  pub(crate) async fn lock(&self, key: &str) -> KeyGuard {
    let key_box: Box<str> = key.into();
    let waiter = {
      let mut map = self.map.borrow_mut();
      let entry = map.entry(key_box.clone()).or_default();
      if !entry.held {
        entry.held = true;
        return KeyGuard {
          gate: self.clone(),
          key: key_box,
        };
      }
      let w = Rc::new(RefCell::new(None));
      entry.waiters.push_back(Rc::clone(&w));
      w
    };

    poll_fn(|cx| {
      let mut map = self.map.borrow_mut();
      let Some(entry) = map.get_mut(key_box.as_ref()) else {
        return Poll::Ready(());
      };
      let is_head = entry
        .waiters
        .front()
        .is_some_and(|head| Rc::ptr_eq(head, &waiter));
      if !entry.held && is_head {
        entry.held = true;
        let _ = entry.waiters.pop_front();
        return Poll::Ready(());
      }
      *waiter.borrow_mut() = Some(cx.waker().clone());
      Poll::Pending
    })
    .await;

    KeyGuard {
      gate: self.clone(),
      key: key_box,
    }
  }
}

pub(crate) struct KeyGuard {
  gate: KeyGate,
  key: Box<str>,
}

impl Drop for KeyGuard {
  fn drop(&mut self) {
    let wake = {
      let mut map = self.gate.map.borrow_mut();
      let Some(entry) = map.get_mut(self.key.as_ref()) else {
        return;
      };
      entry.held = false;
      if let Some(next) = entry.waiters.front() {
        next.borrow_mut().take()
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
