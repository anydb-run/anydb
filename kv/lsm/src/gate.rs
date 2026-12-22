//! Per-core `!Send` FIFO async mutex with cancel-safe waiter cleanup.

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{collections::VecDeque, rc::Rc};

struct GateState {
  locked: bool,
  next_id: u64,
  waiters: VecDeque<(u64, Waker)>,
}

/// Single-threaded FIFO async gate protecting in-flight WAL and flush operations.
#[derive(Clone)]
pub(crate) struct AsyncGate {
  state: Rc<RefCell<GateState>>,
}

impl Default for AsyncGate {
  fn default() -> Self {
    Self::new()
  }
}

impl AsyncGate {
  pub(crate) fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(GateState {
        locked: false,
        next_id: 1,
        waiters: VecDeque::new(),
      })),
    }
  }

  pub(crate) fn acquire(&self) -> GateAcquire {
    GateAcquire {
      state: Rc::clone(&self.state),
      waiter_id: None,
      acquired: false,
    }
  }
}

pub(crate) struct GateAcquire {
  state: Rc<RefCell<GateState>>,
  waiter_id: Option<u64>,
  acquired: bool,
}

impl Future for GateAcquire {
  type Output = GatePermit;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let mut st = this.state.borrow_mut();

    let is_front = match this.waiter_id {
      None => st.waiters.is_empty(),
      Some(id) => st.waiters.front().is_some_and(|(fid, _)| *fid == id),
    };

    if !st.locked && is_front {
      if this.waiter_id.take().is_some() {
        let _ = st.waiters.pop_front();
      }
      st.locked = true;
      this.acquired = true;
      return Poll::Ready(GatePermit {
        state: Rc::clone(&this.state),
      });
    }

    match this.waiter_id {
      None => {
        let id = st.next_id;
        st.next_id = st.next_id.wrapping_add(1);
        this.waiter_id = Some(id);
        st.waiters.push_back((id, cx.waker().clone()));
      }
      Some(id) => {
        if let Some((_, waker)) = st.waiters.iter_mut().find(|(wid, _)| *wid == id) {
          if !waker.will_wake(cx.waker()) {
            waker.clone_from(cx.waker());
          }
        } else {
          st.waiters.push_back((id, cx.waker().clone()));
        }
      }
    }
    Poll::Pending
  }
}

impl Drop for GateAcquire {
  fn drop(&mut self) {
    if self.acquired {
      return;
    }
    let Some(id) = self.waiter_id.take() else {
      return;
    };
    let to_wake = {
      let mut st = self.state.borrow_mut();
      let was_front = st.waiters.front().is_some_and(|(fid, _)| *fid == id);
      st.waiters.retain(|(wid, _)| *wid != id);
      if was_front && !st.locked {
        st.waiters.front().map(|(_, w)| w.clone())
      } else {
        None
      }
    };
    if let Some(waker) = to_wake {
      waker.wake();
    }
  }
}

pub(crate) struct GatePermit {
  state: Rc<RefCell<GateState>>,
}

impl Drop for GatePermit {
  fn drop(&mut self) {
    let to_wake = {
      let mut st = self.state.borrow_mut();
      st.locked = false;
      st.waiters.front().map(|(_, w)| w.clone())
    };
    if let Some(waker) = to_wake {
      waker.wake();
    }
  }
}
