use core::{
  future::Future,
  mem::take,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, rc::Rc};

use hio_cache::{BlockKey, BlockKind};

pub fn mk_key(obj_id: u64, block_off: u64, block_len: u32) -> BlockKey {
  BlockKey {
    shard_id: 1,
    obj_id,
    block_off,
    block_len,
    block_kind: BlockKind::Data,
  }
}

pub struct GateState {
  pub open: bool,
  pub wakers: Vec<Waker>,
}

impl GateState {
  pub fn new(open: bool) -> Rc<RefCell<Self>> {
    Rc::new(RefCell::new(Self {
      open,
      wakers: Vec::new(),
    }))
  }

  pub fn open_all(gate: &Rc<RefCell<Self>>) {
    let wakers = {
      let mut g = gate.borrow_mut();
      g.open = true;
      take(&mut g.wakers)
    };
    for w in wakers {
      w.wake();
    }
  }
}

pub struct GateWait {
  pub state: Rc<RefCell<GateState>>,
}

impl Future for GateWait {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut g = self.state.borrow_mut();
    if g.open {
      return Poll::Ready(());
    }
    g.wakers.push(cx.waker().clone());
    Poll::Pending
  }
}
