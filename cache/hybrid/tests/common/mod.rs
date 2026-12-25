use core::{
  future::Future,
  mem::take,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, env, fs, path::PathBuf, process, rc::Rc};

use anydb_spi_cache::{BlockKey, BlockKind};
use anydb_spi_type::ShardId;

pub fn temp_dir(prefix: &str, tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("{prefix}-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

pub fn make_key(sst_id: u64, block_off: u64, block_len: u32) -> BlockKey {
  BlockKey {
    shard: ShardId::new(1),
    sst_id,
    block_off,
    block_len,
    kind: BlockKind::Data,
  }
}

pub struct GateState {
  pub open: bool,
  pub entered: bool,
  pub waker_li: Vec<Waker>,
}

impl GateState {
  pub fn new(open: bool) -> Rc<RefCell<Self>> {
    Rc::new(RefCell::new(Self {
      open,
      entered: false,
      waker_li: Vec::new(),
    }))
  }

  pub fn open_all(gate: &Rc<RefCell<Self>>) {
    let wakers = {
      let mut g = gate.borrow_mut();
      g.open = true;
      take(&mut g.waker_li)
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
    g.entered = true;
    if g.open {
      return Poll::Ready(());
    }
    g.waker_li.push(cx.waker().clone());
    Poll::Pending
  }
}
