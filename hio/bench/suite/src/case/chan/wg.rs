//! Wait group guard creation and teardown scenes: one batch allocates ten
//! thousand guards, drops them, and waits for the counter to settle. One
//! calibration round is one such batch, so `ns_med` is per 10k-guard round.

use std::hint::black_box;

#[cfg(feature = "bench-chan")]
use crossfire::waitgroup::{
  WaitGroup as CfWg, WaitGroupGuard as CfWgGuard, WaitGroupInline as CfWgInline,
};
#[cfg(feature = "bench-hiochan")]
use hio_chan::{InlineWaitGroup as HioInlineWg, WaitGroup as HioWg};

#[cfg(feature = "bench-chan")]
use crate::lib_meta::META_CROSSFIRE_BLOCK;
#[cfg(feature = "bench-hiochan")]
use crate::lib_meta::META_HIO_CHAN_BLOCK;
use crate::{
  Registry, RowMeta,
  base::{SyncCase, Work},
};

/// Guard count of one batch.
const GUARD_CNT: u64 = 10_000;
/// Scene id shared by the dynamic and inline wait group cases.
const SCENE: &str = "chan/wg10k";

/// `crossfire` dynamic wait group over cloneable guards.
#[cfg(feature = "bench-chan")]
struct CfWgCase {
  /// Reused guard slots so the batch only measures guard lifecycle.
  guard_li: Vec<CfWgGuardUnit>,
}

/// Type alias keeping the guard vector field readable.
#[cfg(feature = "bench-chan")]
type CfWgGuardUnit = CfWgGuard<()>;

#[cfg(feature = "bench-chan")]
impl SyncCase for CfWgCase {
  const NAME: &'static str = "crossfire";
  fn prep(&mut self) {
    self.guard_li = Vec::with_capacity(GUARD_CNT as usize);
  }
  fn run(&mut self, iter: u64) -> u64 {
    let mut round_cnt = 0_u64;
    for _ in 0..iter {
      let wg = CfWg::<()>::new((), 0);
      for _ in 0..GUARD_CNT {
        self.guard_li.push(wg.add_guard());
      }
      self.guard_li.clear();
      wg.wait();
      round_cnt += GUARD_CNT;
    }
    black_box(round_cnt);
    round_cnt
  }
}

/// `crossfire` inline wait group over manual add and done calls.
#[cfg(feature = "bench-chan")]
struct CfWgInlineCase;

#[cfg(feature = "bench-chan")]
impl SyncCase for CfWgInlineCase {
  const NAME: &'static str = "crossfire-inline";
  fn run(&mut self, iter: u64) -> u64 {
    let mut round_cnt = 0_u64;
    for _ in 0..iter {
      let wg = CfWgInline::<0>::new();
      wg.add_many(GUARD_CNT as usize);
      for _ in 0..GUARD_CNT {
        // SAFETY: the counter stays above zero for exactly GUARD_CNT calls.
        unsafe { wg.done() };
      }
      // SAFETY: this thread is the only waiter of the inline group.
      unsafe { wg.wait() };
      round_cnt += GUARD_CNT;
    }
    black_box(round_cnt);
    round_cnt
  }
}

/// `hio_chan` dynamic wait group over cloneable guards.
#[cfg(feature = "bench-hiochan")]
struct HioWgCase {
  /// Reused guard slots so the batch only measures guard lifecycle.
  guard_li: Vec<hio_chan::WaitGuard<()>>,
}

#[cfg(feature = "bench-hiochan")]
impl SyncCase for HioWgCase {
  const NAME: &'static str = "hio-chan";
  fn prep(&mut self) {
    self.guard_li = Vec::with_capacity(GUARD_CNT as usize);
  }
  fn run(&mut self, iter: u64) -> u64 {
    let mut round_cnt = 0_u64;
    for _ in 0..iter {
      let wg = HioWg::<()>::new();
      for _ in 0..GUARD_CNT {
        self.guard_li.push(wg.guard());
      }
      self.guard_li.clear();
      wg.wait();
      round_cnt += GUARD_CNT;
    }
    black_box(round_cnt);
    round_cnt
  }
}

/// `hio_chan` inline wait group over manual add and done calls.
#[cfg(feature = "bench-hiochan")]
struct HioWgInlineCase;

#[cfg(feature = "bench-hiochan")]
impl SyncCase for HioWgInlineCase {
  const NAME: &'static str = "hio-chan-inline";
  fn run(&mut self, iter: u64) -> u64 {
    let mut round_cnt = 0_u64;
    for _ in 0..iter {
      let wg = HioInlineWg::<0>::new();
      wg.add(GUARD_CNT as usize);
      for _ in 0..GUARD_CNT {
        wg.done();
      }
      wg.wait();
      round_cnt += GUARD_CNT;
    }
    black_box(round_cnt);
    round_cnt
  }
}

/// Registers the wait group scenes.
pub(crate) fn reg(reg: &mut Registry) {
  #[cfg(feature = "bench-chan")]
  {
    reg.set_meta(META_CROSSFIRE_BLOCK);
    reg.sync(SCENE, Work::Op, vec![("guard", GUARD_CNT)], || CfWgCase {
      guard_li: Vec::new(),
    });
    reg.sync(SCENE, Work::Op, vec![("guard", GUARD_CNT)], || {
      CfWgInlineCase
    });
  }
  #[cfg(feature = "bench-hiochan")]
  {
    reg.set_meta(META_HIO_CHAN_BLOCK);
    reg.sync(SCENE, Work::Op, vec![("guard", GUARD_CNT)], || HioWgCase {
      guard_li: Vec::new(),
    });
    reg.sync(SCENE, Work::Op, vec![("guard", GUARD_CNT)], || {
      HioWgInlineCase
    });
  }
  reg.set_meta(RowMeta::default());
}
