//! `rt` channel matrix: the `hio_chan` async endpoints on `hio_exec` against
//! the tokio current-thread runtime and the async channel libraries.
//!
//! One adapter trait describes a channel flavour and each scenario body is
//! written once, so producer and consumer topology, message count, capacity
//! and checksum are identical across implementations. The six scenes keep
//! their own row ids; the blocking matrix in `block.rs` is untouched.

#[cfg(feature = "bench-tokio")]
use std::future::poll_fn;
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
use std::pin::pin;
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
use std::rc::Rc;
use std::{cell::RefCell, hint::black_box, marker::PhantomData};
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
use std::{pin::Pin, task::Poll};

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
use crossfire::{
  AsyncRx as CfAsyncRx, AsyncTx as CfAsyncTx, MAsyncTx as CfMAsyncTx, mpsc as cf_mpsc_rt,
  spsc as cf_spsc_rt,
};
#[cfg(feature = "bench-hiochan")]
use hio_chan::{
  AsyncRx as HioAsyncRx, AsyncTx as HioAsyncTx, LocalRx, LocalTx, MAsyncRx as HioMAsyncRx,
  MAsyncTx as HioMAsyncTx, Multiplex as HioMultiplex, Select, SelectMode, TrySendErr, TypedSelect,
  mpmc as hio_mpmc, mpsc as hio_mpsc, oneshot as hio_oneshot, spsc as hio_spsc,
};
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
use kanal::{
  AsyncReceiver as KanalRx, AsyncSender as KanalTx, bounded_async as kanal_bounded_async,
};

use super::block::{stamp, stamped_sum};
#[cfg(feature = "bench-hiochan")]
use crate::lib_meta::META_HIO_CHAN;
#[cfg(feature = "bench-tokio")]
use crate::lib_meta::META_TOKIO_CHAN;
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
use crate::lib_meta::{META_ASYNC_CHANNEL_RT, META_CROSSFIRE_CHAN, META_KANAL_RT};
#[cfg(feature = "bench-hiochan")]
use crate::rt::hio_rt::HioCore;
#[cfg(feature = "bench-tokio")]
use crate::rt::tokio_rt::TokioCt;
use crate::{
  Registry, RowMeta,
  base::{Drive, SyncCase, Work},
};

/// Capacity of every async channel in the matrix.
const BOUND: usize = 100;
/// Capacity of the park-dense rows: one slot, so every message parks a side.
const PARK_BOUND: usize = 1;
/// Channels a select or multiplex scene fans in.
const CH_CNT: usize = 4;
/// Scene ids of the `rt` matrix.
const SCENE_SPSC: &str = "chan/rt_spsc_b100";
const SCENE_MPSC: &str = "chan/rt_mpsc4_b100";
// Park-dense rows: capacity 1 makes the producer wait for space and the
// consumer wait for an item on every message, so both edges pay their park
// protocol instead of amortising it over a hundred queued items.
//
// `ASYNC_SC_MAX_BOUND` already picks the symmetric SC protocol at this bound,
// so the control rows force the *asymmetric* pair instead: a forced-SC twin
// here would run the identical protocol on both rows and price nothing.
const SCENE_SPSC_PARK: &str = "chan/rt_spsc_park";
const SCENE_MPSC_PARK: &str = "chan/rt_mpsc4_park";
const SCENE_SPSC_PARK_ASYM: &str = "chan/rt_spsc_park_asym";
const SCENE_MPSC_PARK_ASYM: &str = "chan/rt_mpsc4_park_asym";
// Throughput twins of the `_sc` rows: capacity 100 with both ends forced onto
// the symmetric SC protocol. They bound the other side of the capacity rule, so
// a bound raised past the crossover shows up as a throughput loss here.
const SCENE_SPSC_SC: &str = "chan/rt_spsc_b100_sc";
const SCENE_MPSC_SC: &str = "chan/rt_mpsc4_b100_sc";
const SCENE_MPMC: &str = "chan/rt_mpmc4_b100";
const SCENE_SELECT: &str = "chan/rt_select4_rr";
const SCENE_SELECT_TYPED: &str = "chan/rt_select4_typed_rr";
const SCENE_SPSC_LOCAL: &str = "chan/rt_spsc_local_b100";
const SCENE_MPSC_LOCAL: &str = "chan/rt_mpsc4_local_b100";
const SCENE_MULTIPLEX: &str = "chan/rt_multiplex4";
const SCENE_ONESHOT: &str = "chan/rt_oneshot";

/// Machine readable row parameters shared by every `rt` scene.
fn unit_li(bound: u64, producer: u64, consumer: u64) -> Vec<(&'static str, u64)> {
  vec![
    ("bound", bound),
    ("producer", producer),
    ("consumer", consumer),
  ]
}

/// Async channel flavour shared by every `rt` scene.
/// Sender and receiver pair returned by [`RtLib::pair`].
type RtPair<L, T> = (<L as RtLib>::Tx<T>, <L as RtLib>::Rx<T>);

pub(crate) trait RtLib {
  /// Implementation name stamped into the result row.
  const NAME: &'static str;
  /// Async producer half.
  type Tx<T: Send + 'static>;
  /// Async consumer half.
  type Rx<T: Send + 'static>;

  /// Builds one pair of this flavour at capacity `cap`.
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> RtPair<Self, T>;
  /// Enqueues one item, waiting for capacity when the bound is reached.
  async fn send<T: Send + Unpin + 'static>(tx: &mut Self::Tx<T>, item: T);
  /// Dequeues one item, returning `None` once every sender is gone.
  async fn recv<T: Send + Unpin + 'static>(rx: &mut Self::Rx<T>) -> Option<T>;
  /// Dequeues one item from a receiver the future owns, handing it back on
  /// completion so the caller can start the next receive.
  ///
  /// Exclusive endpoints cannot keep several borrows alive at once, so a
  /// fan-in poll loop owns each receiver inside its pending future instead.
  async fn recv_owned<T: Send + Unpin + 'static>(mut rx: Self::Rx<T>) -> (Option<T>, Self::Rx<T>) {
    let val = Self::recv(&mut rx).await;
    (val, rx)
  }
}

/// Flavour whose producer half clones across producer tasks.
pub(crate) trait RtLibMp: RtLib {
  /// Clones the producer half for one more producer task.
  fn tx_clone<T: Send + Unpin + 'static>(tx: &Self::Tx<T>) -> Self::Tx<T>;
}

/// Flavour whose consumer half clones across consumer tasks.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
pub(crate) trait RtLibMc: RtLib {
  /// Clones the consumer half for one more consumer task.
  fn rx_clone<T: Send + Unpin + 'static>(rx: &Self::Rx<T>) -> Self::Rx<T>;
}

/// Emits the shared async `send`/`recv` bodies of one flavour.
macro_rules! rt_ops {
  () => {
    #[inline(always)]
    async fn send<T: Send + Unpin + 'static>(tx: &mut Self::Tx<T>, item: T) {
      tx.send(item).await.unwrap();
    }
    #[inline(always)]
    async fn recv<T: Send + Unpin + 'static>(rx: &mut Self::Rx<T>) -> Option<T> {
      rx.recv().await.ok()
    }
  };
}

/// Emits the shared async bodies of a flavour whose futures need pinning.
macro_rules! rt_pin_ops {
  () => {
    #[inline(always)]
    async fn send<T: Send + Unpin + 'static>(tx: &mut Self::Tx<T>, item: T) {
      pin!(tx.send(item)).await.unwrap();
    }
    #[inline(always)]
    async fn recv<T: Send + Unpin + 'static>(rx: &mut Self::Rx<T>) -> Option<T> {
      pin!(rx.recv()).await.ok()
    }
  };
}

/// Emits the shared producer-clone body of one flavour.
macro_rules! rt_tx_clone {
  () => {
    #[inline]
    fn tx_clone<T: Send + Unpin + 'static>(tx: &Self::Tx<T>) -> Self::Tx<T> {
      tx.clone()
    }
  };
}

/// Emits the shared consumer-clone body of one flavour.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
macro_rules! rt_rx_clone {
  () => {
    #[inline]
    fn rx_clone<T: Send + Unpin + 'static>(rx: &Self::Rx<T>) -> Self::Rx<T> {
      rx.clone()
    }
  };
}

mod adapter;
mod case;
#[cfg(feature = "bench-hiochan")]
mod hio_case;
#[cfg(feature = "bench-tokio")]
mod tokio_case;

pub(crate) use adapter::*;
pub(crate) use case::*;
#[cfg(feature = "bench-hiochan")]
use hio_case::*;
#[cfg(feature = "bench-tokio")]
use tokio_case::*;

/// Registers the spsc and mpsc scenes of one flavour on one runtime.
#[cfg(feature = "bench-tokio")]
fn reg_pair<D, L>(reg: &mut Registry, mk: &impl Fn() -> D, meta: RowMeta)
where
  D: Drive + 'static,
  L: RtLib + RtLibMp + 'static,
  L::Tx<u64>: 'static,
  L::Rx<u64>: 'static,
{
  reg.set_meta(meta);
  reg.sync(SCENE_SPSC, Work::Msg, unit_li(BOUND as u64, 1, 1), || {
    SpscCase::<D, L> {
      rt: mk(),
      _marker: PhantomData,
    }
  });
  reg.sync(
    SCENE_MPSC,
    Work::Msg,
    unit_li(BOUND as u64, CH_CNT as u64, 1),
    || MpscCase::<D, L, CH_CNT> {
      rt: mk(),
      _marker: PhantomData,
    },
  );
}

/// Registers the park-dense spsc and mpsc scenes of one flavour.
///
/// Both run at [`PARK_BOUND`], so a full or empty ring parks the waiting edge
/// on every message. Rival libraries with a bounded async pair therefore sit
/// on the same rows as the hio asymmetric endpoints.
#[cfg(feature = "bench-tokio")]
fn reg_park<D, L>(reg: &mut Registry, mk: &impl Fn() -> D, meta: RowMeta)
where
  D: Drive + 'static,
  L: RtLib + RtLibMp + 'static,
  L::Tx<u64>: 'static,
  L::Rx<u64>: 'static,
{
  reg.set_meta(meta);
  reg.sync(
    SCENE_SPSC_PARK,
    Work::Msg,
    unit_li(PARK_BOUND as u64, 1, 1),
    || SpscCase::<D, L, PARK_BOUND> {
      rt: mk(),
      _marker: PhantomData,
    },
  );
  reg.sync(
    SCENE_MPSC_PARK,
    Work::Msg,
    unit_li(PARK_BOUND as u64, CH_CNT as u64, 1),
    || MpscCase::<D, L, CH_CNT, PARK_BOUND> {
      rt: mk(),
      _marker: PhantomData,
    },
  );
}

/// Registers the full six-scene matrix of a flavour with polled fan-in.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
fn reg_full<D, L>(reg: &mut Registry, mk: &impl Fn() -> D, meta: RowMeta)
where
  D: Drive + 'static,
  L: RtLib + RtLibMp + RtLibMc + 'static,
  L::Tx<u64>: 'static,
  L::Rx<u64>: 'static,
{
  reg_pair::<D, L>(reg, mk, meta);
  reg.sync(
    SCENE_MPMC,
    Work::Msg,
    unit_li(BOUND as u64, CH_CNT as u64, CH_CNT as u64),
    || MpmcCase::<D, L, CH_CNT, CH_CNT> {
      rt: mk(),
      _marker: PhantomData,
    },
  );
  reg.sync(
    SCENE_SELECT,
    Work::Msg,
    unit_li(BOUND as u64, CH_CNT as u64, 1),
    || FanInCase::<D, L> {
      rt: mk(),
      _marker: PhantomData,
    },
  );
  reg.sync(
    SCENE_MULTIPLEX,
    Work::Msg,
    unit_li(BOUND as u64, CH_CNT as u64, 1),
    || FanInCase::<D, L> {
      rt: mk(),
      _marker: PhantomData,
    },
  );
  reg.sync(
    SCENE_ONESHOT,
    Work::Msg,
    unit_li(1, 1, 1),
    || OneshotCase::<D, L> {
      rt: mk(),
      _marker: PhantomData,
    },
  );
}

/// Registers the `rt` matrix: `hio` on its own scheduler plus every competitor
/// the enabled features provide.
pub(crate) fn reg(reg: &mut Registry) {
  #[cfg(feature = "bench-hiochan")]
  {
    reg.set_meta(META_HIO_CHAN);
    reg.sync(SCENE_SPSC, Work::Msg, unit_li(BOUND as u64, 1, 1), || {
      SpscCase::<HioCore, HioSpsc> {
        rt: HioCore::new(),
        _marker: PhantomData,
      }
    });
    reg.sync(
      SCENE_MPSC,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || MpscCase::<HioCore, HioMpsc, CH_CNT> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    // Throughput twins at capacity 100 forced onto the symmetric SC protocol.
    // The plain rows let `async_sc_bounded` pick the asymmetric protocol, so a
    // pair of `b100` / `b100_sc` rows prices the protocol choice at both ends
    // of the capacity rule.
    reg.sync(
      SCENE_SPSC_SC,
      Work::Msg,
      unit_li(BOUND as u64, 1, 1),
      || SpscCase::<HioCore, HioSpscSc> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_MPSC_SC,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || MpscCase::<HioCore, HioMpscSc, CH_CNT> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    // Park-dense rows at capacity 1, where every message parks the waiting
    // edge. `bounded_async` already selects the symmetric SC protocol at this
    // bound, so the `_asym` twins force the asymmetric wake pair via
    // `build_sc(_, false, false)` and the report compares the two directly.
    reg.sync(
      SCENE_SPSC_PARK,
      Work::Msg,
      unit_li(PARK_BOUND as u64, 1, 1),
      || SpscCase::<HioCore, HioSpsc, PARK_BOUND> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_MPSC_PARK,
      Work::Msg,
      unit_li(PARK_BOUND as u64, CH_CNT as u64, 1),
      || MpscCase::<HioCore, HioMpsc, CH_CNT, PARK_BOUND> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_SPSC_PARK_ASYM,
      Work::Msg,
      unit_li(PARK_BOUND as u64, 1, 1),
      || SpscCase::<HioCore, HioSpscAsym, PARK_BOUND> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_MPSC_PARK_ASYM,
      Work::Msg,
      unit_li(PARK_BOUND as u64, CH_CNT as u64, 1),
      || MpscCase::<HioCore, HioMpscAsym, CH_CNT, PARK_BOUND> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_MPMC,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, CH_CNT as u64),
      || MpmcCase::<HioCore, HioMpmc, CH_CNT, CH_CNT> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_SELECT,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || HioSelectCase(HioCore::new()),
    );
    // Same load protocol as `SCENE_SELECT`, only the selector type differs.
    // No rival library has a type-pinned selector shell, so the row has no
    // competitor to compare against and the report leaves it out of the
    // speedup summary instead of inventing a peer.
    reg.sync(
      SCENE_SELECT_TYPED,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || HioTypedSelectCase(HioCore::new()),
    );
    // Local endpoints are `!Send`, so these rows only exist on the hio driver,
    // which spawns on the same thread. Their protocol is identical to the
    // default scenes, which makes each pair a same-load comparison; neither
    // has a rival row, so both stay out of the speedup summary as well.
    reg.sync(
      SCENE_SPSC_LOCAL,
      Work::Msg,
      unit_li(BOUND as u64, 1, 1),
      || SpscCase::<HioCore, HioSpscLocal> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_MPSC_LOCAL,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || MpscCase::<HioCore, HioMpscLocal, CH_CNT> {
        rt: HioCore::new(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_MULTIPLEX,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || HioMultiplexCase(HioCore::new()),
    );
    reg.sync(SCENE_ONESHOT, Work::Msg, unit_li(1, 1, 1), || {
      HioOneshotCase(HioCore::new())
    });
  }
  #[cfg(feature = "bench-tokio")]
  {
    reg_pair::<TokioCt, TokioChan>(reg, &TokioCt::real, META_TOKIO_CHAN);
    // `tokio::sync::mpsc` supports capacity 1, so it also covers the
    // park-dense rows on the same bounded pair adapter.
    reg_park::<TokioCt, TokioChan>(reg, &TokioCt::real, META_TOKIO_CHAN);
    // The tokio mpsc has no multiplex primitive either, so both fan-in scenes
    // merge four independent channels with one fair `select!`.
    reg.sync(
      SCENE_SELECT,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || TokioFanInCase(TokioCt::real()),
    );
    reg.sync(
      SCENE_MULTIPLEX,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || TokioFanInCase(TokioCt::real()),
    );
    reg.sync(SCENE_ONESHOT, Work::Msg, unit_li(1, 1, 1), || {
      TokioOneshotCase(TokioCt::real())
    });
    // The tokio mpsc receiver is unique, so the multi-consumer scene has no
    // faithful tokio implementation and is reported as not applicable.
    reg.set_meta(META_TOKIO_CHAN);
    reg.skip(
      SCENE_MPMC,
      "tokio",
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, CH_CNT as u64),
      "tokio mpsc receiver is not cloneable",
    );
  }
  #[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
  {
    // Neither library has a native 4-way async select, multiplex or oneshot,
    // so the meta feature records the fair polled emulation.
    reg_full::<TokioCt, AsyncChannelChan>(reg, &TokioCt::real, META_ASYNC_CHANNEL_RT);
    reg_park::<TokioCt, AsyncChannelChan>(reg, &TokioCt::real, META_ASYNC_CHANNEL_RT);
    reg_full::<TokioCt, KanalChan>(reg, &TokioCt::real, META_KANAL_RT);
    reg_park::<TokioCt, KanalChan>(reg, &TokioCt::real, META_KANAL_RT);
    // `crossfire` has a native spsc and mpsc async endpoint but no multi
    // consumer or select combinator in this matrix, so only the two pair
    // scenes are registered.
    reg.set_meta(META_CROSSFIRE_CHAN);
    reg.sync(SCENE_SPSC, Work::Msg, unit_li(BOUND as u64, 1, 1), || {
      SpscCase::<TokioCt, CfSpscChan> {
        rt: TokioCt::real(),
        _marker: PhantomData,
      }
    });
    reg.sync(
      SCENE_MPSC,
      Work::Msg,
      unit_li(BOUND as u64, CH_CNT as u64, 1),
      || MpscCase::<TokioCt, CfMpscChan, CH_CNT> {
        rt: TokioCt::real(),
        _marker: PhantomData,
      },
    );
    // `crossfire` has separate spsc / mpsc flavours, so the two park rows
    // reuse them directly instead of the shared `reg_park` helper.
    reg.sync(
      SCENE_SPSC_PARK,
      Work::Msg,
      unit_li(PARK_BOUND as u64, 1, 1),
      || SpscCase::<TokioCt, CfSpscChan, PARK_BOUND> {
        rt: TokioCt::real(),
        _marker: PhantomData,
      },
    );
    reg.sync(
      SCENE_MPSC_PARK,
      Work::Msg,
      unit_li(PARK_BOUND as u64, CH_CNT as u64, 1),
      || MpscCase::<TokioCt, CfMpscChan, CH_CNT, PARK_BOUND> {
        rt: TokioCt::real(),
        _marker: PhantomData,
      },
    );
  }
  reg.set_meta(RowMeta::default());
}
