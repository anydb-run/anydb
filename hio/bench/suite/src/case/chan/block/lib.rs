//! Blocking channel flavour definitions and scene identifiers.

use std::sync::mpsc::{self, Receiver, Sender, SyncSender};

#[cfg(feature = "bench-chan")]
use crossfire::{MRx, MTx, Rx, Tx, mpmc as cf_mpmc, mpsc as cf_mpsc, spsc as cf_spsc};
#[cfg(feature = "bench-hiochan")]
use hio_chan::{
  MRx as QMRx, MTx as QMTx, Rx as QRx, Tx as QTx, mpmc as qmpmc, mpsc as qmpsc, spsc as qspsc,
};

#[cfg(feature = "bench-hiochan")]
use crate::lib_meta::META_HIO_CHAN_BLOCK;
#[cfg(feature = "bench-chan")]
use crate::lib_meta::{META_CROSSBEAM, META_CROSSFIRE_BLOCK, META_FLUME_BLOCK, META_KANAL_BLOCK};
use crate::{RowMeta, lib_meta::META_STD_CHAN};

/// Capacity stamp meaning an unbounded channel.
pub(super) const UNBOUNDED: usize = 0;
/// Capacity of the bounded gradient, mirroring the crossfire suite.
pub(super) const BOUND: usize = 100;
/// Bit offset of the worker index inside a stamped payload.
pub(super) const SEQ_SHIFT: u32 = 32;

/// Pair of producer and consumer channel endpoints.
pub(super) struct ChanPair<C: ChanLib + ?Sized, T: Send + 'static> {
  /// Producer endpoint.
  pub(super) tx: C::Tx<T>,
  /// Consumer endpoint.
  pub(super) rx: C::Rx<T>,
}

impl<C: ChanLib + ?Sized, T: Send + 'static> From<(C::Tx<T>, C::Rx<T>)> for ChanPair<C, T> {
  #[inline]
  fn from((tx, rx): (C::Tx<T>, C::Rx<T>)) -> Self {
    Self { tx, rx }
  }
}

/// Stamps one producer sequence number as `worker << SEQ_SHIFT | seq`.
#[inline]
pub(crate) fn stamp(worker: usize, seq: u64) -> u64 {
  (worker as u64) << SEQ_SHIFT | seq
}

/// Marker error meaning the queue drained while every producer is gone.
#[derive(Debug)]
pub(crate) struct RecvClosed;

/// Emits the shared `send`/`recv` bodies of one blocking flavour.
macro_rules! chan_ops {
  () => {
    #[inline]
    fn send<T: Send + 'static>(tx: &Self::Tx<T>, item: T) {
      tx.send(item).unwrap();
    }
    #[inline]
    fn recv<T: Send + 'static>(rx: &Self::Rx<T>) -> Result<T, RecvClosed> {
      rx.recv().map_err(|_| RecvClosed)
    }
  };
}

/// Emits the shared consumer-clone body of one multi-consumer flavour.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
macro_rules! mpmc_clone {
  () => {
    #[inline]
    fn rx_clone<T: Send + 'static>(rx: &Self::Rx<T>) -> Self::Rx<T> {
      rx.clone()
    }
  };
}

/// Blocking producer-consumer flavour abstraction shared by every scene.
pub(super) trait ChanLib {
  /// Implementation name stamped into the result row.
  const NAME: &'static str;
  /// Conditions of this flavour, stamped before each registered case.
  const META: RowMeta;
  /// Queue capacity this flavour builds, zero meaning unbounded.
  const BOUND: usize;
  /// Producer half, cloneable across threads when the topology demands it.
  type Tx<T: Send + 'static>;
  /// Consumer half.
  type Rx<T: Send + 'static>;

  /// Builds one pair of this flavour at its own capacity.
  fn pair<T: Send + 'static>() -> ChanPair<Self, T>;
  /// Enqueues one item, blocking when the bound is reached.
  fn send<T: Send + 'static>(tx: &Self::Tx<T>, item: T);
  /// Dequeues one item, blocking until it arrives or the channel closes.
  fn recv<T: Send + 'static>(rx: &Self::Rx<T>) -> Result<T, RecvClosed>;
}

/// Blocking flavour whose consumer half clones across consumer threads.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
pub(super) trait MpmcLib: ChanLib {
  /// Clones the consumer half for one more draining thread.
  fn rx_clone<T: Send + 'static>(rx: &Self::Rx<T>) -> Self::Rx<T>;
}

/// Scene id of the single-slot spsc row.
const SCENE_SPSC_ONE: &str = "chan/spsc_one";
/// Scene id of the bounded spsc row.
const SCENE_SPSC_BOUND: &str = "chan/spsc_b100";
/// Scene id of the unbounded spsc row.
const SCENE_SPSC_UNBOUNDED: &str = "chan/spsc_unbounded";
/// Scene ids of the bounded mpsc gradient, indexed by [`prod_idx`].
pub(super) const SCENE_MPSC_BOUND: [&str; 5] = [
  "chan/mpsc1_b100",
  "chan/mpsc2_b100",
  "chan/mpsc4_b100",
  "chan/mpsc8_b100",
  "chan/mpsc16_b100",
];
/// Scene ids of the unbounded mpsc gradient, indexed by [`prod_idx`].
pub(super) const SCENE_MPSC_UNBOUNDED: [&str; 5] = [
  "chan/mpsc1_unbounded",
  "chan/mpsc2_unbounded",
  "chan/mpsc4_unbounded",
  "chan/mpsc8_unbounded",
  "chan/mpsc16_unbounded",
];
/// Scene ids of the bounded mpmc gradient, indexed by [`fan_idx`].
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
pub(super) const SCENE_MPMC_BOUND: [&str; 4] = [
  "chan/mpmc2_b100",
  "chan/mpmc4_b100",
  "chan/mpmc8_b100",
  "chan/mpmc16_b100",
];
/// Scene ids of the unbounded mpmc gradient, indexed by [`fan_idx`].
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
pub(super) const SCENE_MPMC_UNBOUNDED: [&str; 4] = [
  "chan/mpmc2_unbounded",
  "chan/mpmc4_unbounded",
  "chan/mpmc8_unbounded",
  "chan/mpmc16_unbounded",
];

/// Index of a producer count inside the gradient table.
pub(super) const fn prod_idx(prod: usize) -> usize {
  match prod {
    1 => 0,
    2 => 1,
    4 => 2,
    8 => 3,
    _ => 4,
  }
}

/// Index of a fan-out count inside the mpmc table.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
pub(super) const fn fan_idx(fan: usize) -> usize {
  match fan {
    2 => 0,
    4 => 1,
    8 => 2,
    _ => 3,
  }
}

/// Scene id of one spsc capacity point.
pub(super) const fn spsc_scene(bound: usize) -> &'static str {
  match bound {
    UNBOUNDED => SCENE_SPSC_UNBOUNDED,
    1 => SCENE_SPSC_ONE,
    _ => SCENE_SPSC_BOUND,
  }
}

/// `std::sync::mpsc` unbounded flavour.
pub(super) struct StdU;

impl ChanLib for StdU {
  const META: RowMeta = META_STD_CHAN;
  const NAME: &'static str = "std";
  const BOUND: usize = UNBOUNDED;
  type Tx<T: Send + 'static> = Sender<T>;
  type Rx<T: Send + 'static> = Receiver<T>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    mpsc::channel().into()
  }
  #[inline]
  fn send<T: Send + 'static>(tx: &Self::Tx<T>, item: T) {
    // The consumer drains every item, so the channel cannot close early.
    tx.send(item).unwrap();
  }
  #[inline]
  fn recv<T: Send + 'static>(rx: &Self::Rx<T>) -> Result<T, RecvClosed> {
    rx.recv().map_err(|_| RecvClosed)
  }
}

/// `std::sync::mpsc` bounded rendezvous flavour.
pub(super) struct StdB<const CAP: usize>;

impl<const CAP: usize> ChanLib for StdB<CAP> {
  const META: RowMeta = META_STD_CHAN;
  const NAME: &'static str = "std";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = SyncSender<T>;
  type Rx<T: Send + 'static> = Receiver<T>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    mpsc::sync_channel(CAP).into()
  }
  chan_ops!();
}

/// `crossbeam-channel` flavour at capacity `CAP`, zero meaning unbounded.
#[cfg(feature = "bench-chan")]
pub(super) struct CrossbeamB<const CAP: usize>;

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> ChanLib for CrossbeamB<CAP> {
  const META: RowMeta = META_CROSSBEAM;
  const NAME: &'static str = "crossbeam";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = crossbeam_channel::Sender<T>;
  type Rx<T: Send + 'static> = crossbeam_channel::Receiver<T>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    if CAP == UNBOUNDED {
      crossbeam_channel::unbounded().into()
    } else {
      crossbeam_channel::bounded(CAP).into()
    }
  }
  chan_ops!();
}

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> MpmcLib for CrossbeamB<CAP> {
  mpmc_clone!();
}

/// `flume` flavour at capacity `CAP`, zero meaning unbounded.
#[cfg(feature = "bench-chan")]
pub(super) struct FlumeB<const CAP: usize>;

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> ChanLib for FlumeB<CAP> {
  const META: RowMeta = META_FLUME_BLOCK;
  const NAME: &'static str = "flume";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = flume::Sender<T>;
  type Rx<T: Send + 'static> = flume::Receiver<T>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    if CAP == UNBOUNDED {
      flume::unbounded().into()
    } else {
      flume::bounded(CAP).into()
    }
  }
  chan_ops!();
}

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> MpmcLib for FlumeB<CAP> {
  mpmc_clone!();
}

/// `kanal` flavour at capacity `CAP`, zero meaning unbounded.
#[cfg(feature = "bench-chan")]
pub(super) struct KanalB<const CAP: usize>;

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> ChanLib for KanalB<CAP> {
  const META: RowMeta = META_KANAL_BLOCK;
  const NAME: &'static str = "kanal";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = kanal::Sender<T>;
  type Rx<T: Send + 'static> = kanal::Receiver<T>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    if CAP == UNBOUNDED {
      kanal::unbounded().into()
    } else {
      kanal::bounded(CAP).into()
    }
  }
  chan_ops!();
}

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> MpmcLib for KanalB<CAP> {
  mpmc_clone!();
}

/// `crossfire` dedicated spsc unbounded flavour.
#[cfg(feature = "bench-chan")]
pub(super) struct CfSpscU;

#[cfg(feature = "bench-chan")]
impl ChanLib for CfSpscU {
  const META: RowMeta = META_CROSSFIRE_BLOCK;
  const NAME: &'static str = "crossfire";
  const BOUND: usize = UNBOUNDED;
  type Tx<T: Send + 'static> = Tx<cf_spsc::List<T>>;
  type Rx<T: Send + 'static> = Rx<cf_spsc::List<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    cf_spsc::unbounded_blocking().into()
  }
  chan_ops!();
}

/// `crossfire` dedicated spsc bounded flavour.
#[cfg(feature = "bench-chan")]
pub(super) struct CfSpscB<const CAP: usize>;

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> ChanLib for CfSpscB<CAP> {
  const META: RowMeta = META_CROSSFIRE_BLOCK;
  const NAME: &'static str = "crossfire";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = Tx<cf_spsc::Array<T>>;
  type Rx<T: Send + 'static> = Rx<cf_spsc::Array<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    cf_spsc::bounded_blocking(CAP).into()
  }
  chan_ops!();
}

/// `crossfire` mpsc unbounded flavour.
#[cfg(feature = "bench-chan")]
pub(super) struct CfMpscU;

#[cfg(feature = "bench-chan")]
impl ChanLib for CfMpscU {
  const META: RowMeta = META_CROSSFIRE_BLOCK;
  const NAME: &'static str = "crossfire";
  const BOUND: usize = UNBOUNDED;
  type Tx<T: Send + 'static> = MTx<cf_mpsc::List<T>>;
  type Rx<T: Send + 'static> = Rx<cf_mpsc::List<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    cf_mpsc::unbounded_blocking().into()
  }
  chan_ops!();
}

/// `crossfire` mpsc bounded flavour.
#[cfg(feature = "bench-chan")]
pub(super) struct CfMpscB<const CAP: usize>;

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> ChanLib for CfMpscB<CAP> {
  const META: RowMeta = META_CROSSFIRE_BLOCK;
  const NAME: &'static str = "crossfire";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = MTx<cf_mpsc::Array<T>>;
  type Rx<T: Send + 'static> = Rx<cf_mpsc::Array<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    cf_mpsc::bounded_blocking(CAP).into()
  }
  chan_ops!();
}

/// `crossfire` mpmc unbounded flavour.
#[cfg(feature = "bench-chan")]
pub(super) struct CfMpmcU;

#[cfg(feature = "bench-chan")]
impl ChanLib for CfMpmcU {
  const META: RowMeta = META_CROSSFIRE_BLOCK;
  const NAME: &'static str = "crossfire";
  const BOUND: usize = UNBOUNDED;
  type Tx<T: Send + 'static> = MTx<cf_mpmc::List<T>>;
  type Rx<T: Send + 'static> = MRx<cf_mpmc::List<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    cf_mpmc::unbounded_blocking().into()
  }
  chan_ops!();
}

#[cfg(feature = "bench-chan")]
impl MpmcLib for CfMpmcU {
  mpmc_clone!();
}

/// `crossfire` mpmc bounded flavour.
#[cfg(feature = "bench-chan")]
pub(super) struct CfMpmcB<const CAP: usize>;

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> ChanLib for CfMpmcB<CAP> {
  const META: RowMeta = META_CROSSFIRE_BLOCK;
  const NAME: &'static str = "crossfire";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = MTx<cf_mpmc::Array<T>>;
  type Rx<T: Send + 'static> = MRx<cf_mpmc::Array<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    cf_mpmc::bounded_blocking(CAP).into()
  }
  chan_ops!();
}

#[cfg(feature = "bench-chan")]
impl<const CAP: usize> MpmcLib for CfMpmcB<CAP> {
  mpmc_clone!();
}

/// `hio_chan` spsc unbounded segmented flavour.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioSpscU;

#[cfg(feature = "bench-hiochan")]
impl ChanLib for HioSpscU {
  const META: RowMeta = META_HIO_CHAN_BLOCK;
  const NAME: &'static str = "hio-chan";
  const BOUND: usize = UNBOUNDED;
  type Tx<T: Send + 'static> = QTx<qspsc::Seg<T>>;
  type Rx<T: Send + 'static> = QRx<qspsc::Seg<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    qspsc::unbounded_block().into()
  }
  chan_ops!();
}

/// `hio_chan` spsc bounded ring flavour.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioSpscB<const CAP: usize>;

#[cfg(feature = "bench-hiochan")]
impl<const CAP: usize> ChanLib for HioSpscB<CAP> {
  const META: RowMeta = META_HIO_CHAN_BLOCK;
  const NAME: &'static str = "hio-chan";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = QTx<qspsc::Ring<T>>;
  type Rx<T: Send + 'static> = QRx<qspsc::Ring<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    qspsc::bounded_block(CAP).into()
  }
  chan_ops!();
}

/// `hio_chan` dedicated one-slot handoff flavour.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioSpscOne;

#[cfg(feature = "bench-hiochan")]
impl ChanLib for HioSpscOne {
  const META: RowMeta = META_HIO_CHAN_BLOCK;
  const NAME: &'static str = "hio-chan";
  const BOUND: usize = 1;
  type Tx<T: Send + 'static> = QTx<qspsc::One<T>>;
  type Rx<T: Send + 'static> = QRx<qspsc::One<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    qspsc::one_block().into()
  }
  chan_ops!();
}

/// `hio_chan` mpsc unbounded segmented flavour.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioMpscU;

#[cfg(feature = "bench-hiochan")]
impl ChanLib for HioMpscU {
  const META: RowMeta = META_HIO_CHAN_BLOCK;
  const NAME: &'static str = "hio-chan";
  const BOUND: usize = UNBOUNDED;
  type Tx<T: Send + 'static> = QMTx<qmpsc::Seg<T>>;
  type Rx<T: Send + 'static> = QRx<qmpsc::Seg<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    qmpsc::unbounded_block().into()
  }
  chan_ops!();
}

/// `hio_chan` mpsc bounded ring flavour.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioMpscB<const CAP: usize>;

#[cfg(feature = "bench-hiochan")]
impl<const CAP: usize> ChanLib for HioMpscB<CAP> {
  const META: RowMeta = META_HIO_CHAN_BLOCK;
  const NAME: &'static str = "hio-chan";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = QMTx<qmpsc::Ring<T>>;
  type Rx<T: Send + 'static> = QRx<qmpsc::Ring<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    qmpsc::bounded_block(CAP).into()
  }
  chan_ops!();
}

/// `hio_chan` mpmc unbounded segmented flavour.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioMpmcU;

#[cfg(feature = "bench-hiochan")]
impl ChanLib for HioMpmcU {
  const META: RowMeta = META_HIO_CHAN_BLOCK;
  const NAME: &'static str = "hio-chan";
  const BOUND: usize = UNBOUNDED;
  type Tx<T: Send + 'static> = QMTx<qmpmc::Seg<T>>;
  type Rx<T: Send + 'static> = QMRx<qmpmc::Seg<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    qmpmc::unbounded_block().into()
  }
  chan_ops!();
}

#[cfg(feature = "bench-hiochan")]
impl MpmcLib for HioMpmcU {
  mpmc_clone!();
}

/// `hio_chan` mpmc bounded ring flavour.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioMpmcB<const CAP: usize>;

#[cfg(feature = "bench-hiochan")]
impl<const CAP: usize> ChanLib for HioMpmcB<CAP> {
  const META: RowMeta = META_HIO_CHAN_BLOCK;
  const NAME: &'static str = "hio-chan";
  const BOUND: usize = CAP;
  type Tx<T: Send + 'static> = QMTx<qmpmc::Ring<T>>;
  type Rx<T: Send + 'static> = QMRx<qmpmc::Ring<T>>;
  fn pair<T: Send + 'static>() -> ChanPair<Self, T> {
    qmpmc::bounded_block(CAP).into()
  }
  chan_ops!();
}

#[cfg(feature = "bench-hiochan")]
impl<const CAP: usize> MpmcLib for HioMpmcB<CAP> {
  mpmc_clone!();
}
