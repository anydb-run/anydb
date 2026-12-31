//! Blocking channel gradient scenes across thread topologies.
//!
//! [`ChanLib`] abstracts one producer-consumer flavour: the capacity is part
//! of the implementation type because several libraries switch the endpoint
//! type between the unbounded and the bounded flavour. `hio_chan` plugs in
//! through the same trait, exactly like `crossfire`, `crossbeam`, `kanal`,
//! `flume` and the standard library do here.

mod lib;

use std::{hint::black_box, marker::PhantomData};

pub(crate) use lib::stamp;
use lib::{
  BOUND, ChanLib, ChanPair, SCENE_MPSC_BOUND, SCENE_MPSC_UNBOUNDED, SEQ_SHIFT, StdB, StdU,
  UNBOUNDED, prod_idx, spsc_scene,
};
#[cfg(feature = "bench-chan")]
use lib::{CfMpmcB, CfMpmcU, CfMpscB, CfMpscU, CfSpscB, CfSpscU, CrossbeamB, FlumeB, KanalB};
#[cfg(feature = "bench-hiochan")]
use lib::{HioMpmcB, HioMpmcU, HioMpscB, HioMpscU, HioSpscB, HioSpscOne, HioSpscU};
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
use lib::{MpmcLib, SCENE_MPMC_BOUND, SCENE_MPMC_UNBOUNDED, fan_idx};

use super::pool::{JobJoin, spawn};
use crate::{
  Registry,
  base::{SyncCase, Work},
};

/// Sum of the stamped payloads `producer << SEQ_SHIFT | seq` of one batch.
pub(crate) fn stamped_sum(producer_cnt: usize, share: u64) -> u64 {
  let seq_sum = share.wrapping_mul(share.saturating_sub(1)) / 2;
  (0..producer_cnt as u64)
    .map(|w| share.wrapping_mul(w << SEQ_SHIFT).wrapping_add(seq_sum))
    .fold(0, u64::wrapping_add)
}

/// Single producer, single consumer gradient.
struct SpscCase<C: ChanLib> {
  _marker: PhantomData<C>,
}

impl<C: ChanLib> SyncCase for SpscCase<C>
where
  C::Tx<u64>: Send + 'static,
{
  const NAME: &'static str = C::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    let ChanPair { tx, rx } = C::pair::<u64>();
    let producer = spawn(move || {
      for i in 0..iter {
        C::send(&tx, i);
      }
    });
    let mut checksum = 0_u64;
    for _ in 0..iter {
      checksum = checksum.wrapping_add(C::recv(&rx).unwrap());
    }
    producer.recv();
    // The single producer stamps plain sequence numbers, so the batch sum must
    // match the closed form every implementation shares.
    assert_eq!(checksum, stamped_sum(1, iter), "spsc checksum drift");
    black_box(checksum);
    iter
  }
}

/// Multi producer, single consumer gradient over cloneable producer halves.
struct MpscCase<C: ChanLib, const PROD: usize> {
  _marker: PhantomData<C>,
}

impl<C: ChanLib, const PROD: usize> SyncCase for MpscCase<C, PROD>
where
  C::Tx<u64>: Send + Clone + 'static,
{
  const NAME: &'static str = C::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    let ChanPair { tx, rx } = C::pair::<u64>();
    // A batch always moves at least one message per producer, so a tiny
    // calibration step cannot silently report zero throughput.
    let share = (iter / PROD as u64).max(1);
    let producer_li: Vec<JobJoin<()>> = (0..PROD)
      .map(|worker| {
        let tx = tx.clone();
        spawn(move || {
          for i in 0..share {
            C::send(&tx, stamp(worker, i));
          }
        })
      })
      .collect();
    let total = share * PROD as u64;
    let mut checksum = 0_u64;
    for _ in 0..total {
      checksum = checksum.wrapping_add(C::recv(&rx).unwrap());
    }
    for producer in producer_li {
      producer.recv();
    }
    assert_eq!(checksum, stamped_sum(PROD, share), "mpsc checksum drift");
    black_box(checksum);
    total
  }
}

/// Multi producer, multi consumer gradient with per-consumer drain loops.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
struct MpmcCase<C: MpmcLib, const PROD: usize, const CONS: usize> {
  _marker: PhantomData<C>,
}

#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
impl<C: MpmcLib, const PROD: usize, const CONS: usize> SyncCase for MpmcCase<C, PROD, CONS>
where
  C::Tx<u64>: Send + Clone + 'static,
  C::Rx<u64>: Send + 'static,
{
  const NAME: &'static str = C::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    let ChanPair { tx, rx } = C::pair::<u64>();
    // A batch always moves at least one message per producer, so a tiny
    // calibration step cannot silently report zero throughput.
    let share = (iter / PROD as u64).max(1);
    let producer_li: Vec<JobJoin<()>> = (0..PROD)
      .map(|worker| {
        let tx = tx.clone();
        spawn(move || {
          for i in 0..share {
            C::send(&tx, stamp(worker, i));
          }
        })
      })
      .collect();
    let total = share * PROD as u64;
    let consumer_li: Vec<JobJoin<u64>> = (0..CONS)
      .map(|_| {
        let rx = C::rx_clone(&rx);
        spawn(move || {
          let mut local = 0_u64;
          while let Ok(v) = C::recv(&rx) {
            local = local.wrapping_add(v);
          }
          local
        })
      })
      .collect();
    // Dropping the last producer half lets the consumers terminate.
    drop(tx);
    let checksum = consumer_li
      .into_iter()
      .map(JobJoin::recv)
      .fold(0_u64, |a, v| a.wrapping_add(v));
    for producer in producer_li {
      producer.recv();
    }
    assert_eq!(checksum, stamped_sum(PROD, share), "mpmc checksum drift");
    black_box(checksum);
    total
  }
}

/// Registers the spsc scenes of one flavour at its own capacity.
fn reg_spsc<C: ChanLib + 'static>(reg: &mut Registry)
where
  C::Tx<u64>: Send + 'static,
{
  reg.set_meta(C::META);
  let bound = C::BOUND as u64;
  reg.sync(
    spsc_scene(C::BOUND),
    Work::Msg,
    vec![("bound", bound), ("producer", 1)],
    || SpscCase::<C> {
      _marker: PhantomData,
    },
  );
}

/// Registers one mpsc gradient point of one flavour.
fn reg_mpsc<C: ChanLib + 'static, const PROD: usize>(reg: &mut Registry)
where
  C::Tx<u64>: Send + Clone + 'static,
{
  reg.set_meta(C::META);
  let scene = if C::BOUND == UNBOUNDED {
    SCENE_MPSC_UNBOUNDED[prod_idx(PROD)]
  } else {
    SCENE_MPSC_BOUND[prod_idx(PROD)]
  };
  reg.sync(
    scene,
    Work::Msg,
    vec![("bound", C::BOUND as u64), ("producer", PROD as u64)],
    || MpscCase::<C, PROD> {
      _marker: PhantomData,
    },
  );
}

/// Registers one mpmc gradient point of one flavour.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
fn reg_mpmc<C: MpmcLib + 'static, const PROD: usize, const CONS: usize>(reg: &mut Registry)
where
  C::Tx<u64>: Send + Clone + 'static,
  C::Rx<u64>: Send + 'static,
{
  reg.set_meta(C::META);
  let scene = if C::BOUND == UNBOUNDED {
    SCENE_MPMC_UNBOUNDED[fan_idx(PROD)]
  } else {
    SCENE_MPMC_BOUND[fan_idx(PROD)]
  };
  reg.sync(
    scene,
    Work::Msg,
    vec![
      ("bound", C::BOUND as u64),
      ("producer", PROD as u64),
      ("consumer", CONS as u64),
    ],
    || MpmcCase::<C, PROD, CONS> {
      _marker: PhantomData,
    },
  );
}

/// Instantiates one mpsc scene per producer count of the gradient.
macro_rules! reg_mpsc_grad {
  ($reg:expr, $lib:ty, [$($prod:expr),*]) => {
    $(reg_mpsc::<$lib, { $prod }>($reg);)*
  };
}

/// Instantiates one mpmc scene per fan-out of the gradient.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
macro_rules! reg_mpmc_grad {
  ($reg:expr, $lib:ty, [$($fan:expr),*]) => {
    $(reg_mpmc::<$lib, { $fan }, { $fan }>($reg);)*
  };
}

/// Registers every blocking channel scene of the matrix.
pub(crate) fn reg(reg: &mut Registry) {
  // Capacity 1: the dedicated one-slot designs against plain bounded(1).
  reg_spsc::<StdB<1>>(reg);
  #[cfg(feature = "bench-chan")]
  {
    reg_spsc::<CrossbeamB<1>>(reg);
    reg_spsc::<FlumeB<1>>(reg);
    reg_spsc::<KanalB<1>>(reg);
    reg_spsc::<CfSpscB<1>>(reg);
  }
  #[cfg(feature = "bench-hiochan")]
  reg_spsc::<HioSpscOne>(reg);

  // Bounded and unbounded spsc.
  reg_spsc::<StdB<BOUND>>(reg);
  reg_spsc::<StdU>(reg);
  #[cfg(feature = "bench-chan")]
  {
    reg_spsc::<CrossbeamB<BOUND>>(reg);
    reg_spsc::<CrossbeamB<UNBOUNDED>>(reg);
    reg_spsc::<FlumeB<BOUND>>(reg);
    reg_spsc::<FlumeB<UNBOUNDED>>(reg);
    reg_spsc::<KanalB<BOUND>>(reg);
    reg_spsc::<KanalB<UNBOUNDED>>(reg);
    reg_spsc::<CfSpscB<BOUND>>(reg);
    reg_spsc::<CfSpscU>(reg);
  }
  #[cfg(feature = "bench-hiochan")]
  {
    reg_spsc::<HioSpscB<BOUND>>(reg);
    reg_spsc::<HioSpscU>(reg);
  }

  // Mpsc gradient at both capacities.
  reg_mpsc_grad!(reg, StdB<BOUND>, [1, 2, 4, 8, 16]);
  reg_mpsc_grad!(reg, StdU, [1, 2, 4, 8, 16]);
  #[cfg(feature = "bench-chan")]
  {
    reg_mpsc_grad!(reg, CrossbeamB<BOUND>, [1, 2, 4, 8, 16]);
    reg_mpsc_grad!(reg, CrossbeamB<UNBOUNDED>, [1, 2, 4, 8, 16]);
    reg_mpsc_grad!(reg, FlumeB<BOUND>, [1, 2, 4, 8, 16]);
    reg_mpsc_grad!(reg, FlumeB<UNBOUNDED>, [1, 2, 4, 8, 16]);
    reg_mpsc_grad!(reg, KanalB<BOUND>, [1, 2, 4, 8, 16]);
    reg_mpsc_grad!(reg, KanalB<UNBOUNDED>, [1, 2, 4, 8, 16]);
    reg_mpsc_grad!(reg, CfMpscB<BOUND>, [1, 2, 4, 8, 16]);
    reg_mpsc_grad!(reg, CfMpscU, [1, 2, 4, 8, 16]);
  }
  #[cfg(feature = "bench-hiochan")]
  {
    reg_mpsc_grad!(reg, HioMpscB<BOUND>, [1, 2, 4, 8, 16]);
    reg_mpsc_grad!(reg, HioMpscU, [1, 2, 4, 8, 16]);
  }

  // Mpmc gradient: the standard library has no cloneable consumer half.
  #[cfg(feature = "bench-chan")]
  {
    reg_mpmc_grad!(reg, CrossbeamB<BOUND>, [2, 4, 8, 16]);
    reg_mpmc_grad!(reg, CrossbeamB<UNBOUNDED>, [2, 4, 8, 16]);
    reg_mpmc_grad!(reg, FlumeB<BOUND>, [2, 4, 8, 16]);
    reg_mpmc_grad!(reg, FlumeB<UNBOUNDED>, [2, 4, 8, 16]);
    reg_mpmc_grad!(reg, KanalB<BOUND>, [2, 4, 8, 16]);
    reg_mpmc_grad!(reg, KanalB<UNBOUNDED>, [2, 4, 8, 16]);
    reg_mpmc_grad!(reg, CfMpmcB<BOUND>, [2, 4, 8, 16]);
    reg_mpmc_grad!(reg, CfMpmcU, [2, 4, 8, 16]);
  }
  #[cfg(feature = "bench-hiochan")]
  {
    reg_mpmc_grad!(reg, HioMpmcB<BOUND>, [2, 4, 8, 16]);
    reg_mpmc_grad!(reg, HioMpmcU, [2, 4, 8, 16]);
  }
}
