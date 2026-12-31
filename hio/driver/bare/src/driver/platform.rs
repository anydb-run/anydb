//! Platform implementation over a default board hook.

use core::marker::PhantomData;

use hio_trait::{DriverCfg, DriverPair, IoResult, Platform, Topology};

use super::{core::BareDriver, topo::BareTopo, wake::BareWake};
use crate::hook::{BareNullHook, BarePlatHook};

/// `Platform` implementation over a [`BarePlatHook`] that is created on start.
///
/// A board whose hook needs runtime arguments constructs [`BareDriver`]
/// directly through [`BareDriver::new_on`] instead.
pub struct BarePlatform<H: BarePlatHook = BareNullHook> {
  _hook: PhantomData<fn() -> H>,
}

impl<H: BarePlatHook + Default> Platform for BarePlatform<H> {
  type Topo = BareTopo;
  type Wake = BareWake;
  type Driver = BareDriver;

  fn probe_topo() -> IoResult<Self::Topo> {
    BareTopo::probe()
  }

  fn new_driver(cfg: &DriverCfg) -> IoResult<DriverPair<Self::Driver>> {
    BareDriver::new(cfg, H::default())
  }
}
