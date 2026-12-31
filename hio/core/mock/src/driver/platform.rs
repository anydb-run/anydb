//! Platform assembly of the chaos backend.

use hio_trait::{DriverCfg, DriverPair, IoResult, Platform};

use super::*;
use crate::{topo::MockTopo, wake::MockWake};

/// Mock backend selected by the runtime assembly.
pub struct MockPlatform;

impl Platform for MockPlatform {
  type Topo = MockTopo;
  type Wake = MockWake;
  type Driver = MockDriver;

  fn probe_topo() -> IoResult<Self::Topo> {
    MockTopo::probe()
  }

  fn new_driver(cfg: &DriverCfg) -> IoResult<DriverPair<Self::Driver>> {
    MockDriver::new(cfg)
  }
}
