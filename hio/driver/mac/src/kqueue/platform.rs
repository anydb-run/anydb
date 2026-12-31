//! Platform selection and configuration rewriting.

use std::rc::Rc;

use hio_trait::{DriverCfg, IoResult, Platform, PollMode, Topology};

use super::MacDriver;
use crate::{topo::MacTopo, wake::MacWake};

/// macOS backend selected by the runtime assembly.
pub struct MacPlatform;

impl Platform for MacPlatform {
  type Topo = MacTopo;
  type Wake = MacWake;
  type Driver = MacDriver;

  fn probe_topo() -> IoResult<MacTopo> {
    MacTopo::probe()
  }

  fn new_driver(cfg: &DriverCfg) -> IoResult<(Rc<MacDriver>, MacWake)> {
    MacDriver::new(cfg)
  }
}

/// Rewrites a requested configuration into the one `kqueue` can honour.
///
/// `kqueue` has no in-kernel submission-polling thread, no I/O polling queue and
/// no NAPI registration, so those requests fall back to interrupt waits. This
/// loop also never sets `SO_BUSY_POLL` on the sockets it adopts, so neither a
/// network poll flag nor its budget can be in force under the other modes.
pub(super) fn effective_cfg(cfg: &DriverCfg) -> DriverCfg {
  let mut eff = *cfg;
  if matches!(eff.poll_mode, PollMode::SqPoll { .. } | PollMode::IoPoll) {
    eff.poll_mode = PollMode::Interrupt;
  }
  eff.napi = false;
  eff.net_busy_poll_us = 0;
  eff
}
