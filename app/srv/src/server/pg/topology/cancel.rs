//! Cancel-port allocation and routing plan for SQL worker cores.

use anydb_net::{CancelHub, CancelPort, PID_CORE_CNT};
use anydb_pg_server::CancelCfg;

use crate::error::{Error, Result};

/// Cancel port layout of one SQL worker core.
pub(in crate::server::pg) struct WorkerCancel {
  /// Plaintext listener inbox.
  pub(in crate::server::pg) plain: Option<CancelCfg>,
  /// Dedicated TLS listener inbox.
  pub(in crate::server::pg) tls: Option<CancelCfg>,
  /// Local socket inbox.
  pub(in crate::server::pg) uds: Option<CancelCfg>,
  /// Shared router installed on every listener of this core.
  pub(in crate::server::pg) hub: Option<CancelHub>,
}

/// Computes exact cancel inbox slots needed across the topology (`IF134`, UDS counted once).
#[must_use]
pub fn cancel_server_cnt(
  worker_cnt: usize,
  pg_enabled: bool,
  tls_enabled: bool,
  uds_enabled: bool,
) -> usize {
  if !pg_enabled {
    return 0;
  }
  worker_cnt * (1 + usize::from(tls_enabled)) + usize::from(uds_enabled)
}

/// Rejects a listener count the fixed core field of a wire pid cannot address.
pub fn check_cancel_core_cnt(server_cnt: usize) -> Result<()> {
  if server_cnt > PID_CORE_CNT {
    return Err(Error::Server(format!(
      "{server_cnt} listeners exceed the {PID_CORE_CNT} pid core field"
    )));
  }
  Ok(())
}

/// Cancel-inbox layout of the whole topology.
pub(in crate::server::pg) struct CancelPlan {
  /// Shared router installed on every PostgreSQL listener.
  pub(in crate::server::pg) hub: CancelHub,
  /// One inbox per listener instance, taken when its worker claims it.
  pub(in crate::server::pg) port_li: Vec<Option<CancelPort>>,
  /// Configured worker core count.
  pub(in crate::server::pg) worker_cnt: usize,
  /// Whether PostgreSQL listeners are enabled.
  pub(in crate::server::pg) pg_enabled: bool,
  /// Whether a dedicated TLS listener exists.
  pub(in crate::server::pg) tls_enabled: bool,
  /// Whether the first worker owns a local socket.
  pub(in crate::server::pg) uds_enabled: bool,
}

impl CancelPlan {
  /// Assigns non-overlapping cancel inboxes to one worker's listeners.
  pub(in crate::server::pg) fn for_worker(&mut self, local: usize) -> WorkerCancel {
    if !self.pg_enabled {
      return WorkerCancel {
        plain: None,
        tls: None,
        uds: None,
        hub: None,
      };
    }
    let hub = self.hub.clone();
    let mk = |port| CancelCfg {
      hub: hub.clone(),
      port: Some(port),
      core: 0,
    };
    let plain = self.take_port(local).map(|port| CancelCfg {
      core: local,
      ..mk(port)
    });
    let tls = self
      .tls_enabled
      .then(|| {
        let idx = self.worker_cnt + local;
        self.take_port(idx).map(|port| CancelCfg {
          core: idx,
          ..mk(port)
        })
      })
      .flatten();
    let uds = (self.uds_enabled && local == 0)
      .then(|| {
        let idx = self.worker_cnt * (1 + usize::from(self.tls_enabled));
        self.take_port(idx).map(|port| CancelCfg {
          core: idx,
          ..mk(port)
        })
      })
      .flatten();
    WorkerCancel {
      plain,
      tls,
      uds,
      hub: Some(hub),
    }
  }

  fn take_port(&mut self, idx: usize) -> Option<CancelPort> {
    self.port_li.get_mut(idx).and_then(Option::take)
  }
}
