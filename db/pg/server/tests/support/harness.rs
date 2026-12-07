//! Listener helpers and loopback single-connection serving.

use std::{io, net::Ipv4Addr};

use anydb_net::TlsMode;
use anydb_pg_net::{Incoming, Listener, NetCfg};
use anydb_pg_proto::TransactionStatus;
use anydb_pg_server::{CancelCfg, Server, ServerCfg};
use hio::{net::current_net_core, sync::AbortSource};

use super::{
  TENANT,
  auth::MockAuth,
  repl::{MockOpen, MockRepl},
  session::MockSession,
};

/// Builds the default unauthenticated-free server configuration.
pub fn cfg(idle_park: bool) -> ServerCfg {
  ServerCfg {
    tls_mode: TlsMode::Allow,
    default_tenant: Some(TENANT.into()),
    idle_park,
    ..ServerCfg::default()
  }
}

/// Binds one loopback listener with the prepared server configuration.
pub fn bind(cfg: &ServerCfg, cancel: Option<CancelCfg>) -> io::Result<Listener> {
  let net = NetCfg {
    cancel: cancel.as_ref().map(|cfg| cfg.hub.clone()),
    ..NetCfg::default()
  };
  Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    cfg.listener_cfg(net),
  )
  .map_err(|err| io::Error::other(err.to_string()))
}

/// Accepts one connection and serves it on the current core.
///
/// # Panics
///
/// Panics when the listener or session fails; tests use it where a failure is
/// already the assertion.
pub async fn serve_one(
  listener: &Listener,
  mut server: Server<MockSession, MockRepl, MockAuth>,
  sni: Option<&str>,
) {
  let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
    panic!("expected a startup connection");
  };
  let mut open = MockOpen;
  let abort = AbortSource::new();
  server
    .serve_conn(*conn, sni, &abort.token(), &mut open)
    .await
    .expect("serve connection");
}

/// Waits for the event loop to poll spawned tasks.
pub async fn pump() {
  for _ in 0..8 {
    hio::yield_now().await;
  }
}

/// Returns the transaction status expected by the mock.
pub fn proto_status(state: TransactionStatus) -> TransactionStatus {
  state
}
