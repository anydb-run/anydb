//! Unified client dialer for TCP, Happy Eyeballs and local sockets.
//!
//! The real dial logic lives in `hio_conn`: this module only maps the
//! PostgreSQL frame configuration onto the shared dialer and wraps the
//! resulting stream in a [`PgStream`].

use std::path::Path;

use hio_conn::{Endpoint, IoStream};

use crate::{
  PgStream, StreamCfg,
  error::{Error, Result},
  rt::{PlatDriver, try_current_net_core, try_current_resolver},
};

/// Collapses a shared connection-layer failure into this crate's error.
fn map_conn_err(err: hio_conn::Error) -> Error {
  Error::from(err)
}

/// Dials any supported destination and wraps it in a frame channel.
///
/// # Errors
///
/// Returns the resolution, connect or socket-option failure.
pub async fn dial(
  endpoint: Endpoint<'_>,
  cfg: StreamCfg,
) -> Result<PgStream<IoStream<PlatDriver>>> {
  let io = match endpoint {
    Endpoint::Tcp { host, port } => connect_tcp_io(host, port).await?,
    Endpoint::Uds(path) => connect_uds_io(path).await?,
  };
  let pool = try_current_net_core()?.shared_pool();
  Ok(PgStream::with_pool(io, cfg, pool))
}

/// Dials a host name or numeric address on the current core.
///
/// A name is resolved for both address families and the answers are raced with
/// a per-address stagger, so a broken family or a dead address costs a fraction
/// of a round trip.
///
/// # Errors
///
/// Returns the resolution, connect or socket-option failure.
pub async fn connect_tcp(
  host: &str,
  port: u16,
  cfg: StreamCfg,
) -> Result<PgStream<IoStream<PlatDriver>>> {
  let io = connect_tcp_io(host, port).await?;
  let pool = try_current_net_core()?.shared_pool();
  Ok(PgStream::with_pool(io, cfg, pool))
}

/// Dials a host name or numeric address into an unwrapped shared stream.
async fn connect_tcp_io(host: &str, port: u16) -> Result<IoStream<PlatDriver>> {
  let resolver = try_current_resolver()?;
  let core = try_current_net_core()?;
  hio_conn::connect_tcp(core, &resolver, host, port)
    .await
    .map_err(map_conn_err)
}

/// Dials a Unix domain socket on the current core.
///
/// # Errors
///
/// Returns the connect failure.
pub async fn connect_uds(
  path: impl AsRef<Path>,
  cfg: StreamCfg,
) -> Result<PgStream<IoStream<PlatDriver>>> {
  let io = connect_uds_io(path).await?;
  let pool = try_current_net_core()?.shared_pool();
  Ok(PgStream::with_pool(io, cfg, pool))
}

/// Dials a Unix domain socket into an unwrapped shared stream.
async fn connect_uds_io(path: impl AsRef<Path>) -> Result<IoStream<PlatDriver>> {
  let core = try_current_net_core()?;
  hio_conn::connect_uds(core, path)
    .await
    .map_err(map_conn_err)
}
