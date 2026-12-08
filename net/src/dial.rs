//! Shared TCP and local-socket dialer for protocol clients.
//!
//! The dialer returns the protocol-neutral [`IoStream`] or a framed channel, so
//! every protocol client reuses one Happy-Eyeballs path, one `TCP_NODELAY`
//! policy and one local-socket path instead of carrying a private copy.

use std::path::Path;

use hio::{net::current_net_core, tcp::connect_host, uds::UnixStream};

use crate::{
  error::Result,
  framed::{FrameCfg, FrameCodec, FramedStream},
  stream::IoStream,
};

/// Destination of one client connection.
pub enum Endpoint<'a> {
  /// Host name or numeric address dialed with Happy Eyeballs v2.
  Tcp {
    /// Host name or numeric address.
    host: &'a str,
    /// Destination port.
    port: u16,
  },
  /// Unix domain socket path.
  Uds(&'a Path),
}

/// Dials any supported destination into a framed channel.
///
/// # Errors
///
/// Returns the resolution, connect or socket-option failure.
pub async fn dial<C: FrameCodec>(
  endpoint: Endpoint<'_>,
  cfg: FrameCfg,
) -> Result<FramedStream<IoStream, C>> {
  let pool = current_net_core().shared_pool();
  let io = match endpoint {
    Endpoint::Tcp { host, port } => connect_tcp(host, port).await?,
    Endpoint::Uds(path) => connect_uds(path).await?,
  };
  Ok(FramedStream::with_pool(io, cfg, pool))
}

/// Dials a host name or numeric address on the current core.
///
/// # Errors
///
/// Returns the resolution, connect or socket-option failure.
pub async fn connect_tcp(host: &str, port: u16) -> Result<IoStream> {
  let stream = connect_host(host, port).await?;
  // A client sends one small request at a time; Nagle would add a round trip
  // to every request/response exchange.
  stream.set_nodelay(true)?;
  Ok(IoStream::Tcp(stream))
}

/// Dials a Unix domain socket on the current core.
///
/// # Errors
///
/// Returns the connect failure.
pub async fn connect_uds(path: impl AsRef<Path>) -> Result<IoStream> {
  let core = current_net_core();
  let stream = UnixStream::connect(core, path).await?;
  Ok(IoStream::Uds(stream))
}
