//! Shared TCP and local-socket dialer for protocol clients over [`hio_conn`].

use hio::{
  PlatDriver,
  conn::{connect_tcp, connect_uds},
  current_net_core,
};
use hio_conn::{Endpoint, FrameCfg, IoStream};

use crate::{
  error::Result,
  framed::{FrameCodec, FramedStream},
};

/// Dials any supported destination into a framed channel.
///
/// # Errors
///
/// Returns the resolution, connect or socket-option failure.
pub async fn dial<C: FrameCodec>(
  endpoint: Endpoint<'_>,
  cfg: FrameCfg,
) -> Result<FramedStream<IoStream<PlatDriver>, C>> {
  let pool = current_net_core().shared_pool();
  let io = match endpoint {
    Endpoint::Tcp { host, port } => connect_tcp(host, port).await?,
    Endpoint::Uds(path) => connect_uds(path).await?,
  };
  Ok(FramedStream::with_pool(io, cfg, pool))
}
