//! Transport compression configuration and the PD connect shortcut.
//!
//! Callers that only need a connected [`TiKvTransport`] use
//! [`connect_transport`] instead of depending on the raw gRPC crate.

use std::rc::Rc;

use anydb_grpc::GrpcCompressionCfg;

use crate::{error::KvResult, pd::PdClient, transport::TiKvTransport};

/// Connects a transport to the first live store discovered by PD.
pub async fn connect_transport(
  pd: Rc<PdClient>,
  compression: GrpcCompressionCfg,
) -> KvResult<TiKvTransport> {
  let mut h2_cfg = pd.h2_cfg();
  h2_cfg.compression = compression;
  TiKvTransport::connect_pd(pd, h2_cfg).await
}
