//! Transport compression configuration and the PD connect shortcut.
//!
//! Callers that only need a connected [`TiKvTransport`] use
//! [`connect_transport`] instead of depending on the raw gRPC crate.

use std::rc::Rc;

use anydb_grpc::GrpcCompressionCfg;

use crate::{
  error::KvResult,
  pd::{PdClient, TsoCfg},
  transport::TiKvTransport,
};

/// Connects a transport to the first live store discovered by PD.
pub async fn connect_transport(
  pd: Rc<PdClient>,
  compression: GrpcCompressionCfg,
) -> KvResult<TiKvTransport> {
  let tso_cfg = pd.tso_cfg();
  connect_transport_with_cfg(pd, compression, tso_cfg).await
}

/// Connects a transport with an explicit TSO pipeline configuration.
pub async fn connect_transport_with_cfg(
  pd: Rc<PdClient>,
  compression: GrpcCompressionCfg,
  tso_cfg: TsoCfg,
) -> KvResult<TiKvTransport> {
  let mut h2_cfg = pd.h2_cfg();
  h2_cfg.compression = compression;
  TiKvTransport::connect_pd_with_cfg(pd, h2_cfg, tso_cfg).await
}
