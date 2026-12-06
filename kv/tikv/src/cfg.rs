//! Transport compression configuration and the PD connect shortcut.
//!
//! Callers that only need a connected [`TiKvTransport`] use
//! [`connect_transport`] instead of depending on the raw gRPC crate.

use std::rc::Rc;

use anydb_grpc::{GrpcCompression, H2Cfg};

use crate::{error::KvResult, pd::PdClient, transport::TiKvTransport};

/// Outbound request compression of the TiKV gRPC channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KvCompressionMode {
  /// Send request bodies uncompressed.
  #[default]
  None,
  /// gzip-compress request bodies above a minimum size.
  Gzip {
    /// gzip level clamped to `1..=9`.
    level: u8,
    /// Smallest body that may be compressed.
    min_byte: usize,
  },
}

/// Compression policy of one TiKV transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvCompressionCfg {
  /// Outbound request policy.
  pub mode: KvCompressionMode,
  /// Largest response body accepted after decompression.
  pub max_decode_byte: usize,
  /// Whether the client advertises the encodings it accepts.
  pub accept_encoding: bool,
}

impl Default for KvCompressionCfg {
  fn default() -> Self {
    Self {
      mode: KvCompressionMode::None,
      max_decode_byte: H2Cfg::default().compression.max_decode_byte_cnt,
      accept_encoding: true,
    }
  }
}

/// Connects a transport to the first live store discovered by PD.
pub async fn connect_transport(
  pd: Rc<PdClient>,
  compression: KvCompressionCfg,
) -> KvResult<TiKvTransport> {
  let mut h2_cfg = pd.h2_cfg();
  h2_cfg.compression.accept_encoding = compression.accept_encoding;
  h2_cfg.compression.max_decode_byte_cnt = compression.max_decode_byte;
  h2_cfg.compression.outbound = match compression.mode {
    KvCompressionMode::None => GrpcCompression::None,
    KvCompressionMode::Gzip { level, min_byte } => GrpcCompression::gzip(level, min_byte),
  };
  TiKvTransport::connect_pd(pd, h2_cfg).await
}
