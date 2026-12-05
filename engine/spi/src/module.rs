//! Compile-time engine registration trait for `app/embed` and `app/srv`.

use anydb_base::{EngineKind, KeyspaceLayout};
use hipstr::LocalHipStr;

#[cfg(feature = "server")]
use crate::server::ProtocolServerSpi;
use crate::{
  auth::EngineAuthSpi,
  cdc::{ReplSinkSpi, ReplSourceSpi},
  session::EngineSessionSpi,
};

/// Static-dispatch descriptor binding one protocol implementation into `AnyDbInstance`.
pub trait EngineModuleSpi {
  /// Protocol discriminant.
  const KIND: EngineKind;

  /// Default listener port when omitted from `.nt` configuration.
  const DEFAULT_PORT: u16 = Self::KIND.default_port();

  /// Authentication and connection-lease handler.
  type Auth: EngineAuthSpi;

  /// Per-connection session handler.
  type Session: EngineSessionSpi;

  /// Inbound replica applier (primary -> AnyDB backup/replica).
  type ReplSource: ReplSourceSpi;

  /// Outbound replication emitter (AnyDB -> downstream subscriber).
  type ReplSink: ReplSinkSpi;

  /// Per-core protocol server driven by the generic network layer.
  #[cfg(feature = "server")]
  type Server: ProtocolServerSpi;

  /// Resolves the engine's isolated API v2 keyspace name from `layout`.
  #[inline]
  fn keyspace_name(layout: &KeyspaceLayout) -> LocalHipStr<'static> {
    layout.engine_name(Self::KIND)
  }
}
