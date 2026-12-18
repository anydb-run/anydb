//! Compile-time engine registration trait for `app/embed` and `app/srv`.

use anydb_base::EngineKind;

#[cfg(feature = "server")]
use crate::server::ProtocolServerSpi;
use crate::{
  auth::EngineAuthSpi,
  cdc::{ReplSinkSpi, ReplSourceSpi},
};

/// Static-dispatch descriptor binding one protocol implementation into `AnyDbInstance`.
pub trait EngineModuleSpi {
  /// Protocol discriminant.
  const KIND: EngineKind;

  /// Default listener port when omitted from `.nt` configuration.
  const DEFAULT_PORT: u16 = Self::KIND.default_port();

  /// Authentication and connection-lease handler.
  type Auth: EngineAuthSpi;

  /// Inbound replica applier (primary -> AnyDB backup/replica).
  type ReplSource: ReplSourceSpi;

  /// Outbound replication emitter (AnyDB -> downstream subscriber).
  type ReplSink: ReplSinkSpi;

  /// Per-core protocol server driven by the generic network layer.
  #[cfg(feature = "server")]
  type Server: ProtocolServerSpi;
}

/// Metadata snapshot describing a registered `ServerModule`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerModuleDesc {
  /// Protocol discriminant.
  pub kind: EngineKind,
  /// Stable lowercase protocol identifier (`pg`, `valkey`, ...).
  pub name: &'static str,
  /// Default listener port when omitted from `.nt` configuration.
  pub default_port: u16,
}

/// Zero-`dyn` engine module bound into `ServerApp` via `.add(module)`.
pub trait ServerModule: Send + Sync + 'static {
  /// Protocol discriminant.
  const KIND: EngineKind;

  /// Default listener port when omitted from `.nt` configuration.
  const DEFAULT_PORT: u16 = Self::KIND.default_port();

  /// Build static descriptor for this module.
  fn desc() -> ServerModuleDesc {
    ServerModuleDesc {
      kind: Self::KIND,
      name: Self::KIND.as_str(),
      default_port: Self::DEFAULT_PORT,
    }
  }
}

/// Compile-time type-level list of `ServerModule` registrations (zero `dyn`).
pub trait ServerModuleSet {
  /// Returns `true` when any module in the chain matches `kind`.
  fn contains_engine(&self, kind: EngineKind) -> bool;

  /// Collects descriptors of all registered modules in registration order.
  fn collect_desc(&self, out: &mut Vec<ServerModuleDesc>);

  /// Returns `Vec<ServerModuleDesc>` in registration order.
  fn desc_li(&self) -> Vec<ServerModuleDesc> {
    let mut out = Vec::new();
    self.collect_desc(&mut out);
    out
  }
}

/// Empty `ServerModuleSet` terminator.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EmptyModule;

impl ServerModuleSet for EmptyModule {
  fn contains_engine(&self, _kind: EngineKind) -> bool {
    false
  }

  fn collect_desc(&self, _out: &mut Vec<ServerModuleDesc>) {}
}

/// Compile-time cons cell appending `Next: ServerModule` after `Prev: ServerModuleSet`.
#[derive(Clone, Copy, Debug, Default)]
pub struct ModuleChain<Prev, Next> {
  /// Previously registered modules.
  pub prev: Prev,
  /// Newly appended module.
  pub next: Next,
}

impl<Prev, Next> ServerModuleSet for ModuleChain<Prev, Next>
where
  Prev: ServerModuleSet,
  Next: ServerModule,
{
  fn contains_engine(&self, kind: EngineKind) -> bool {
    Next::KIND == kind || self.prev.contains_engine(kind)
  }

  fn collect_desc(&self, out: &mut Vec<ServerModuleDesc>) {
    self.prev.collect_desc(out);
    out.push(Next::desc());
  }
}
