//! Compile-time protocol module registration and static-table schema aggregation.

use anydb_spi_net::ProtocolServerSpi;
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;

/// Static metadata snapshot describing one registered [`ServerModule`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerModuleDesc {
  /// Engine discriminant.
  pub engine: EngineId,
  /// Stable lowercase protocol name (for example `pg` or `valkey`).
  pub name: &'static str,
  /// Default listener port when omitted from configuration.
  pub default_port: u16,
}

/// Compile-time descriptor binding one protocol server implementation into a runtime.
pub trait EngineModuleSpi {
  /// Engine discriminant.
  const ENGINE: EngineId;
  /// Stable lowercase protocol name.
  const NAME: &'static str;
  /// Default listener port when omitted from configuration.
  const DEFAULT_PORT: u16;

  /// Per-core protocol server driven by the transport layer.
  type Server: ProtocolServerSpi;

  /// Builds the static descriptor for this protocol module.
  #[inline]
  #[must_use]
  fn desc() -> ServerModuleDesc {
    ServerModuleDesc {
      engine: Self::ENGINE,
      name: Self::NAME,
      default_port: Self::DEFAULT_PORT,
    }
  }
}

/// Zero-`dyn` per-core protocol module registered in a [`ServerModuleSet`].
pub trait ServerModule: 'static {
  /// Engine discriminant.
  const ENGINE: EngineId;
  /// Stable lowercase protocol name.
  const NAME: &'static str;
  /// Default listener port when omitted from configuration.
  const DEFAULT_PORT: u16;

  /// Builds the descriptor snapshot for this module.
  #[inline]
  fn desc(&self) -> ServerModuleDesc {
    ServerModuleDesc {
      engine: Self::ENGINE,
      name: Self::NAME,
      default_port: Self::DEFAULT_PORT,
    }
  }

  /// Native relational system tables registered by this protocol module.
  #[inline]
  fn static_schema_li(&self) -> &'static [TableSchema] {
    &[]
  }
}

/// Compile-time type-level list of [`ServerModule`] registrations with zero `dyn`.
pub trait ServerModuleSet {
  /// Returns `true` when any module in the chain matches `engine`.
  fn contains_engine(&self, engine: EngineId) -> bool;

  /// Appends descriptors of all registered modules in registration order.
  fn collect_desc(&self, out: &mut Vec<ServerModuleDesc>);

  /// Appends static relational system table schemas in registration order.
  fn collect_static_schema(&self, out: &mut Vec<&'static TableSchema>);

  /// Returns module descriptors in registration order.
  #[inline]
  fn desc_li(&self) -> Vec<ServerModuleDesc> {
    let mut out = Vec::new();
    self.collect_desc(&mut out);
    out
  }

  /// Returns static table schema references in registration order.
  #[inline]
  fn static_schema_li(&self) -> Vec<&'static TableSchema> {
    let mut out = Vec::new();
    self.collect_static_schema(&mut out);
    out
  }

  /// Appends `tail` to this compile-time module chain.
  #[inline]
  #[must_use]
  fn chain<T: ServerModule>(self, tail: T) -> ModuleChain<Self, T>
  where
    Self: Sized,
  {
    ModuleChain { head: self, tail }
  }
}

/// Empty terminator for a [`ServerModuleSet`] chain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmptyModule;

impl ServerModuleSet for EmptyModule {
  #[inline]
  fn contains_engine(&self, _engine: EngineId) -> bool {
    false
  }

  #[inline]
  fn collect_desc(&self, _out: &mut Vec<ServerModuleDesc>) {}

  #[inline]
  fn collect_static_schema(&self, _out: &mut Vec<&'static TableSchema>) {}
}

/// Compile-time cons cell appending module `T` after module set `H`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ModuleChain<H, T> {
  /// Previously registered modules.
  pub head: H,
  /// Newly appended module.
  pub tail: T,
}

impl<H, T> ServerModuleSet for ModuleChain<H, T>
where
  H: ServerModuleSet,
  T: ServerModule,
{
  #[inline]
  fn contains_engine(&self, engine: EngineId) -> bool {
    T::ENGINE == engine || self.head.contains_engine(engine)
  }

  #[inline]
  fn collect_desc(&self, out: &mut Vec<ServerModuleDesc>) {
    self.head.collect_desc(out);
    out.push(self.tail.desc());
  }

  #[inline]
  fn collect_static_schema(&self, out: &mut Vec<&'static TableSchema>) {
    self.head.collect_static_schema(out);
    out.extend(self.tail.static_schema_li());
  }
}
