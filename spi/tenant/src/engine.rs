//! Static-dispatch engine adapter contract and compile-time engine hub.

use core::future::Future;

use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};

use crate::{CredentialMode, CredentialPayload, Error, Result};

/// Resource provisioning request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProvisionReq<'a> {
  /// Owner tenant.
  pub tenant_id: TenantId,
  /// Reserved globally unique resource id.
  pub resource_id: ResourceId,
  /// Reserved monotonic incarnation for this resource name.
  pub incarnation: u64,
  /// Logical namespace inside the tenant.
  pub namespace: &'a str,
  /// Engine-local resource name.
  pub name: &'a str,
  /// Engine versioned configuration bytes.
  pub config: &'a [u8],
  /// Optional plaintext password used to derive an engine credential.
  pub password: Option<&'a [u8]>,
  /// Calling principal.
  pub caller_principal: PrincipalId,
}

/// Resource provisioning result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProvisionRes {
  /// Newly created logical resource id.
  pub resource_id: ResourceId,
  /// Monotonic resource incarnation.
  pub incarnation: u64,
}

/// Resource retirement request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetireReq {
  /// Owner tenant.
  pub tenant_id: TenantId,
  /// Logical resource id.
  pub resource_id: ResourceId,
  /// Retired generation.
  pub incarnation: u64,
  /// Whether to force removal despite remaining data.
  pub force: bool,
}

/// Static engine adapter contract.
pub trait EngineAdapterSpi {
  /// Engine identifier.
  const ENGINE_ID: EngineId;
  /// Human readable engine name.
  const ENGINE_NAME: &'static str;

  /// Credential policy for resources owned by this engine.
  fn credential_mode() -> CredentialMode;

  /// Validates one resource name.
  fn validate_resource_name(name: &str) -> Result<()>;

  /// Parses and normalizes versioned configuration bytes.
  fn parse_config(bytes: &[u8]) -> Result<Vec<u8>>;

  /// Encodes a protocol credential payload.
  fn encode_credential(kind: u8, bytes: &[u8]) -> Result<CredentialPayload>;

  /// Provisions one logical resource.
  fn provision(&self, req: &ProvisionReq<'_>) -> impl Future<Output = Result<ProvisionRes>>;

  /// Retires one logical resource generation.
  fn retire(&self, req: &RetireReq) -> impl Future<Output = Result<()>>;
}

/// End marker of a static engine chain.
#[derive(Debug, Clone, Copy, Default)]
pub struct EngineEnd;

/// One adapter node linked to the remainder of a static engine chain.
#[derive(Debug, Clone, Copy)]
pub struct EngineLink<A, T> {
  adapter: A,
  tail: T,
}

/// Compile-time recursive engine chain.
pub trait EngineChain {
  /// Union of all registered engine bits.
  fn engine_mask(&self) -> EngineMask;

  /// Whether `engine_id` is registered.
  fn is_registered(&self, engine_id: EngineId) -> bool;

  /// Validates a resource name through the owning adapter.
  fn validate_resource_name(&self, engine_id: EngineId, name: &str) -> Result<()>;

  /// Parses config through the owning adapter.
  fn parse_config(&self, engine_id: EngineId, bytes: &[u8]) -> Result<Vec<u8>>;

  /// Returns credential policy through the owning adapter.
  fn credential_mode(&self, engine_id: EngineId) -> Result<CredentialMode>;

  /// Encodes a credential through the owning adapter.
  fn encode_credential(
    &self,
    engine_id: EngineId,
    kind: u8,
    bytes: &[u8],
  ) -> Result<CredentialPayload>;

  /// Provisions through the owning adapter.
  fn provision(
    &self,
    engine_id: EngineId,
    req: &ProvisionReq<'_>,
  ) -> impl Future<Output = Result<ProvisionRes>>;

  /// Retires through the owning adapter.
  fn retire(&self, engine_id: EngineId, req: &RetireReq) -> impl Future<Output = Result<()>>;
}

impl EngineChain for EngineEnd {
  fn engine_mask(&self) -> EngineMask {
    EngineMask::EMPTY
  }

  fn is_registered(&self, _engine_id: EngineId) -> bool {
    false
  }

  fn validate_resource_name(&self, _engine_id: EngineId, _name: &str) -> Result<()> {
    Err(Error::EngineNotRegistered)
  }

  fn parse_config(&self, _engine_id: EngineId, _bytes: &[u8]) -> Result<Vec<u8>> {
    Err(Error::EngineNotRegistered)
  }

  fn credential_mode(&self, _engine_id: EngineId) -> Result<CredentialMode> {
    Err(Error::EngineNotRegistered)
  }

  fn encode_credential(
    &self,
    _engine_id: EngineId,
    _kind: u8,
    _bytes: &[u8],
  ) -> Result<CredentialPayload> {
    Err(Error::EngineNotRegistered)
  }

  async fn provision(&self, _engine_id: EngineId, _req: &ProvisionReq<'_>) -> Result<ProvisionRes> {
    Err(Error::EngineNotRegistered)
  }

  async fn retire(&self, _engine_id: EngineId, _req: &RetireReq) -> Result<()> {
    Err(Error::EngineNotRegistered)
  }
}

impl<A: EngineAdapterSpi, T: EngineChain> EngineChain for EngineLink<A, T> {
  fn engine_mask(&self) -> EngineMask {
    let tail = self.tail.engine_mask();
    match EngineMask::one(A::ENGINE_ID) {
      Some(bit) => tail.union(bit),
      None => tail,
    }
  }

  fn is_registered(&self, engine_id: EngineId) -> bool {
    engine_id.get() == A::ENGINE_ID.get() || self.tail.is_registered(engine_id)
  }

  fn validate_resource_name(&self, engine_id: EngineId, name: &str) -> Result<()> {
    if engine_id.get() == A::ENGINE_ID.get() {
      A::validate_resource_name(name)
    } else {
      self.tail.validate_resource_name(engine_id, name)
    }
  }

  fn parse_config(&self, engine_id: EngineId, bytes: &[u8]) -> Result<Vec<u8>> {
    if engine_id.get() == A::ENGINE_ID.get() {
      A::parse_config(bytes)
    } else {
      self.tail.parse_config(engine_id, bytes)
    }
  }

  fn credential_mode(&self, engine_id: EngineId) -> Result<CredentialMode> {
    if engine_id.get() == A::ENGINE_ID.get() {
      Ok(A::credential_mode())
    } else {
      self.tail.credential_mode(engine_id)
    }
  }

  fn encode_credential(
    &self,
    engine_id: EngineId,
    kind: u8,
    bytes: &[u8],
  ) -> Result<CredentialPayload> {
    if engine_id.get() == A::ENGINE_ID.get() {
      A::encode_credential(kind, bytes)
    } else {
      self.tail.encode_credential(engine_id, kind, bytes)
    }
  }

  async fn provision(&self, engine_id: EngineId, req: &ProvisionReq<'_>) -> Result<ProvisionRes> {
    if engine_id.get() == A::ENGINE_ID.get() {
      self.adapter.provision(req).await
    } else {
      self.tail.provision(engine_id, req).await
    }
  }

  async fn retire(&self, engine_id: EngineId, req: &RetireReq) -> Result<()> {
    if engine_id.get() == A::ENGINE_ID.get() {
      self.adapter.retire(req).await
    } else {
      self.tail.retire(engine_id, req).await
    }
  }
}

/// Compile-time static engine router with zero dynamic dispatch.
#[derive(Debug, Clone, Copy)]
pub struct EngineHub<H> {
  chain: H,
}

impl<A: EngineAdapterSpi> EngineHub<EngineLink<A, EngineEnd>> {
  /// Creates a hub from the first adapter, failing at compile time if `ENGINE_ID >= 64`.
  #[inline]
  pub fn new(adapter: A) -> Self {
    const {
      assert!(
        A::ENGINE_ID.is_registerable(),
        "EngineAdapterSpi::ENGINE_ID must be < 64 to fit EngineMask"
      );
    }
    Self {
      chain: EngineLink {
        adapter,
        tail: EngineEnd,
      },
    }
  }

  /// Creates a hub from the first adapter, returning an error if `ENGINE_ID >= 64`.
  #[inline]
  pub fn try_new(adapter: A) -> Result<Self> {
    if !A::ENGINE_ID.is_registerable() {
      return Err(Error::InvalidId("engine"));
    }
    Ok(Self {
      chain: EngineLink {
        adapter,
        tail: EngineEnd,
      },
    })
  }
}

impl<H: EngineChain> EngineHub<H> {
  /// Appends another engine adapter to the static chain, failing at compile time if `ENGINE_ID >= 64`.
  #[inline]
  pub fn with<A: EngineAdapterSpi>(self, adapter: A) -> EngineHub<EngineLink<A, H>> {
    const {
      assert!(
        A::ENGINE_ID.is_registerable(),
        "EngineAdapterSpi::ENGINE_ID must be < 64 to fit EngineMask"
      );
    }
    EngineHub {
      chain: EngineLink {
        adapter,
        tail: self.chain,
      },
    }
  }

  /// Appends another engine adapter, failing if `ENGINE_ID >= 64` or already registered.
  #[inline]
  pub fn try_with<A: EngineAdapterSpi>(self, adapter: A) -> Result<EngineHub<EngineLink<A, H>>> {
    if !A::ENGINE_ID.is_registerable() {
      return Err(Error::InvalidId("engine"));
    }
    if self.is_registered(A::ENGINE_ID) {
      return Err(Error::Conflict);
    }
    Ok(EngineHub {
      chain: EngineLink {
        adapter,
        tail: self.chain,
      },
    })
  }

  /// Returns all registered engine bits.
  #[inline]
  pub fn engine_mask(&self) -> EngineMask {
    self.chain.engine_mask()
  }

  /// Whether an engine is registered.
  #[inline]
  pub fn is_registered(&self, engine_id: EngineId) -> bool {
    self.chain.is_registered(engine_id)
  }

  /// Validates a resource name on the owning adapter.
  #[inline]
  pub fn validate_resource_name(&self, engine_id: EngineId, name: &str) -> Result<()> {
    self.chain.validate_resource_name(engine_id, name)
  }

  /// Parses configuration bytes on the owning adapter.
  #[inline]
  pub fn parse_config(&self, engine_id: EngineId, bytes: &[u8]) -> Result<Vec<u8>> {
    self.chain.parse_config(engine_id, bytes)
  }

  /// Returns credential policy on the owning adapter.
  #[inline]
  pub fn credential_mode(&self, engine_id: EngineId) -> Result<CredentialMode> {
    self.chain.credential_mode(engine_id)
  }

  /// Encodes a credential on the owning adapter.
  #[inline]
  pub fn encode_credential(
    &self,
    engine_id: EngineId,
    kind: u8,
    bytes: &[u8],
  ) -> Result<CredentialPayload> {
    self.chain.encode_credential(engine_id, kind, bytes)
  }

  /// Provisions a resource on the owning adapter.
  #[inline]
  pub fn provision(
    &self,
    engine_id: EngineId,
    req: &ProvisionReq<'_>,
  ) -> impl Future<Output = Result<ProvisionRes>> {
    self.chain.provision(engine_id, req)
  }

  /// Retires a resource generation on the owning adapter.
  #[inline]
  pub fn retire(&self, engine_id: EngineId, req: &RetireReq) -> impl Future<Output = Result<()>> {
    self.chain.retire(engine_id, req)
  }
}

/// Convenience error for adapters that do not implement provisioning state.
#[inline]
pub fn unsupported_provision() -> Error {
  Error::InvalidArgument("engine adapter does not support provisioning")
}

/// Convenience name of an adapter for diagnostic messages.
#[inline]
pub fn adapter_name<A: EngineAdapterSpi>() -> &'static str {
  A::ENGINE_NAME
}
