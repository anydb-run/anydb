//! Static-dispatch engine adapter contract and compile-time engine hub.

use core::future::Future;

use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};

use crate::{CredentialMode, CredentialPayload, TenantErr, TenantResult};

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
  fn validate_resource_name(name: &str) -> TenantResult<()>;

  /// Parses and normalizes versioned configuration bytes.
  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>>;

  /// Encodes a protocol credential payload.
  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload>;

  /// Provisions one logical resource.
  fn provision(&self, req: &ProvisionReq<'_>) -> impl Future<Output = TenantResult<ProvisionRes>>;

  /// Optional cleanup intent written only on the first ACTIVE to RETIRING
  /// transition, never on cancellation of an unpublished resource. The adapter owns its key format and consumes the empty value.
  fn retirement_key(_resource_id: ResourceId) -> Option<Vec<u8>> {
    None
  }

  /// Retires one logical resource generation.
  fn retire(&self, req: &RetireReq) -> impl Future<Output = TenantResult<()>>;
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
  /// Compile-time bitmask of all registered engines in this chain.
  const MASK_BITS: u64;

  /// Returns the owning adapter's cleanup key for a retiring resource.
  fn retirement_key(engine_id: EngineId, resource_id: ResourceId) -> TenantResult<Option<Vec<u8>>>;

  /// Union of all registered engine bits.
  fn engine_mask(&self) -> EngineMask;

  /// Whether `engine_id` is registered.
  fn is_registered(&self, engine_id: EngineId) -> bool;

  /// Validates a resource name through the owning adapter.
  fn validate_resource_name(&self, engine_id: EngineId, name: &str) -> TenantResult<()>;

  /// Parses config through the owning adapter.
  fn parse_config(&self, engine_id: EngineId, bytes: &[u8]) -> TenantResult<Vec<u8>>;

  /// Returns credential policy through the owning adapter.
  fn credential_mode(&self, engine_id: EngineId) -> TenantResult<CredentialMode>;

  /// Encodes a credential through the owning adapter.
  fn encode_credential(
    &self,
    engine_id: EngineId,
    kind: u8,
    bytes: &[u8],
  ) -> TenantResult<CredentialPayload>;

  /// Provisions through the owning adapter.
  fn provision(
    &self,
    engine_id: EngineId,
    req: &ProvisionReq<'_>,
  ) -> impl Future<Output = TenantResult<ProvisionRes>>;

  /// Retires through the owning adapter.
  fn retire(&self, engine_id: EngineId, req: &RetireReq) -> impl Future<Output = TenantResult<()>>;
}

impl EngineChain for EngineEnd {
  const MASK_BITS: u64 = 0;

  fn engine_mask(&self) -> EngineMask {
    EngineMask::EMPTY
  }

  fn is_registered(&self, _engine_id: EngineId) -> bool {
    false
  }

  fn validate_resource_name(&self, _engine_id: EngineId, _name: &str) -> TenantResult<()> {
    Err(TenantErr::EngineNotRegistered)
  }

  fn parse_config(&self, _engine_id: EngineId, _bytes: &[u8]) -> TenantResult<Vec<u8>> {
    Err(TenantErr::EngineNotRegistered)
  }

  fn credential_mode(&self, _engine_id: EngineId) -> TenantResult<CredentialMode> {
    Err(TenantErr::EngineNotRegistered)
  }

  fn encode_credential(
    &self,
    _engine_id: EngineId,
    _kind: u8,
    _bytes: &[u8],
  ) -> TenantResult<CredentialPayload> {
    Err(TenantErr::EngineNotRegistered)
  }

  async fn provision(
    &self,
    _engine_id: EngineId,
    _req: &ProvisionReq<'_>,
  ) -> TenantResult<ProvisionRes> {
    Err(TenantErr::EngineNotRegistered)
  }

  fn retirement_key(_: EngineId, _: ResourceId) -> TenantResult<Option<Vec<u8>>> {
    Err(TenantErr::EngineNotRegistered)
  }

  async fn retire(&self, _engine_id: EngineId, _req: &RetireReq) -> TenantResult<()> {
    Err(TenantErr::EngineNotRegistered)
  }
}

impl<A: EngineAdapterSpi, T: EngineChain> EngineChain for EngineLink<A, T> {
  const MASK_BITS: u64 = {
    assert!(
      A::ENGINE_ID.is_registerable(),
      "EngineAdapterSpi::ENGINE_ID must be < 64 to fit EngineMask"
    );
    let bit = 1u64 << A::ENGINE_ID.get();
    assert!(
      T::MASK_BITS & bit == 0,
      "duplicate EngineAdapterSpi::ENGINE_ID in static EngineHub chain"
    );
    T::MASK_BITS | bit
  };

  #[inline]
  fn engine_mask(&self) -> EngineMask {
    EngineMask::from_raw(Self::MASK_BITS)
  }

  fn is_registered(&self, engine_id: EngineId) -> bool {
    engine_id.get() == A::ENGINE_ID.get() || self.tail.is_registered(engine_id)
  }

  fn validate_resource_name(&self, engine_id: EngineId, name: &str) -> TenantResult<()> {
    if engine_id.get() == A::ENGINE_ID.get() {
      A::validate_resource_name(name)
    } else {
      self.tail.validate_resource_name(engine_id, name)
    }
  }

  fn parse_config(&self, engine_id: EngineId, bytes: &[u8]) -> TenantResult<Vec<u8>> {
    if engine_id.get() == A::ENGINE_ID.get() {
      A::parse_config(bytes)
    } else {
      self.tail.parse_config(engine_id, bytes)
    }
  }

  fn credential_mode(&self, engine_id: EngineId) -> TenantResult<CredentialMode> {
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
  ) -> TenantResult<CredentialPayload> {
    if engine_id.get() == A::ENGINE_ID.get() {
      A::encode_credential(kind, bytes)
    } else {
      self.tail.encode_credential(engine_id, kind, bytes)
    }
  }

  async fn provision(
    &self,
    engine_id: EngineId,
    req: &ProvisionReq<'_>,
  ) -> TenantResult<ProvisionRes> {
    if engine_id.get() == A::ENGINE_ID.get() {
      self.adapter.provision(req).await
    } else {
      self.tail.provision(engine_id, req).await
    }
  }

  fn retirement_key(engine_id: EngineId, resource_id: ResourceId) -> TenantResult<Option<Vec<u8>>> {
    if engine_id.get() == A::ENGINE_ID.get() {
      Ok(A::retirement_key(resource_id))
    } else {
      T::retirement_key(engine_id, resource_id)
    }
  }

  async fn retire(&self, engine_id: EngineId, req: &RetireReq) -> TenantResult<()> {
    if engine_id.get() == A::ENGINE_ID.get() {
      self.adapter.retire(req).await
    } else {
      self.tail.retire(engine_id, req).await
    }
  }
}

/// Compile-time static engine router with zero dynamic dispatch.
///
/// Out-of-range (`>= 64`) or duplicate engine identifiers are rejected at compile time:
///
/// ```compile_fail
/// use anydb_spi_tenant::{
///   CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, ProvisionReq, ProvisionRes,
///   RetireReq, TenantResult,
/// };
/// use anydb_spi_type::{EngineId, ResourceId};
///
/// struct E<const ID: u16>;
/// impl<const ID: u16> EngineAdapterSpi for E<ID> {
///   const ENGINE_ID: EngineId = EngineId::new(ID);
///   const ENGINE_NAME: &'static str = "e";
///   fn credential_mode() -> CredentialMode { CredentialMode::None }
///   fn validate_resource_name(_: &str) -> TenantResult<()> { Ok(()) }
///   fn parse_config(b: &[u8]) -> TenantResult<Vec<u8>> { Ok(b.to_vec()) }
///   fn encode_credential(k: u8, b: &[u8]) -> TenantResult<CredentialPayload> {
///     Ok(CredentialPayload::new(k, b.to_vec()))
///   }
///   async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
///     Ok(ProvisionRes { resource_id: req.resource_id, incarnation: req.incarnation })
///   }
///   async fn retire(&self, _: &RetireReq) -> TenantResult<()> { Ok(()) }
/// }
///
/// let _ = EngineHub::new(E::<64>);
/// ```
///
/// ```compile_fail
/// use anydb_spi_tenant::{
///   CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, ProvisionReq, ProvisionRes,
///   RetireReq, TenantResult,
/// };
/// use anydb_spi_type::{EngineId, ResourceId};
///
/// struct E<const ID: u16>;
/// impl<const ID: u16> EngineAdapterSpi for E<ID> {
///   const ENGINE_ID: EngineId = EngineId::new(ID);
///   const ENGINE_NAME: &'static str = "e";
///   fn credential_mode() -> CredentialMode { CredentialMode::None }
///   fn validate_resource_name(_: &str) -> TenantResult<()> { Ok(()) }
///   fn parse_config(b: &[u8]) -> TenantResult<Vec<u8>> { Ok(b.to_vec()) }
///   fn encode_credential(k: u8, b: &[u8]) -> TenantResult<CredentialPayload> {
///     Ok(CredentialPayload::new(k, b.to_vec()))
///   }
///   async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
///     Ok(ProvisionRes { resource_id: req.resource_id, incarnation: req.incarnation })
///   }
///   async fn retire(&self, _: &RetireReq) -> TenantResult<()> { Ok(()) }
/// }
///
/// let _ = EngineHub::new(E::<32>).with(E::<32>);
/// ```
///
/// ```compile_fail
/// use anydb_spi_tenant::{
///   CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, ProvisionReq, ProvisionRes,
///   RetireReq, TenantResult,
/// };
/// use anydb_spi_type::{EngineId, ResourceId};
///
/// struct E<const ID: u16>;
/// impl<const ID: u16> EngineAdapterSpi for E<ID> {
///   const ENGINE_ID: EngineId = EngineId::new(ID);
///   const ENGINE_NAME: &'static str = "e";
///   fn credential_mode() -> CredentialMode { CredentialMode::None }
///   fn validate_resource_name(_: &str) -> TenantResult<()> { Ok(()) }
///   fn parse_config(b: &[u8]) -> TenantResult<Vec<u8>> { Ok(b.to_vec()) }
///   fn encode_credential(k: u8, b: &[u8]) -> TenantResult<CredentialPayload> {
///     Ok(CredentialPayload::new(k, b.to_vec()))
///   }
///   async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
///     Ok(ProvisionRes { resource_id: req.resource_id, incarnation: req.incarnation })
///   }
///   async fn retire(&self, _: &RetireReq) -> TenantResult<()> { Ok(()) }
/// }
///
/// let _ = EngineHub::new(E::<32>).with(E::<64>);
/// ```
#[derive(Debug, Clone, Copy)]
pub struct EngineHub<H> {
  chain: H,
}

impl EngineHub<EngineEnd> {
  /// Creates an empty engine hub with no registered adapters.
  #[inline]
  #[must_use]
  pub const fn empty() -> Self {
    Self { chain: EngineEnd }
  }
}

impl<A: EngineAdapterSpi> EngineHub<EngineLink<A, EngineEnd>> {
  /// Creates a hub from the first adapter, failing at compile time if `ENGINE_ID >= 64`.
  #[inline]
  pub fn new(adapter: A) -> Self {
    const {
      let _ = <EngineLink<A, EngineEnd> as EngineChain>::MASK_BITS;
    }
    Self {
      chain: EngineLink {
        adapter,
        tail: EngineEnd,
      },
    }
  }
}

impl<H: EngineChain> EngineHub<H> {
  /// Appends another engine adapter to the static chain, failing at compile time if
  /// `ENGINE_ID >= 64` or already registered in `H`.
  #[inline]
  pub fn with<A: EngineAdapterSpi>(self, adapter: A) -> EngineHub<EngineLink<A, H>> {
    const {
      let _ = <EngineLink<A, H> as EngineChain>::MASK_BITS;
    }
    EngineHub {
      chain: EngineLink {
        adapter,
        tail: self.chain,
      },
    }
  }

  /// Returns all registered engine bits.
  #[inline]
  pub fn engine_mask(&self) -> EngineMask {
    EngineMask::from_raw(H::MASK_BITS)
  }

  /// Whether an engine is registered.
  #[inline]
  pub fn is_registered(&self, engine_id: EngineId) -> bool {
    self.chain.is_registered(engine_id)
  }

  /// Validates a resource name on the owning adapter.
  #[inline]
  pub fn validate_resource_name(&self, engine_id: EngineId, name: &str) -> TenantResult<()> {
    self.chain.validate_resource_name(engine_id, name)
  }

  /// Parses configuration bytes on the owning adapter.
  #[inline]
  pub fn parse_config(&self, engine_id: EngineId, bytes: &[u8]) -> TenantResult<Vec<u8>> {
    self.chain.parse_config(engine_id, bytes)
  }

  /// Returns credential policy on the owning adapter.
  #[inline]
  pub fn credential_mode(&self, engine_id: EngineId) -> TenantResult<CredentialMode> {
    self.chain.credential_mode(engine_id)
  }

  /// Encodes a credential on the owning adapter.
  #[inline]
  pub fn encode_credential(
    &self,
    engine_id: EngineId,
    kind: u8,
    bytes: &[u8],
  ) -> TenantResult<CredentialPayload> {
    self.chain.encode_credential(engine_id, kind, bytes)
  }

  /// Provisions a resource on the owning adapter.
  #[inline]
  pub fn provision(
    &self,
    engine_id: EngineId,
    req: &ProvisionReq<'_>,
  ) -> impl Future<Output = TenantResult<ProvisionRes>> {
    self.chain.provision(engine_id, req)
  }

  /// Retires a resource generation on the owning adapter.
  #[inline]
  pub fn retire(
    &self,
    engine_id: EngineId,
    req: &RetireReq,
  ) -> impl Future<Output = TenantResult<()>> {
    self.chain.retire(engine_id, req)
  }
}
