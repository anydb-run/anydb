//! Unified worker binding scope, strongly-typed binding union, and bundle validation.

use anydb_spi_type::{EngineId, TenantId};

use crate::{
  BucketBindingSpec, DbBindingSpec, EmailBindingSpec, ValkeyBindingSpec, WorkerErr, WorkerResult,
};

pub const MAX_VALKEY_DB: u64 = 16;
pub const MAX_VALKEY_PREFIX_LEN: usize = 1024;

fn reject_control_bytes(raw: &str, label: &str) -> WorkerResult<()> {
  if raw.bytes().any(|b| b == 0 || b.is_ascii_control()) {
    return Err(WorkerErr::Bundle(
      format!("{label} contains invalid NUL or control character").into(),
    ));
  }
  Ok(())
}

/// Validates Valkey database index and key prefix constraints.
pub fn validate_valkey_binding_spec(spec: &ValkeyBindingSpec) -> WorkerResult<()> {
  if spec.binding.trim().is_empty() {
    return Err(WorkerErr::Bundle(Box::from("empty worker binding name")));
  }
  reject_control_bytes(&spec.binding, "valkey binding name")?;
  if spec.db >= MAX_VALKEY_DB {
    return Err(WorkerErr::Bundle(
      format!("valkey db {} out of range 0..{MAX_VALKEY_DB}", spec.db).into(),
    ));
  }
  if spec.prefix.len() > MAX_VALKEY_PREFIX_LEN {
    return Err(WorkerErr::Bundle(Box::from(
      "valkey prefix exceeds 1024 bytes",
    )));
  }
  reject_control_bytes(&spec.prefix, "valkey prefix")?;
  Ok(())
}

/// Shared scope metadata carried by every worker resource binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingScope {
  /// Environment variable name exposed to the worker (e.g. `OPS`, `ASSETS`, `VALKEY`).
  pub binding: Box<str>,
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Optional control-plane resource identifier (`0` when resolved dynamically by name).
  pub resource_id: u64,
  /// Rejects mutating operations when `true`.
  pub read_only: bool,
}

impl BindingScope {
  /// Constructs a scope with `resource_id = 0`.
  #[must_use]
  pub fn new(binding: impl Into<Box<str>>, tenant_id: TenantId, read_only: bool) -> Self {
    Self {
      binding: binding.into(),
      tenant_id,
      resource_id: 0,
      read_only,
    }
  }

  /// Attaches an explicit control-plane resource identifier.
  #[must_use]
  pub const fn with_resource_id(mut self, resource_id: u64) -> Self {
    self.resource_id = resource_id;
    self
  }
}

/// Strongly-typed union over all in-process worker bindings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerBindingSpec {
  /// D1-style PostgreSQL database binding.
  Sql(DbBindingSpec),
  /// R2-style object storage bucket binding.
  Bucket(BucketBindingSpec),
  /// In-process Valkey binding.
  Valkey(ValkeyBindingSpec),
  /// In-process outbound email binding.
  Email {
    /// Owning tenant identifier.
    tenant_id: TenantId,
    /// Email binding configuration.
    spec: EmailBindingSpec,
  },
}

impl WorkerBindingSpec {
  /// Returns the shared [`BindingScope`] for this binding.
  #[must_use]
  pub fn scope(&self) -> BindingScope {
    match self {
      Self::Sql(s) => BindingScope::new(s.binding.clone(), s.tenant_id, s.read_only),
      Self::Bucket(s) => BindingScope::new(s.binding.clone(), s.tenant_id, s.read_only),
      Self::Valkey(s) => BindingScope::new(s.binding.clone(), s.tenant_id, s.read_only),
      Self::Email { tenant_id, spec } => BindingScope::new(spec.binding.clone(), *tenant_id, false),
    }
  }

  /// Returns the environment variable binding name.
  #[must_use]
  pub fn binding(&self) -> &str {
    match self {
      Self::Sql(s) => &s.binding,
      Self::Bucket(s) => &s.binding,
      Self::Valkey(s) => &s.binding,
      Self::Email { spec, .. } => &spec.binding,
    }
  }

  /// Returns the owning tenant identifier.
  #[must_use]
  pub const fn tenant_id(&self) -> TenantId {
    match self {
      Self::Sql(s) => s.tenant_id,
      Self::Bucket(s) => s.tenant_id,
      Self::Valkey(s) => s.tenant_id,
      Self::Email { tenant_id, .. } => *tenant_id,
    }
  }

  /// Returns whether mutating operations are forbidden.
  #[must_use]
  pub const fn read_only(&self) -> bool {
    match self {
      Self::Sql(s) => s.read_only,
      Self::Bucket(s) => s.read_only,
      Self::Valkey(s) => s.read_only,
      Self::Email { .. } => false,
    }
  }

  /// Returns the owning AnyDB engine identifier.
  #[must_use]
  pub const fn engine_id(&self) -> EngineId {
    match self {
      Self::Sql(_) => EngineId::PG,
      Self::Bucket(_) => EngineId::S3,
      Self::Valkey(_) => EngineId::VALKEY,
      Self::Email { .. } => EngineId::MAIL,
    }
  }
}

/// Validates a slice of heterogeneous worker bindings sharing `tenant_id`.
pub fn validate_binding_specs(
  tenant_id: TenantId,
  specs: &[WorkerBindingSpec],
) -> WorkerResult<()> {
  let mut seen: Vec<&str> = Vec::with_capacity(specs.len());
  for item in specs {
    if item.tenant_id() != tenant_id {
      return Err(WorkerErr::Bundle(Box::from(
        "worker binding tenant mismatch",
      )));
    }
    let name = item.binding();
    if name.trim().is_empty() {
      return Err(WorkerErr::Bundle(Box::from("empty worker binding name")));
    }
    reject_control_bytes(name, "worker binding name")?;
    if seen.contains(&name) {
      return Err(WorkerErr::Bundle(
        format!("duplicate worker binding `{name}`").into(),
      ));
    }
    seen.push(name);
    match item {
      WorkerBindingSpec::Sql(s) => {
        if s.db_name.trim().is_empty() {
          return Err(WorkerErr::Bundle(Box::from("empty sql db_name")));
        }
        reject_control_bytes(&s.db_name, "sql db_name")?;
      }
      WorkerBindingSpec::Bucket(b) => {
        reject_control_bytes(&b.prefix, "bucket prefix")?;
      }
      WorkerBindingSpec::Valkey(s) => validate_valkey_binding_spec(s)?,
      WorkerBindingSpec::Email { spec, .. } => {
        for domain in &spec.allow_domain_li {
          if domain.trim().is_empty() {
            return Err(WorkerErr::Bundle(Box::from(
              "empty email allow_domain entry",
            )));
          }
          reject_control_bytes(domain, "email allow_domain")?;
        }
      }
    }
  }
  Ok(())
}
