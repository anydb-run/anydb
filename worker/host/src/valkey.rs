//! Per-bundle Valkey binding validation and lookup shared across worker hosts.

use anydb_spi_type::TenantId;
use anydb_spi_worker::{ValkeyBindingSpec, ValkeyCmd, WorkerErr, WorkerResult};
use ihash::{HashMap, HashMapExt};

const MAX_VALKEY_DB: u64 = 16;
const MAX_VALKEY_PREFIX_LEN: usize = 1024;
const MAX_VALKEY_PIPELINE_LEN: usize = 4096;
const SMALL_BINDING_CAP: usize = 8;

/// Validated per-bundle Valkey binding table keyed by environment binding name.
#[derive(Clone, Default)]
pub struct ValkeyBindingTable {
  tenant_id: u64,
  entries: Vec<ValkeyBindingSpec>,
  index: Option<HashMap<Box<str>, usize>>,
}

impl ValkeyBindingTable {
  /// Builds a validated binding table for `tenant_id` from bundle specifications.
  pub fn build(tenant_id: TenantId, specs: &[ValkeyBindingSpec]) -> WorkerResult<Self> {
    if specs.is_empty() {
      return Ok(Self {
        tenant_id: tenant_id.get(),
        entries: Vec::new(),
        index: None,
      });
    }
    for spec in specs {
      if spec.tenant_id != tenant_id {
        return Err(WorkerErr::Bundle(Box::from(
          "worker binding tenant mismatch",
        )));
      }
      if spec.binding.trim().is_empty() {
        return Err(WorkerErr::Bundle(Box::from("empty worker binding name")));
      }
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
    }
    let index = if specs.len() <= SMALL_BINDING_CAP {
      for (idx, spec) in specs.iter().enumerate() {
        if specs[..idx].iter().any(|prev| prev.binding == spec.binding) {
          return Err(WorkerErr::Bundle(
            format!("duplicate worker binding `{}`", spec.binding).into(),
          ));
        }
      }
      None
    } else {
      let mut map = HashMap::with_capacity(specs.len());
      for (idx, spec) in specs.iter().enumerate() {
        if map.insert(spec.binding.clone(), idx).is_some() {
          return Err(WorkerErr::Bundle(
            format!("duplicate worker binding `{}`", spec.binding).into(),
          ));
        }
      }
      Some(map)
    };
    Ok(Self {
      tenant_id: tenant_id.get(),
      entries: specs.to_vec(),
      index,
    })
  }

  /// Returns the number of active Valkey bindings in this table.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.entries.len()
  }

  /// Returns whether this table has no bindings.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  /// Resolves a declared binding specification for `binding`, failing closed if absent.
  #[inline]
  pub fn resolve(&self, binding: &str) -> WorkerResult<&ValkeyBindingSpec> {
    let spec = match &self.index {
      Some(map) => map.get(binding).and_then(|&idx| self.entries.get(idx)),
      None => self
        .entries
        .iter()
        .find(|spec| spec.binding.as_ref() == binding),
    }
    .ok_or_else(|| WorkerErr::Db(format!("unknown valkey binding `{binding}`").into()))?;
    if spec.tenant_id.get() != self.tenant_id {
      return Err(WorkerErr::Db(Box::from("valkey binding tenant mismatch")));
    }
    Ok(spec)
  }
}

/// Validates that a single Valkey command carries a non-empty verb.
#[inline]
pub fn validate_valkey_cmd(cmd: &ValkeyCmd) -> WorkerResult<()> {
  let Some(verb) = cmd.arg_li.first() else {
    return Err(WorkerErr::Db(Box::from("empty valkey command")));
  };
  if verb.is_empty() {
    return Err(WorkerErr::Db(Box::from("empty valkey command name")));
  }
  Ok(())
}

/// Validates a non-empty Valkey pipeline batch within bounded length limits.
#[inline]
pub fn validate_valkey_pipeline(cmd_li: &[ValkeyCmd]) -> WorkerResult<()> {
  if cmd_li.is_empty() {
    return Err(WorkerErr::Db(Box::from("empty valkey pipeline")));
  }
  if cmd_li.len() > MAX_VALKEY_PIPELINE_LEN {
    return Err(WorkerErr::Db(Box::from("valkey pipeline exceeds limit")));
  }
  for cmd in cmd_li {
    validate_valkey_cmd(cmd)?;
  }
  Ok(())
}
