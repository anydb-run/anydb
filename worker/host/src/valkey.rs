//! Per-bundle Valkey binding validation and lookup shared across worker hosts.

use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  ValkeyBindingSpec, ValkeyCmd, WorkerBindingSpec, WorkerErr, WorkerResult, validate_binding_specs,
};
use ihash::{HashMap, HashMapExt};

const MAX_VALKEY_PIPELINE_LEN: usize = 4096;

/// Validated per-bundle Valkey binding table keyed by environment binding name.
#[derive(Clone, Default)]
pub struct ValkeyBindingTable {
  tenant_id: u64,
  map: HashMap<Box<str>, ValkeyBindingSpec>,
}

impl ValkeyBindingTable {
  /// Builds a validated binding table for `tenant_id` from bundle specifications.
  pub fn build(tenant_id: TenantId, specs: &[ValkeyBindingSpec]) -> WorkerResult<Self> {
    let typed: Vec<WorkerBindingSpec> = specs
      .iter()
      .cloned()
      .map(WorkerBindingSpec::Valkey)
      .collect();
    validate_binding_specs(tenant_id, &typed)?;
    let mut map = HashMap::with_capacity(specs.len());
    for spec in specs {
      map.insert(spec.binding.clone(), spec.clone());
    }
    Ok(Self {
      tenant_id: tenant_id.get(),
      map,
    })
  }

  /// Returns the number of active Valkey bindings in this table.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Returns whether this table has no bindings.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Resolves a declared binding specification for `binding`, failing closed if absent.
  pub fn resolve(&self, binding: &str) -> WorkerResult<&ValkeyBindingSpec> {
    let spec = self
      .map
      .get(binding)
      .ok_or_else(|| WorkerErr::Db(format!("unknown valkey binding `{binding}`").into()))?;
    if spec.tenant_id.get() != self.tenant_id {
      return Err(WorkerErr::Db(Box::from("valkey binding tenant mismatch")));
    }
    Ok(spec)
  }
}

/// Validates that a single Valkey command carries a non-empty verb.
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
