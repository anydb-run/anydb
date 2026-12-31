//! Path-based worker addressing supporting single modules and bundle subpaths.

use anydb_spi_type::{TenantId, normalize_fn_module_path};

use crate::error::{WorkerErr, WorkerResult};

/// Validates a relative key shared by worker artifacts, manifests, and object hosts.
///
/// Rejects empty keys, leading or trailing `/`, empty segments, `.` and `..`,
/// backslashes, and ASCII control bytes (`0x00..=0x1f`, `0x7f`).
pub fn validate_rel_key(raw: &str) -> WorkerResult<()> {
  if raw.is_empty() || raw.starts_with('/') || raw.ends_with('/') {
    return Err(WorkerErr::InvalidPath(
      format!("invalid relative key `{raw}`").into(),
    ));
  }
  for seg in raw.split('/') {
    if seg.is_empty()
      || seg == "."
      || seg == ".."
      || seg.bytes().any(|b| b.is_ascii_control() || b == b'\\')
    {
      return Err(WorkerErr::EgressDenied(
        format!("invalid segment in `{raw}`").into(),
      ));
    }
  }
  Ok(())
}

/// Tenant-scoped canonical worker function address.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FnPath {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Canonical module or bundle prefix (e.g. `ops/cert`).
  pub module: Box<str>,
  /// Optional route subpath inside a bundle (e.g. `/dispatch` or `/`).
  pub sub_path: Box<str>,
  /// Optional immutable version or ETag pin.
  pub version: Option<Box<str>>,
}

impl FnPath {
  /// Parses a single-module path such as `/ops/cert` or `ops/cert`.
  pub fn parse_single(tenant_id: TenantId, raw: &str, version: Option<&str>) -> WorkerResult<Self> {
    let module = normalize_fn_module_path(raw)
      .map_err(|err| WorkerErr::InvalidPath(format!("invalid path `{raw}`: {err}").into()))?;
    Ok(Self {
      tenant_id,
      module: module.into_boxed_str(),
      sub_path: Box::from("/"),
      version: version.map(Box::from),
    })
  }

  /// Parses a request path against a bundle prefix (e.g. prefix `ops/cert`, raw `/ops/cert/dispatch`).
  pub fn parse_bundle(
    tenant_id: TenantId,
    bundle_prefix: &str,
    raw: &str,
    version: Option<&str>,
  ) -> WorkerResult<Self> {
    let prefix = normalize_fn_module_path(bundle_prefix).map_err(|err| {
      WorkerErr::InvalidPath(format!("invalid path `{bundle_prefix}`: {err}").into())
    })?;
    let full = normalize_fn_module_path(raw)
      .map_err(|err| WorkerErr::InvalidPath(format!("invalid path `{raw}`: {err}").into()))?;
    let sub_path = if full == prefix {
      String::from("/")
    } else if let Some(rest) = full.strip_prefix(&prefix) {
      if let Some(after) = rest.strip_prefix('/') {
        format!("/{after}")
      } else {
        return Err(WorkerErr::InvalidPath(
          format!("path `{raw}` does not match bundle `{bundle_prefix}`").into(),
        ));
      }
    } else {
      return Err(WorkerErr::InvalidPath(
        format!("path `{raw}` does not match bundle `{bundle_prefix}`").into(),
      ));
    };
    Ok(Self {
      tenant_id,
      module: prefix.into_boxed_str(),
      sub_path: sub_path.into_boxed_str(),
      version: version.map(Box::from),
    })
  }

  /// Returns the canonical object-storage key prefix for this worker artifact.
  pub fn obj_key(&self) -> String {
    match &self.version {
      Some(ver) => format!("worker/{}/{}/@{ver}", self.tenant_id, self.module),
      None => format!("worker/{}/{}", self.tenant_id, self.module),
    }
  }
}
