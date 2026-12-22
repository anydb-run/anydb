//! Path-based worker addressing supporting single modules and bundle subpaths.

use anydb_spi_tenant::TenantId;

use crate::error::{WorkerErr, WorkerResult};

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
    let module = normalize_rel(raw)?;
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
    let prefix = normalize_rel(bundle_prefix)?;
    let full = normalize_rel(raw)?;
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

fn normalize_rel(raw: &str) -> WorkerResult<String> {
  let trimmed = raw.trim().trim_matches('/');
  if trimmed.is_empty() {
    return Err(WorkerErr::InvalidPath(Box::from("empty path")));
  }
  let mut seg_li = Vec::new();
  for seg in trimmed.split('/') {
    if seg.is_empty()
      || seg == "."
      || seg == ".."
      || seg.bytes().any(|b| b < 0x20 || b == 0x7f || b == b'\\')
    {
      return Err(WorkerErr::InvalidPath(
        format!("invalid segment in `{raw}`").into(),
      ));
    }
    seg_li.push(seg);
  }
  Ok(seg_li.join("/"))
}
