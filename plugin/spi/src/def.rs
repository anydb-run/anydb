//! Declarative extension descriptors mirrored from PostgreSQL catalogs.
//!
//! These types describe extension metadata (manifest, GUCs and index access
//! methods) without owning any mutable execution state, so they can be cloned
//! cheaply into catalog snapshots. The SQL-facing subset lives in `engine/spi`
//! and is re-exported from the plugin SPI crate root.

use std::borrow::Cow;

use crate::name::NameFold;

/// Extension metadata mirroring a PostgreSQL `.control` manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginManifest {
  /// Canonical PostgreSQL extension name (`pg_extension.extname`).
  pub name: String,
  /// Default installed version when `VERSION` is omitted.
  pub default_version: String,
  /// Human-readable description shown in `pg_available_extensions`.
  pub comment: String,
  /// Whether objects may move across schemas via `ALTER EXTENSION ... SET SCHEMA`.
  pub relocatable: bool,
  /// Whether superuser privilege is required unless marked trusted.
  pub superuser: bool,
  /// Default target schema when `SCHEMA` is omitted in `CREATE EXTENSION`.
  pub schema: Option<String>,
  /// Required prerequisite extension names installed automatically under `CASCADE`.
  pub require_li: Vec<String>,
  /// Shared library pathname for C/pgrx extensions (`$libdir/...`).
  pub module_pathname: Option<String>,
  /// Cargo feature flag providing this built-in plugin when statically linked.
  pub feature_name: Option<&'static str>,
}

impl PluginManifest {
  /// Builds a minimal relocatable extension manifest suitable for custom Rust plugins.
  pub fn simple(
    name: impl Into<String>,
    default_version: impl Into<String>,
    comment: impl Into<String>,
  ) -> Self {
    Self {
      name: name.into(),
      default_version: default_version.into(),
      comment: comment.into(),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: None,
    }
  }
}

/// Custom GUC configuration variable registered by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginGucDef {
  /// Qualified name such as `pg_trgm.similarity_threshold`.
  pub name: Cow<'static, str>,
  /// Initial text representation.
  pub default_val: Cow<'static, str>,
  /// Short description.
  pub short_desc: Cow<'static, str>,
}

impl PluginGucDef {
  /// Builds a GUC definition from static literals.
  #[must_use]
  pub const fn static_def(
    name: &'static str,
    default_val: &'static str,
    short_desc: &'static str,
  ) -> Self {
    Self {
      name: Cow::Borrowed(name),
      default_val: Cow::Borrowed(default_val),
      short_desc: Cow::Borrowed(short_desc),
    }
  }
}

/// Custom index access method / operator class exported by an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginIndexAmDef {
  /// Access method name (e.g. `hnsw`, `gin`, `gist`).
  pub name: Cow<'static, str>,
  /// Operator class names registered for this access method.
  pub opclass_li: Cow<'static, [Cow<'static, str>]>,
}

impl PluginIndexAmDef {
  /// Builds an access-method definition from a static operator-class table.
  #[must_use]
  pub const fn static_def(name: &'static str, opclass_li: &'static [Cow<'static, str>]) -> Self {
    Self {
      name: Cow::Borrowed(name),
      opclass_li: Cow::Borrowed(opclass_li),
    }
  }
}

/// Returns `name` lower-cased without allocating when it is already ASCII lower case.
#[inline]
pub fn ascii_lower(name: &str) -> Cow<'_, str> {
  if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
    Cow::Owned(name.to_ascii_lowercase())
  } else {
    Cow::Borrowed(name)
  }
}

/// Normalizes common PostgreSQL extension naming variations (`uuid_ossp` -> `uuid-ossp` etc.).
///
/// Registry lookups use [`NameFold`] directly; this owned helper remains for
/// catalog records and callers outside the SPI hot path.
pub fn normalize_ext_name(name: &str) -> String {
  NameFold::canonical(name).as_str().to_owned()
}
