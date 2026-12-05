//! Engine identifiers and multi-engine TiKV API v2 keyspace partitioning.

use core::fmt;

use hipstr::LocalHipStr;
use strum::EnumIter;

use crate::error::{Error, Result};

/// Maximum byte length of a configured `keyspace_prefix`.
///
/// PD 9 enforces `^[-A-Za-z0-9_]{1,20}$` on a keyspace name. The longest
/// engine suffix is `_mariadb` (8 bytes), so a 12-byte prefix keeps every
/// generated `<prefix>_<suffix>` name within the 20-byte limit.
pub(crate) const MAX_KEYSPACE_PREFIX_LEN: usize = 12;

/// Maximum byte length of a PD 9 keyspace name.
pub(crate) const MAX_KEYSPACE_NAME_LEN: usize = 20;

/// Default instance keyspace prefix when unset in configuration.
pub const DEFAULT_KEYSPACE_PREFIX: &str = "anydb";

/// Concrete database engine modules supported by anydb.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, EnumIter)]
#[repr(u8)]
pub enum EngineKind {
  /// PostgreSQL wire and SQL engine (`5432`).
  Pg = 0,
  /// MariaDB / MySQL wire and SQL engine (`3306`).
  MariaDb = 1,
  /// Oracle (IvorySQL semantics + TNS Thin) engine (`1521`).
  Oracle = 2,
  /// Valkey / Redis RESP engine (`6379`).
  Valkey = 3,
}

impl EngineKind {
  /// All engine variants in canonical registration order.
  pub const ALL: [Self; 4] = [Self::Pg, Self::MariaDb, Self::Oracle, Self::Valkey];

  /// Canonical lowercase engine identifier and keyspace suffix.
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Pg => "pg",
      Self::MariaDb => "mariadb",
      Self::Oracle => "oracle",
      Self::Valkey => "valkey",
    }
  }

  /// TiKV API v2 keyspace suffix for this engine.
  #[inline]
  #[must_use]
  pub const fn keyspace_suffix(self) -> &'static str {
    self.as_str()
  }

  /// Default TCP listener port assigned to this engine protocol.
  #[inline]
  #[must_use]
  pub const fn default_port(self) -> u16 {
    match self {
      Self::Pg => 5432,
      Self::MariaDb => 3306,
      Self::Oracle => 1521,
      Self::Valkey => 6379,
    }
  }

  /// Whether this engine executes SQL statements through `sql/plan` and `sql/exec`.
  #[inline]
  #[must_use]
  pub const fn is_sql(self) -> bool {
    !matches!(self, Self::Valkey)
  }

  /// Parses an engine name or common ecosystem alias (case-insensitive).
  #[must_use]
  pub fn from_name(raw: &str) -> Option<Self> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("pg")
      || trimmed.eq_ignore_ascii_case("postgres")
      || trimmed.eq_ignore_ascii_case("postgresql")
    {
      return Some(Self::Pg);
    }
    if trimmed.eq_ignore_ascii_case("mariadb") || trimmed.eq_ignore_ascii_case("mysql") {
      return Some(Self::MariaDb);
    }
    if trimmed.eq_ignore_ascii_case("oracle") || trimmed.eq_ignore_ascii_case("ivorysql") {
      return Some(Self::Oracle);
    }
    if trimmed.eq_ignore_ascii_case("valkey") || trimmed.eq_ignore_ascii_case("redis") {
      return Some(Self::Valkey);
    }
    None
  }

  /// Restores the engine from its `repr(u8)` discriminant.
  #[inline]
  #[must_use]
  pub const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      0 => Some(Self::Pg),
      1 => Some(Self::MariaDb),
      2 => Some(Self::Oracle),
      3 => Some(Self::Valkey),
      _ => None,
    }
  }
}

impl fmt::Display for EngineKind {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

/// Logical slot inside one TiKV cluster for an anydb deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyspaceSlot {
  /// Cluster control plane (`<prefix>_sys`): tenants, timeouts, quotas, billing rollup.
  Sys,
  /// Dedicated engine data plane (`<prefix>_{pg,mariadb,oracle,valkey}`).
  Engine(EngineKind),
}

impl KeyspaceSlot {
  /// Suffix appended after `{prefix}_`.
  #[inline]
  #[must_use]
  pub const fn suffix(self) -> &'static str {
    match self {
      Self::Sys => "sys",
      Self::Engine(kind) => kind.keyspace_suffix(),
    }
  }
}

/// Validated `keyspace_prefix` resolving into `<prefix>_sys` and per-engine keyspaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceLayout {
  prefix: LocalHipStr<'static>,
}

impl Default for KeyspaceLayout {
  #[inline]
  fn default() -> Self {
    Self {
      prefix: LocalHipStr::borrowed(DEFAULT_KEYSPACE_PREFIX),
    }
  }
}

impl KeyspaceLayout {
  /// Validates a `keyspace_prefix` (`1..=12` ASCII alphanumeric, `_` or `-` bytes).
  pub fn new(prefix: &str) -> Result<Self> {
    if prefix.is_empty() || prefix.len() > MAX_KEYSPACE_PREFIX_LEN {
      return Err(Error::Scope(
        "keyspace_prefix must be between 1 and 12 bytes",
      ));
    }
    if !prefix
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
      return Err(Error::Scope(
        "keyspace_prefix may only contain ASCII alphanumeric, '_' or '-'",
      ));
    }
    Ok(Self {
      prefix: LocalHipStr::from(prefix),
    })
  }

  /// Configured prefix string.
  #[inline]
  #[must_use]
  pub fn prefix(&self) -> &str {
    self.prefix.as_str()
  }

  /// Resolves the PD keyspace name for a given slot.
  ///
  /// Every legal name fits the inline capacity, so building it never allocates.
  #[must_use]
  pub fn name_for(&self, slot: KeyspaceSlot) -> LocalHipStr<'static> {
    let suffix = slot.suffix();
    let mut name = LocalHipStr::with_capacity(self.prefix.len() + 1 + suffix.len());
    name.push_str(self.prefix.as_str());
    name.push('_');
    name.push_str(suffix);
    name
  }

  /// Resolves the control-plane keyspace name `<prefix>_sys`.
  #[inline]
  #[must_use]
  pub fn sys_name(&self) -> LocalHipStr<'static> {
    self.name_for(KeyspaceSlot::Sys)
  }

  /// Resolves an engine data-plane keyspace name `<prefix>_<engine>`.
  #[inline]
  #[must_use]
  pub fn engine_name(&self, kind: EngineKind) -> LocalHipStr<'static> {
    self.name_for(KeyspaceSlot::Engine(kind))
  }
}
