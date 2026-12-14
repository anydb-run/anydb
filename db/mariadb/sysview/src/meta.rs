//! Canonical character-set, collation, and storage-engine metadata.
//!
//! Single authoritative registry shared across `information_schema` tables,
//! `SHOW CHARACTER SET` / `SHOW COLLATION` / `SHOW ENGINES`, and session
//! character-set/collation validation.

/// Canonical descriptor of one MariaDB character set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CharsetSpec {
  /// Character-set name.
  pub name: &'static str,
  /// Default collation belonging to this character set.
  pub default_collation: &'static str,
  /// Human-readable description reported in catalog views.
  pub description: &'static str,
  /// Maximum encoded byte length per character.
  pub maxlen: u64,
}

/// Canonical descriptor of one MariaDB collation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollationSpec {
  /// Collation name.
  pub name: &'static str,
  /// Owning character-set name.
  pub charset: &'static str,
  /// Wire / MySQL collation numeric identifier.
  pub id: u64,
  /// Whether this collation is the default for `charset`.
  pub is_default: bool,
  /// Number of memory passes required when comparing keys.
  pub sortlen: u64,
}

/// Canonical descriptor of one storage engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineSpec {
  /// Engine name (`InnoDB`, `MyISAM`, ...).
  pub name: &'static str,
  /// Support status (`DEFAULT`, `YES`, ...).
  pub support: &'static str,
  /// Engine summary reported in `ENGINES` and `PLUGINS`.
  pub comment: &'static str,
  /// Whether the engine provides ACID transactions, XA, and savepoints.
  pub transactions: bool,
}

/// Supported character sets in canonical declaration order.
pub const CHARSET_SPEC_LI: [CharsetSpec; 5] = [
  CharsetSpec {
    name: "utf8mb4",
    default_collation: "utf8mb4_general_ci",
    description: "UTF-8 Unicode",
    maxlen: 4,
  },
  CharsetSpec {
    name: "utf8mb3",
    default_collation: "utf8mb3_general_ci",
    description: "UTF-8 Unicode",
    maxlen: 3,
  },
  CharsetSpec {
    name: "latin1",
    default_collation: "latin1_swedish_ci",
    description: "cp1252 West European",
    maxlen: 1,
  },
  CharsetSpec {
    name: "ascii",
    default_collation: "ascii_general_ci",
    description: "US ASCII",
    maxlen: 1,
  },
  CharsetSpec {
    name: "binary",
    default_collation: "binary",
    description: "Binary pseudo charset",
    maxlen: 1,
  },
];

/// Supported collations.
///
/// Indices `0..=5` preserve compatibility with dehydrated session overlays.
pub const COLLATION_SPEC_LI: [CollationSpec; 12] = [
  CollationSpec {
    name: "utf8mb4_general_ci",
    charset: "utf8mb4",
    id: 45,
    is_default: true,
    sortlen: 1,
  },
  CollationSpec {
    name: "utf8mb4_bin",
    charset: "utf8mb4",
    id: 46,
    is_default: false,
    sortlen: 1,
  },
  CollationSpec {
    name: "utf8mb4_unicode_ci",
    charset: "utf8mb4",
    id: 224,
    is_default: false,
    sortlen: 1,
  },
  CollationSpec {
    name: "latin1_swedish_ci",
    charset: "latin1",
    id: 8,
    is_default: true,
    sortlen: 1,
  },
  CollationSpec {
    name: "ascii_general_ci",
    charset: "ascii",
    id: 65,
    is_default: true,
    sortlen: 1,
  },
  CollationSpec {
    name: "binary",
    charset: "binary",
    id: 63,
    is_default: true,
    sortlen: 1,
  },
  CollationSpec {
    name: "utf8mb4_0900_ai_ci",
    charset: "utf8mb4",
    id: 255,
    is_default: false,
    sortlen: 1,
  },
  CollationSpec {
    name: "utf8mb3_general_ci",
    charset: "utf8mb3",
    id: 33,
    is_default: true,
    sortlen: 1,
  },
  CollationSpec {
    name: "utf8mb3_bin",
    charset: "utf8mb3",
    id: 83,
    is_default: false,
    sortlen: 1,
  },
  CollationSpec {
    name: "utf8mb3_unicode_ci",
    charset: "utf8mb3",
    id: 192,
    is_default: false,
    sortlen: 1,
  },
  CollationSpec {
    name: "latin1_bin",
    charset: "latin1",
    id: 47,
    is_default: false,
    sortlen: 1,
  },
  CollationSpec {
    name: "ascii_bin",
    charset: "ascii",
    id: 66,
    is_default: false,
    sortlen: 1,
  },
];

/// Storage engines advertised through `INFORMATION_SCHEMA.ENGINES`,
/// `INFORMATION_SCHEMA.PLUGINS`, and `SHOW ENGINES`.
pub const ENGINE_SPEC_LI: [EngineSpec; 6] = [
  EngineSpec {
    name: "InnoDB",
    support: "DEFAULT",
    comment: "Supports transactions, row-level locking, and foreign keys",
    transactions: true,
  },
  EngineSpec {
    name: "Aria",
    support: "YES",
    comment: "Crash-safe tables with MyISAM heritage",
    transactions: false,
  },
  EngineSpec {
    name: "MyISAM",
    support: "YES",
    comment: "Non-transactional engine with good performance",
    transactions: false,
  },
  EngineSpec {
    name: "MEMORY",
    support: "YES",
    comment: "Hash based, stored in memory",
    transactions: false,
  },
  EngineSpec {
    name: "CSV",
    support: "YES",
    comment: "CSV storage engine",
    transactions: false,
  },
  EngineSpec {
    name: "BLACKHOLE",
    support: "YES",
    comment: "/dev/null storage engine",
    transactions: false,
  },
];

/// Normalizes legacy `utf8` charset alias onto `utf8mb3`.
#[must_use]
pub fn canonical_charset(raw: &str) -> &str {
  if raw.eq_ignore_ascii_case("utf8") {
    "utf8mb3"
  } else {
    raw
  }
}

/// Normalizes legacy `utf8_*` collation aliases onto `utf8mb3_*`.
#[must_use]
pub fn canonical_collation(raw: &str) -> &str {
  if raw.eq_ignore_ascii_case("utf8_general_ci") {
    "utf8mb3_general_ci"
  } else if raw.eq_ignore_ascii_case("utf8_bin") {
    "utf8mb3_bin"
  } else if raw.eq_ignore_ascii_case("utf8_unicode_ci") {
    "utf8mb3_unicode_ci"
  } else {
    raw
  }
}
