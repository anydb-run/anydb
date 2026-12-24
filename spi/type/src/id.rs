//! Core strongly-typed identifiers, engine masks, and HLC timestamp newtypes.

use core::{
  fmt,
  num::NonZeroU64,
  ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not},
};

use hlc_clock::HlcTs;

use crate::error::{TypeErr, TypeResult};

/// Identifier of one tenant container; root tenant is always `1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct TenantId(NonZeroU64);

impl TenantId {
  /// Root tenant identifier.
  pub const ROOT: Self = Self(NonZeroU64::MIN);

  /// Wraps a non-zero identifier.
  #[inline]
  pub const fn new(raw: u64) -> Option<Self> {
    match NonZeroU64::new(raw) {
      Some(id) => Some(Self(id)),
      None => None,
    }
  }

  /// Wraps an already validated non-zero identifier.
  #[inline]
  pub const fn from_nonzero(raw: NonZeroU64) -> Self {
    Self(raw)
  }

  /// Returns the raw identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0.get()
  }

  /// Returns the non-zero identifier.
  #[inline]
  pub const fn nonzero(self) -> NonZeroU64 {
    self.0
  }

  /// Whether this is the root tenant.
  #[inline]
  pub const fn is_root(self) -> bool {
    self.0.get() == Self::ROOT.0.get()
  }
}

impl Default for TenantId {
  #[inline]
  fn default() -> Self {
    Self::ROOT
  }
}

impl fmt::Display for TenantId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0.get(), f)
  }
}

impl From<TenantId> for u64 {
  #[inline]
  fn from(value: TenantId) -> Self {
    value.get()
  }
}

macro_rules! define_nonzero_id {
  ($name:ident, $doc:literal) => {
    #[doc = $doc]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    #[repr(transparent)]
    pub struct $name(NonZeroU64);

    impl $name {
      /// Wraps a non-zero identifier.
      #[inline]
      pub const fn new(raw: u64) -> Option<Self> {
        match NonZeroU64::new(raw) {
          Some(id) => Some(Self(id)),
          None => None,
        }
      }

      /// Wraps an already validated non-zero identifier.
      #[inline]
      pub const fn from_nonzero(raw: NonZeroU64) -> Self {
        Self(raw)
      }

      /// Returns the raw identifier.
      #[inline]
      pub const fn get(self) -> u64 {
        self.0.get()
      }

      /// Returns the non-zero identifier.
      #[inline]
      pub const fn nonzero(self) -> NonZeroU64 {
        self.0
      }
    }

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0.get(), f)
      }
    }

    impl From<$name> for u64 {
      #[inline]
      fn from(value: $name) -> Self {
        value.get()
      }
    }
  };
}

define_nonzero_id!(
  PrincipalId,
  "Stable tenant-local login principal identifier."
);
define_nonzero_id!(
  ResourceId,
  "Global logical resource identifier, also used as bucket id."
);
define_nonzero_id!(
  CredentialId,
  "Stable identifier of one protocol credential binding."
);
define_nonzero_id!(JobId, "Stable identifier of one scheduled or async job.");
define_nonzero_id!(
  UserOrgId,
  "Non-zero org identifier representing a real user organization."
);

impl UserOrgId {
  /// Converts to the raw catalog [`OrgId`].
  #[inline]
  pub const fn org_id(self) -> OrgId {
    OrgId::new(self.0.get())
  }
}

impl From<UserOrgId> for OrgId {
  #[inline]
  fn from(value: UserOrgId) -> Self {
    value.org_id()
  }
}

macro_rules! define_raw_id {
  ($name:ident, $raw:ty, $doc:literal) => {
    #[doc = $doc]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
    #[repr(transparent)]
    pub struct $name(pub $raw);

    impl $name {
      /// Wraps a raw identifier without validation.
      #[inline]
      pub const fn new(raw: $raw) -> Self {
        Self(raw)
      }

      /// Returns the raw identifier.
      #[inline]
      pub const fn get(self) -> $raw {
        self.0
      }
    }

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
      }
    }

    impl From<$raw> for $name {
      #[inline]
      fn from(raw: $raw) -> Self {
        Self(raw)
      }
    }

    impl From<$name> for $raw {
      #[inline]
      fn from(value: $name) -> Self {
        value.0
      }
    }
  };
}

define_raw_id!(
  OrgId,
  u64,
  "Org identifier in the OrgId -> DatabaseId -> SchemaId -> TableId hierarchy; zero is system."
);
define_raw_id!(DatabaseId, u64, "Database identifier inside an org.");
define_raw_id!(SchemaId, u64, "Schema identifier inside a database.");
define_raw_id!(
  TableId,
  u64,
  "Logical table identifier inside a schema; `0..=4095` are static catalog tables."
);
define_raw_id!(ColId, u32, "Column identifier inside a table schema.");
define_raw_id!(IndexId, u64, "Secondary index identifier.");
define_raw_id!(PartitionId, u64, "Table partition identifier.");
define_raw_id!(ShardId, u64, "KV or storage shard identifier.");
define_raw_id!(NodeId, u64, "Cluster node identifier.");
define_raw_id!(PoolId, u32, "Storage pool identifier.");
define_raw_id!(SetId, u32, "Replica or placement set identifier.");
define_raw_id!(Epoch, u64, "Monotonic lease or fencing epoch.");
define_raw_id!(TopoVer, u64, "Monotonic contiguous cluster topology commit version.");
define_raw_id!(SchemaVer, u64, "Monotonic schema version number.");
define_raw_id!(
  DeadlineMs,
  u64,
  "Monotonic runtime deadline in milliseconds (`hio_exec::try_now_ms()` domain)."
);

impl TableId {
  /// Highest reserved static catalog table identifier (inclusive).
  pub const STATIC_MAX: u64 = 4095;
  /// Lowest user-allocated table identifier (inclusive).
  pub const USER_MIN: u64 = 4096;

  /// Whether this identifier falls in the reserved static catalog range.
  #[inline]
  pub const fn is_static(self) -> bool {
    self.0 <= Self::STATIC_MAX
  }
}

/// Open engine identifier.
///
/// Built-in engines occupy `0..32`; third-party engines may use any value `>= 32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct EngineId(u16);

impl EngineId {
  /// PostgreSQL engine.
  pub const PG: Self = Self(0);
  /// MariaDB engine.
  pub const MARIADB: Self = Self(1);
  /// Oracle engine.
  pub const ORACLE: Self = Self(2);
  /// Valkey engine.
  pub const VALKEY: Self = Self(3);
  /// S3 object storage engine.
  pub const S3: Self = Self(4);
  /// Worker engine.
  pub const WORKER: Self = Self(5);
  /// Internal control plane engine.
  pub const SYS: Self = Self(6);
  /// Cron scheduler engine.
  pub const CRON: Self = Self(7);
  /// Authoritative DNS engine.
  pub const DNS: Self = Self(8);
  /// Cloud mail engine.
  pub const MAIL: Self = Self(9);
  /// Core SQL and KV engines registered by default.
  pub const CORE: [Self; 4] = [Self::PG, Self::MARIADB, Self::ORACLE, Self::VALKEY];
  /// First identifier reserved for open third-party engines.
  pub const OPEN_MIN: u16 = 32;
  /// Maximum engine identifier registerable in the 64-bit capability mask.
  pub const REGISTER_MAX: u16 = 63;

  /// Wraps a raw engine identifier.
  #[inline]
  pub const fn new(raw: u16) -> Self {
    Self(raw)
  }

  /// Returns the raw engine identifier.
  #[inline]
  pub const fn get(self) -> u16 {
    self.0
  }

  /// Canonical lowercase name for built-in engines.
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> Option<&'static str> {
    match self.0 {
      0 => Some("pg"),
      1 => Some("mariadb"),
      2 => Some("oracle"),
      3 => Some("valkey"),
      4 => Some("s3"),
      5 => Some("worker"),
      6 => Some("sys"),
      7 => Some("cron"),
      8 => Some("dns"),
      9 => Some("mail"),
      _ => None,
    }
  }

  /// Keyspace slot suffix for built-in engines, or `"open"` for third-party engines.
  #[inline]
  #[must_use]
  pub const fn keyspace_suffix(self) -> &'static str {
    match self.as_str() {
      Some(name) => name,
      None => "open",
    }
  }

  /// Default TCP listener port for protocol engines that own one.
  #[inline]
  #[must_use]
  pub const fn default_port(self) -> Option<u16> {
    match self.0 {
      0 => Some(5432),
      1 => Some(3306),
      2 => Some(1521),
      3 => Some(6379),
      _ => None,
    }
  }

  /// Parses an engine name or ecosystem alias (case-insensitive).
  #[must_use]
  pub fn from_name(raw: &str) -> Option<Self> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("pg")
      || trimmed.eq_ignore_ascii_case("postgres")
      || trimmed.eq_ignore_ascii_case("postgresql")
    {
      return Some(Self::PG);
    }
    if trimmed.eq_ignore_ascii_case("mariadb") || trimmed.eq_ignore_ascii_case("mysql") {
      return Some(Self::MARIADB);
    }
    if trimmed.eq_ignore_ascii_case("oracle") || trimmed.eq_ignore_ascii_case("ivorysql") {
      return Some(Self::ORACLE);
    }
    if trimmed.eq_ignore_ascii_case("valkey") || trimmed.eq_ignore_ascii_case("redis") {
      return Some(Self::VALKEY);
    }
    if trimmed.eq_ignore_ascii_case("s3") {
      return Some(Self::S3);
    }
    if trimmed.eq_ignore_ascii_case("worker") {
      return Some(Self::WORKER);
    }
    if trimmed.eq_ignore_ascii_case("sys") {
      return Some(Self::SYS);
    }
    if trimmed.eq_ignore_ascii_case("cron") {
      return Some(Self::CRON);
    }
    if trimmed.eq_ignore_ascii_case("dns") {
      return Some(Self::DNS);
    }
    if trimmed.eq_ignore_ascii_case("mail") {
      return Some(Self::MAIL);
    }
    None
  }

  /// Whether this identifier belongs to the built-in range `0..32`.
  #[inline]
  pub const fn is_builtin(self) -> bool {
    self.0 < Self::OPEN_MIN
  }

  /// Whether this identifier belongs to the open third-party range `>= 32`.
  #[inline]
  pub const fn is_open(self) -> bool {
    self.0 >= Self::OPEN_MIN
  }

  /// Whether this identifier fits in the 64-bit capability bitmask (`0..64`).
  #[inline]
  pub const fn is_registerable(self) -> bool {
    self.0 <= Self::REGISTER_MAX
  }
}

impl Default for EngineId {
  #[inline]
  fn default() -> Self {
    Self::PG
  }
}

impl fmt::Display for EngineId {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0, f)
  }
}

/// Bit set of engines addressed by tenant gates and trigger rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct EngineMask(u64);

impl EngineMask {
  /// Empty mask.
  pub const EMPTY: Self = Self(0);
  /// Every bit set.
  pub const ALL: Self = Self(u64::MAX);

  /// Builds one-bit mask for `engine`, returning `None` for ids outside `0..64`.
  #[inline]
  pub const fn one(engine: EngineId) -> Option<Self> {
    if engine.get() >= 64 {
      None
    } else {
      Some(Self(1u64 << engine.get()))
    }
  }

  /// Builds a mask from raw bits.
  #[inline]
  pub const fn from_raw(raw: u64) -> Self {
    Self(raw)
  }

  /// Returns raw bits.
  #[inline]
  pub const fn raw(self) -> u64 {
    self.0
  }

  /// Whether `engine` is included.
  #[inline]
  pub const fn contains(self, engine: EngineId) -> bool {
    match Self::one(engine) {
      Some(bit) => self.0 & bit.0 != 0,
      None => false,
    }
  }

  /// Inserts `engine` into the mask, failing explicitly when `engine.get() >= 64`.
  #[inline]
  pub fn insert(&mut self, engine: EngineId) -> TypeResult<()> {
    let Some(bit) = Self::one(engine) else {
      return Err(TypeErr::InvalidId("engine"));
    };
    self.0 |= bit.0;
    Ok(())
  }

  /// Removes `engine` from the mask, failing explicitly when `engine.get() >= 64`.
  #[inline]
  pub fn remove(&mut self, engine: EngineId) -> TypeResult<()> {
    let Some(bit) = Self::one(engine) else {
      return Err(TypeErr::InvalidId("engine"));
    };
    self.0 &= !bit.0;
    Ok(())
  }

  /// Whether no bit is set.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Union of two masks.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Intersection of two masks.
  #[inline]
  pub const fn intersect(self, other: Self) -> Self {
    Self(self.0 & other.0)
  }
}

impl Default for EngineMask {
  #[inline]
  fn default() -> Self {
    Self::ALL
  }
}

impl BitAnd for EngineMask {
  type Output = Self;

  #[inline]
  fn bitand(self, rhs: Self) -> Self::Output {
    Self(self.0 & rhs.0)
  }
}

impl BitAndAssign for EngineMask {
  #[inline]
  fn bitand_assign(&mut self, rhs: Self) {
    self.0 &= rhs.0;
  }
}

impl BitOr for EngineMask {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self::Output {
    Self(self.0 | rhs.0)
  }
}

impl BitOrAssign for EngineMask {
  #[inline]
  fn bitor_assign(&mut self, rhs: Self) {
    self.0 |= rhs.0;
  }
}

impl BitXor for EngineMask {
  type Output = Self;

  #[inline]
  fn bitxor(self, rhs: Self) -> Self::Output {
    Self(self.0 ^ rhs.0)
  }
}

impl BitXorAssign for EngineMask {
  #[inline]
  fn bitxor_assign(&mut self, rhs: Self) {
    self.0 ^= rhs.0;
  }
}

impl Not for EngineMask {
  type Output = Self;

  #[inline]
  fn not(self) -> Self::Output {
    Self(!self.0)
  }
}

macro_rules! define_hlc_ts {
  ($name:ident, $doc:literal) => {
    #[doc = $doc]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    #[repr(transparent)]
    pub struct $name(HlcTs);

    impl $name {
      /// Wraps an HLC timestamp.
      #[inline]
      pub const fn new(ts: HlcTs) -> Self {
        Self(ts)
      }

      /// Constructs from physical milliseconds and logical counter.
      #[inline]
      pub const fn from_part(physical_ms: u64, logical: u32) -> Self {
        Self(HlcTs::new(physical_ms, logical))
      }

      /// Returns the wrapped HLC timestamp.
      #[inline]
      pub const fn get(self) -> HlcTs {
        self.0
      }
    }

    impl From<HlcTs> for $name {
      #[inline]
      fn from(ts: HlcTs) -> Self {
        Self(ts)
      }
    }

    impl From<$name> for HlcTs {
      #[inline]
      fn from(value: $name) -> Self {
        value.0
      }
    }
  };
}

define_hlc_ts!(Tso, "Logical read or snapshot timestamp backed by HLC.");
define_hlc_ts!(CommitTs, "Authoritative transaction commit timestamp backed by HLC.");
