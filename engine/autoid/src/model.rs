//! Configuration, cache key and identifier domains of the auto-increment layer.

use anydb_base::{EngineKind, biject64};
use anydb_catalog::AUTOID_KIND_COLUMN;

use crate::error::{AutoIdErr, Result};

/// Default number of resident auto-increment windows per core.
const DEFAULT_MAX_ENTRY: usize = 65_536;
/// Default idle lifetime of one cached window.
const DEFAULT_TTL_MS: u64 = 60_000;
/// Default first prefetch step.
const DEFAULT_MIN_STEP: u64 = 8;
/// Default largest step of a 64-bit sequence.
const DEFAULT_MAX_STEP: u64 = 32_768;
/// Default largest step of a 32-bit sequence.
const DEFAULT_MAX_STEP_I32: u64 = 4_096;

/// Tuning of one [`crate::BoundedAutoIdCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutoIdCfg {
  /// Hard upper bound on resident windows.
  pub max_entry: usize,
  /// Idle lifetime shared by the cache entry and the step observation window.
  pub ttl_ms: u64,
  /// First step of a cold window.
  pub min_step: u64,
  /// Largest step of a 64-bit sequence.
  pub max_step: u64,
  /// Largest step of a 32-bit sequence.
  pub max_step_i32: u64,
}

impl Default for AutoIdCfg {
  fn default() -> Self {
    Self {
      max_entry: DEFAULT_MAX_ENTRY,
      ttl_ms: DEFAULT_TTL_MS,
      min_step: DEFAULT_MIN_STEP,
      max_step: DEFAULT_MAX_STEP,
      max_step_i32: DEFAULT_MAX_STEP_I32,
    }
  }
}

impl AutoIdCfg {
  /// Rejects values that would break the bounded-cache or step invariants.
  pub fn validate(self) -> Result<()> {
    if self.max_entry == 0 || self.max_entry >= u32::MAX as usize {
      return Err(AutoIdErr::Capacity {
        cap: self.max_entry,
      });
    }
    if self.ttl_ms == 0 {
      return Err(AutoIdErr::Config {
        reason: "ttl_ms must be positive",
      });
    }
    if self.min_step == 0 {
      return Err(AutoIdErr::Config {
        reason: "min_step must be positive",
      });
    }
    if self.max_step < self.min_step || self.max_step_i32 < self.min_step {
      return Err(AutoIdErr::Config {
        reason: "max_step must not be below min_step",
      });
    }
    if self.max_step > i64::MAX as u64 || self.max_step_i32 > i32::MAX as u64 {
      return Err(AutoIdErr::Config {
        reason: "max_step must fit its identifier width",
      });
    }
    Ok(())
  }
}

/// Identity of one independent auto-increment sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AutoIdKey {
  /// Org owning the sequence.
  pub(crate) org_id: u64,
  /// Database owning the sequence.
  pub(crate) db_id: u64,
  /// Domain tag (`AUTOID_KIND_COLUMN` or `AutoIdKind::tag()`).
  pub(crate) kind: u8,
  /// Primary object identifier inside the domain (full 64-bit).
  pub(crate) object_id: u64,
  /// Sub-object identifier inside the object.
  pub(crate) sub_id: u64,
}

impl AutoIdKey {
  /// Org owning the sequence.
  #[inline]
  pub const fn org_id(self) -> u64 {
    self.org_id
  }

  /// Database owning the sequence.
  #[inline]
  pub const fn db_id(self) -> u64 {
    self.db_id
  }

  /// Domain tag of the sequence.
  #[inline]
  pub const fn kind(self) -> u8 {
    self.kind
  }

  /// Primary 64-bit object identifier inside the domain.
  #[inline]
  pub const fn object_id(self) -> u64 {
    self.object_id
  }

  /// Sub-object identifier inside the object.
  #[inline]
  pub const fn sub_id(self) -> u64 {
    self.sub_id
  }

  /// Rebuilds one key from the raw `(org, db, kind, object_id, sub_id)` 5-tuple.
  ///
  /// Used by CDC invalidation to reconstruct the exact resident key from a
  /// decoded `SYS_AUTOID` row key.
  #[inline]
  pub const fn from_raw(org_id: u64, db_id: u64, kind: u8, object_id: u64, sub_id: u64) -> Self {
    Self {
      org_id,
      db_id,
      kind,
      object_id,
      sub_id,
    }
  }

  /// Whether this key belongs to a user column or SQL sequence domain.
  #[inline]
  pub const fn is_column(self) -> bool {
    self.kind == AUTOID_KIND_COLUMN
  }

  /// Logical table id of a user column sequence.
  #[inline]
  pub const fn column_table_id(self) -> u64 {
    self.object_id
  }

  /// Builds the key of one scoped domain sequence `(org, db, kind, object_id, sub_id)`.
  #[inline]
  pub const fn domain(
    kind: AutoIdKind,
    org_id: u64,
    db_id: u64,
    object_id: u64,
    sub_id: u64,
  ) -> Self {
    Self {
      org_id,
      db_id,
      kind: kind.tag(),
      object_id,
      sub_id,
    }
  }

  /// Builds the key of one cluster-wide system identifier domain.
  #[inline]
  pub const fn system(kind: AutoIdKind, org_id: u64, db_id: u64) -> Self {
    Self::domain(kind, org_id, db_id, 0, 0)
  }

  /// Builds the key of one role sequence scoped to `(org, engine)`.
  ///
  /// Roles never share a watermark across engines: PostgreSQL, MariaDB,
  /// Oracle and Valkey keep independent role namespaces inside one org.
  /// `db_id` stays zero, so `DROP DATABASE` over `DatabaseId(1..)` cannot
  /// erase a role watermark.
  #[inline]
  pub const fn role(org_id: u64, engine: EngineKind) -> Self {
    Self::domain(AutoIdKind::Role, org_id, 0, engine as u64, 0)
  }

  /// Builds the key of one user `(table, column)` identity sequence.
  ///
  /// Supports the full 64-bit `table_id` without truncation and isolates the
  /// user column domain (`AUTOID_KIND_COLUMN`) from every system and subsystem
  /// domain.
  #[inline]
  pub const fn column(org_id: u64, db_id: u64, table_id: u64, col_id: u32) -> Self {
    Self {
      org_id,
      db_id,
      kind: AUTOID_KIND_COLUMN,
      object_id: table_id,
      sub_id: col_id as u64,
    }
  }
}

/// Value domain of one auto-increment sequence.
///
/// The first three variants are SQL `SERIAL` domains; the remaining variants
/// are the cluster-global and subsystem identifier domains.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AutoIdKind {
  /// `SMALLSERIAL` / `INT2` sequence.
  Int2,
  /// `SERIAL` / `INT4` sequence.
  Int4,
  /// `BIGSERIAL` / `INT8` sequence.
  Int8,
  /// Per-database user OID.
  Oid,
  /// Dedicated physical table id.
  PhysTable,
  /// Org id.
  Org,
  /// Database id.
  Database,
  /// Schema id.
  Schema,
  /// Logical table id.
  Table,
  /// Mode A isolation scope.
  Scope,
  /// Logical view id.
  View,
  /// Sequence object id.
  Sequence,
  /// Synthetic row handle.
  RowId,
  /// GIN document number.
  GinDoc,
  /// Durable GC task id.
  GcTask,
  /// DDL job id.
  DdlJob,
  /// Role id scoped to one `(org, engine)` pair.
  Role,
  /// Contiguous physical table extent.
  ///
  /// Extents keep their own durable watermark so their contiguous segments
  /// never share the 64-shard single-id [`Self::PhysTable`] domain.
  PhysExtent,
  /// Valkey queue sequence domain.
  Queue,
  /// Hashed SQL named sequence domain.
  NamedSeq,
}

impl AutoIdKind {
  /// Stable non-zero key component; every domain owns an independent namespace
  /// disjoint from `AUTOID_KIND_COLUMN` (`0`).
  #[inline]
  pub const fn tag(self) -> u8 {
    match self {
      Self::Int2 => 1,
      Self::Int4 => 2,
      Self::Int8 => 3,
      Self::Oid => 4,
      Self::PhysTable => 5,
      Self::Org => 6,
      Self::Database => 7,
      Self::Schema => 8,
      Self::Table => 9,
      Self::Scope => 10,
      Self::View => 11,
      Self::Sequence => 12,
      Self::RowId => 13,
      Self::GinDoc => 14,
      Self::GcTask => 15,
      Self::DdlJob => 16,
      Self::Role => 17,
      Self::PhysExtent => 18,
      Self::Queue => 19,
      Self::NamedSeq => 20,
    }
  }

  /// Smallest identifier this domain hands out.
  #[inline]
  pub(crate) const fn first_val(self) -> i64 {
    match self {
      Self::Oid => anydb_catalog::FIRST_USER_OID as i64,
      Self::PhysTable | Self::PhysExtent => anydb_catalog::FIRST_USER_PHYS_TABLE_ID,
      _ => 1,
    }
  }

  /// Largest identifier this type can represent.
  #[inline]
  pub(crate) const fn max_val(self) -> i64 {
    match self {
      Self::Int2 => i16::MAX as i64,
      Self::Int4 => i32::MAX as i64,
      Self::Oid => u32::MAX as i64,
      Self::Int8
      | Self::Org
      | Self::Database
      | Self::Schema
      | Self::Table
      | Self::Scope
      | Self::View
      | Self::Sequence
      | Self::RowId
      | Self::GinDoc
      | Self::GcTask
      | Self::DdlJob
      | Self::Role
      | Self::Queue
      | Self::NamedSeq => i64::MAX,
      Self::PhysTable => {
        ((i64::MAX as u64 - PHYS_TABLE_BAND_BASE as u64) / GLOBAL_SHARD_CNT) as i64
      }
      Self::PhysExtent => PHYS_EXTENT_BAND_END - 1,
    }
  }

  /// Whether this domain is capped by the 32-bit adaptive step ceiling.
  #[inline]
  pub(crate) const fn is_32bit(self) -> bool {
    matches!(self, Self::Int2 | Self::Int4 | Self::Oid)
  }
}

/// Default shard width of `SHARD_ROW_ID_BITS`.
pub const DEFAULT_SHARD_ROW_ID_BITS: u8 = 4;
/// Default shard width of `AUTO_RANDOM`.
pub const DEFAULT_AUTO_RANDOM_BITS: u8 = 5;
/// Largest supported shard width.
///
/// Six bits leave a 57-bit non-negative sequence, so every encoded identifier
/// stays below `i64::MAX` and keeps the sign bit clear as TiDB requires.
pub const MAX_SHARD_BITS: u8 = 6;

/// Shard width of one `SHARD_ROW_ID_BITS` or `AUTO_RANDOM` column.
///
/// The encoding is `0 | seq(63 - bits) | shard(bits)`, identical to TiDB, so a
/// row id never turns negative and a leading shard prefix spreads concurrent
/// inserts across `2^bits` key ranges. The shard width is a pure column
/// property: enabling it never schedules a `SplitRegion`, so a small table
/// stays on one Region and keeps 1PC writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardIdCfg {
  bits: u8,
}

impl ShardIdCfg {
  /// Builds the `SHARD_ROW_ID_BITS` configuration of one column.
  ///
  /// # Errors
  ///
  /// Returns [`AutoIdErr::Config`] when `bits` exceeds [`MAX_SHARD_BITS`].
  #[inline]
  pub const fn shard_row_id(bits: u8) -> Result<Self> {
    Self::new(bits)
  }

  /// Builds the `AUTO_RANDOM(shard_bits)` configuration of one column.
  ///
  /// `AUTO_RANDOM` shares the row-id layout: the allocator supplies `seq` and
  /// the storage layer fills the shard field, so the two primitives cannot
  /// diverge.
  ///
  /// # Errors
  ///
  /// Returns [`AutoIdErr::Config`] when `bits` exceeds [`MAX_SHARD_BITS`].
  #[inline]
  pub const fn auto_random(bits: u8) -> Result<Self> {
    Self::new(bits)
  }

  const fn new(bits: u8) -> Result<Self> {
    if bits > MAX_SHARD_BITS {
      return Err(AutoIdErr::Config {
        reason: "shard bits exceed the supported 57-bit sequence",
      });
    }
    Ok(Self { bits })
  }

  /// Number of shard bits.
  #[inline]
  pub const fn bits(self) -> u8 {
    self.bits
  }

  /// Number of distinct shards.
  #[inline]
  pub const fn shard_cnt(self) -> u64 {
    1_u64 << self.bits
  }

  /// Largest sequence that still fits beside the shard field.
  #[inline]
  pub const fn seq_max(self) -> i64 {
    i64::MAX >> self.bits
  }

  /// Picks a shard from an arbitrary tag such as a core id or a hash.
  #[inline]
  pub const fn shard_for(self, tag: u64) -> u64 {
    biject64(tag) & (self.shard_cnt() - 1)
  }

  /// Encodes one `(seq, shard)` pair as a non-negative row id.
  ///
  /// # Errors
  ///
  /// Returns [`AutoIdErr::Overflow`] when either field does not fit.
  pub const fn encode(self, seq: i64, shard: u64) -> Result<i64> {
    if seq < 0 || seq > self.seq_max() || shard >= self.shard_cnt() {
      return Err(AutoIdErr::Overflow {
        max: self.seq_max(),
      });
    }
    Ok((seq << self.bits) | shard as i64)
  }

  /// Splits one row id back into `(seq, shard)`, rejecting a negative value.
  #[inline]
  pub const fn decode(self, id: i64) -> Option<(i64, u64)> {
    if id < 0 {
      return None;
    }
    Some((id >> self.bits, id as u64 & (self.shard_cnt() - 1)))
  }
}

/// Shard width of the cluster-global identifier domains.
///
/// Org, physical extent and GC task identifiers are cluster-wide, so they
/// keep one watermark row per shard instead of one global hot row.
pub const GLOBAL_SHARD_BITS: u8 = 6;
/// Number of shards of a cluster-global identifier domain.
pub const GLOBAL_SHARD_CNT: u64 = 1_u64 << GLOBAL_SHARD_BITS;
/// Largest shard-local sequence the global encoding can scatter.
pub const GLOBAL_SEQ_MAX: u64 = (i64::MAX as u64) >> GLOBAL_SHARD_BITS;
/// Exclusive end of the contiguous physical extent band.
///
/// Extents live below `2^30` while [`bounded_sharded_id`] places sharded
/// physical table ids starting at `PHYS_TABLE_BAND_BASE` (`2^30`) up to
/// `AutoIdKind::PhysTable.max_val()` (`i64::MAX`), so the two physical-id
/// domains never overlap while keeping full 63-bit positive `i64` capacity.
pub const PHYS_EXTENT_BAND_END: i64 = 1_i64 << 30;
/// First identifier of the sharded single physical table band.
pub const PHYS_TABLE_BAND_BASE: i64 = 1_i64 << 30;

/// Bit mask of the scatter field.
const SCATTER_MASK: u64 = (1_u64 << (63 - GLOBAL_SHARD_BITS)) - 1;
/// Odd multiplier that permutes the whole scatter field modulo `2^57`.
const SCATTER_ODD: u64 = 0x0193_79B9_7F4A_7C15;

/// Permutes one shard-local sequence across the 57-bit scatter field.
///
/// Multiplication by an odd constant is invertible modulo `2^57`, so distinct
/// sequences never collide while the high bits of the identifier spread the
/// allocation range over the key space.
#[inline]
pub const fn scatter_seq(seq: u64) -> u64 {
  seq.wrapping_mul(SCATTER_ODD) & SCATTER_MASK
}

/// Encodes one cluster-global identifier as `scatter(seq) | shard`.
///
/// Returns `None` when either field does not fit the 63-bit positive space.
#[inline]
pub const fn global_id(seq: u64, shard: u64) -> Option<i64> {
  if seq > GLOBAL_SEQ_MAX || shard >= GLOBAL_SHARD_CNT {
    return None;
  }
  Some(((scatter_seq(seq) << GLOBAL_SHARD_BITS) | shard) as i64)
}

/// Splits a cluster-global identifier into its scattered sequence and shard.
#[inline]
pub const fn global_split(id: i64) -> Option<(u64, u64)> {
  if id < 0 {
    return None;
  }
  let raw = id as u64;
  Some((raw >> GLOBAL_SHARD_BITS, raw & (GLOBAL_SHARD_CNT - 1)))
}

/// Encodes one bounded sharded identifier as `offset + seq * 64 + shard`.
///
/// System tables use `[1, SYSTEM_TABLE_END)`, physical extents use
/// `[FIRST_USER_PHYS_TABLE_ID, PHYS_EXTENT_BAND_END)`, and sharded physical
/// table ids occupy `[PHYS_TABLE_BAND_BASE, max]` up to `i64::MAX`. The 64
/// shard watermark rows spread allocations while staying inside the caller
/// ceiling; returns `None` when either field overflows `max`.
#[inline]
pub const fn bounded_sharded_id(seq: u64, shard: u64, offset: u64, max: u64) -> Option<i64> {
  if shard >= GLOBAL_SHARD_CNT {
    return None;
  }
  let Some(base) = seq.checked_mul(GLOBAL_SHARD_CNT) else {
    return None;
  };
  let Some(with_shard) = base.checked_add(shard) else {
    return None;
  };
  let Some(id) = with_shard.checked_add(offset) else {
    return None;
  };
  if id > max {
    return None;
  }
  Some(id as i64)
}
