//! Configuration, cache key and identifier domains of the auto-increment layer.

use anydb_base::{EngineKind, biject64};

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

/// Bit reserved for the cluster-wide system identifier domains.
///
/// A user column sequence clears this bit, so its key can never alias the
/// system domain namespace even when a caller passes a small sequence number.
pub const SYS_DOMAIN_FLAG: u64 = 1_u64 << 63;

/// Position of the user column identifier inside a column sequence key.
const COL_SEQ_SHIFT: u32 = 32;

/// Position of the engine discriminant inside a role sequence key.
///
/// The low byte stays the [`AutoIdKind`] tag, so a role key never aliases any
/// other system domain.
const ROLE_ENGINE_SHIFT: u32 = 8;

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
  /// Tenant owning the sequence.
  pub(crate) tenant_id: u64,
  /// Database owning the sequence.
  pub(crate) db_id: u64,
  /// Sequence identifier, such as the identifier domain tag.
  pub(crate) seq_id: u64,
}

impl AutoIdKey {
  /// Largest logical table id that fits beside a 32-bit column id.
  pub const MAX_COLUMN_TABLE_ID: u64 = (1_u64 << 31) - 1;

  /// Tenant owning the sequence.
  #[inline]
  pub const fn tenant_id(self) -> u64 {
    self.tenant_id
  }

  /// Database owning the sequence.
  #[inline]
  pub const fn db_id(self) -> u64 {
    self.db_id
  }

  /// Sequence identifier, such as the identifier domain tag.
  #[inline]
  pub const fn seq_id(self) -> u64 {
    self.seq_id
  }

  /// Rebuilds one key from the raw `(tenant, database, sequence)` triple.
  ///
  /// The sequence identifier already carries the domain flag and column
  /// layout, so a key decoded from `SYS_AUTOID` invalidates exactly the window
  /// that the committed row changed.
  #[inline]
  pub const fn from_raw(tenant_id: u64, db_id: u64, seq_id: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      seq_id,
    }
  }

  /// Whether this key belongs to a user column sequence rather than a system domain.
  #[inline]
  pub const fn is_column(self) -> bool {
    self.seq_id & SYS_DOMAIN_FLAG == 0
  }

  /// Logical table id of a user column sequence.
  #[inline]
  pub const fn column_table_id(self) -> u64 {
    self.seq_id >> COL_SEQ_SHIFT
  }

  /// Builds the key of one cluster-wide system identifier domain.
  ///
  /// The high bit marks the system namespace, so the domain tags can never
  /// collide with a user column sequence. A role key additionally places its
  /// engine discriminant above the tag byte.
  #[inline]
  pub const fn system(kind: AutoIdKind, tenant_id: u64, db_id: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      seq_id: SYS_DOMAIN_FLAG | kind.tag() as u64,
    }
  }

  /// Resolves the storage table component of one column key.
  ///
  /// A logical table id that fits beside a 32-bit column id is used verbatim.
  /// An embedded table carries a 56-bit seeded logical id that cannot share the
  /// 31-bit field, so its unique physical table id becomes the component.
  /// Invalidation and durable purge callers must pass this returned component,
  /// never a raw logical id, or a window keyed by the physical id is missed.
  pub fn column_table_component(logical_table_id: u64, phys_table_id: i64) -> Result<u64> {
    if logical_table_id <= Self::MAX_COLUMN_TABLE_ID {
      return Ok(logical_table_id);
    }
    let component = u64::try_from(phys_table_id).map_err(|_| AutoIdErr::Overflow {
      max: Self::MAX_COLUMN_TABLE_ID as i64,
    })?;
    if component > Self::MAX_COLUMN_TABLE_ID {
      return Err(AutoIdErr::Overflow {
        max: Self::MAX_COLUMN_TABLE_ID as i64,
      });
    }
    Ok(component)
  }

  /// Builds the key of one role sequence scoped to `(tenant, engine)`.
  ///
  /// Roles never share a watermark across engines: PostgreSQL, MariaDB,
  /// Oracle and Valkey keep independent role namespaces inside one tenant.
  /// The engine discriminant lives above the domain tag byte of `seq_id`,
  /// while `db_id` stays zero. A role key therefore never lands in the
  /// `DatabaseId(1..)` range that `DROP DATABASE` purges, so dropping a user
  /// database cannot erase a role watermark.
  #[inline]
  pub const fn role(tenant_id: u64, engine: EngineKind) -> Self {
    Self {
      tenant_id,
      db_id: 0,
      seq_id: SYS_DOMAIN_FLAG
        | ((engine as u64) << ROLE_ENGINE_SHIFT)
        | AutoIdKind::Role.tag() as u64,
    }
  }

  /// Builds the key of one user `(table, column)` identity sequence.
  ///
  /// The low 32 bits carry `col_id` and the upper 31 bits carry `table_id`, so
  /// the pair is injective inside the user column domain and the system flag
  /// always stays clear. A serial column with `col_id >= 1000`, or a
  /// database-level sequence with `table_id == 0`, therefore never aliases a
  /// system domain or another column.
  #[inline]
  pub const fn column(tenant_id: u64, db_id: u64, table_id: u64, col_id: u32) -> Result<Self> {
    if table_id > Self::MAX_COLUMN_TABLE_ID {
      return Err(AutoIdErr::Overflow {
        max: Self::MAX_COLUMN_TABLE_ID as i64,
      });
    }
    Ok(Self {
      tenant_id,
      db_id,
      seq_id: table_id << COL_SEQ_SHIFT | col_id as u64,
    })
  }
}

/// Value domain of one auto-increment sequence.
///
/// The first three variants are SQL `SERIAL` domains; the remaining variants
/// are the cluster-global identifier domains that were previously served by the
/// deleted legacy sharded allocator.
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
  /// Tenant id.
  Tenant,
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
  /// Role id scoped to one `(tenant, engine)` pair.
  Role,
  /// Contiguous physical table extent.
  ///
  /// Extents keep their own durable watermark so their contiguous segments
  /// never share the 64-shard single-id [`Self::PhysTable`] domain.
  PhysExtent,
}

impl AutoIdKind {
  /// Stable key component; every domain owns an independent watermark row.
  #[inline]
  pub const fn tag(self) -> u8 {
    match self {
      Self::Int2 => 0,
      Self::Int4 => 1,
      Self::Int8 => 2,
      Self::Oid => 3,
      Self::PhysTable => 4,
      Self::Tenant => 5,
      Self::Database => 6,
      Self::Schema => 7,
      Self::Table => 8,
      Self::Scope => 9,
      Self::View => 10,
      Self::Sequence => 11,
      Self::RowId => 12,
      Self::GinDoc => 13,
      Self::GcTask => 14,
      Self::DdlJob => 15,
      Self::Role => 16,
      Self::PhysExtent => 17,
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
      | Self::Tenant
      | Self::Database
      | Self::Schema
      | Self::Scope
      | Self::View
      | Self::Sequence
      | Self::RowId
      | Self::GinDoc
      | Self::GcTask
      | Self::DdlJob
      | Self::Role => i64::MAX,
      // Sharded table domains store the per-shard sequence, so the watermark
      // ceiling is the largest sequence the 31-bit identifier field can hold.
      Self::Table => (AutoIdKey::MAX_COLUMN_TABLE_ID / GLOBAL_SHARD_CNT) as i64,
      Self::PhysTable => {
        ((AutoIdKey::MAX_COLUMN_TABLE_ID - PHYS_TABLE_BAND_BASE as u64) / GLOBAL_SHARD_CNT) as i64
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
/// Tenant, physical extent and GC task identifiers are cluster-wide, so they
/// keep one watermark row per shard instead of one global hot row.
pub const GLOBAL_SHARD_BITS: u8 = 6;
/// Number of shards of a cluster-global identifier domain.
pub const GLOBAL_SHARD_CNT: u64 = 1_u64 << GLOBAL_SHARD_BITS;
/// Largest shard-local sequence the global encoding can scatter.
pub const GLOBAL_SEQ_MAX: u64 = (i64::MAX as u64) >> GLOBAL_SHARD_BITS;
/// Exclusive end of the contiguous physical extent band.
///
/// Extents live below this ceiling while [`bounded_sharded_id`] places sharded
/// physical table ids in `[2^30, 2^31)`, so the two physical-id domains never
/// overlap.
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
/// Table and physical-table identifiers must fit beside a 32-bit column id, so
/// they cannot use the full 63-bit scatter. The 64 shard watermark rows still
/// spread the allocations; only the encoded field is narrower. Returns `None`
/// when either field overflows the caller ceiling.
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
