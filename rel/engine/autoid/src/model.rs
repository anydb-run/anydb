//! Configuration, cache key and identifier domains of the auto-increment layer.

pub use anydb_base::AutoIdCfg;
use anydb_base::PHYS_EXTENT_BAND_END;
use anydb_catalog::AUTOID_KIND_COLUMN;
use anydb_spi_type::EngineId;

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
  pub const fn role(org_id: u64, engine: EngineId) -> Self {
    Self::domain(AutoIdKind::Role, org_id, 0, engine.get() as u64, 0)
  }

  /// Builds the sharded key of one control-plane global allocator category.
  ///
  /// Each category spreads across `0..GLOBAL_SHARD_CNT` independent
  /// `SYS_AUTOID` rows (`org_id = 0`) so concurrent control-plane creates never
  /// contend on a single `global_alloc` hot row.
  #[inline]
  pub const fn global_alloc(category: u8, shard: u64) -> Self {
    Self::domain(AutoIdKind::GlobalAlloc, 0, shard, category as u64, 0)
  }

  /// Builds the sequential key of one control-plane global allocator category.
  ///
  /// Each category owns one durable `SYS_AUTOID` watermark row (`org_id = 0`)
  /// and every core reserves its own contiguous window from that watermark, so
  /// hot control-plane creates never advance the row per identifier while the
  /// handed-out identifiers stay compact and monotonic.
  #[inline]
  pub const fn global_seq(category: u8) -> Self {
    Self::domain(AutoIdKind::GlobalSeq, 0, 0, category as u64, 0)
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
  /// Sharded control-plane global allocator domain (`global_alloc` replacement).
  GlobalAlloc,
  /// Sequential control-plane global allocator domain (`global_alloc` replacement).
  GlobalSeq,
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
      Self::GlobalAlloc => 21,
      Self::GlobalSeq => 22,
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
      | Self::View
      | Self::Sequence
      | Self::RowId
      | Self::GinDoc
      | Self::GcTask
      | Self::DdlJob
      | Self::Role
      | Self::Queue
      | Self::NamedSeq
      | Self::GlobalAlloc
      | Self::GlobalSeq => i64::MAX,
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

/// Shard width of the cluster-global identifier domains.
///
/// Org, physical extent and GC task identifiers are cluster-wide, so they
/// keep one watermark row per shard instead of one global hot row.
pub const GLOBAL_SHARD_BITS: u8 = 6;
/// Number of shards of a cluster-global identifier domain.
pub const GLOBAL_SHARD_CNT: u64 = 1_u64 << GLOBAL_SHARD_BITS;
/// Largest shard-local sequence the global encoding can scatter.
const GLOBAL_SEQ_MAX: u64 = (i64::MAX as u64) >> GLOBAL_SHARD_BITS;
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
