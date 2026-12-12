//! Configuration, cache key and identifier domains of the auto-increment layer.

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
  /// The high bit marks the system namespace, so the `0..=15` domain tags can
  /// never collide with a user column sequence.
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
    }
  }

  /// Smallest identifier this domain hands out.
  #[inline]
  pub(crate) const fn first_val(self) -> i64 {
    match self {
      Self::Oid => anydb_catalog::FIRST_USER_OID as i64,
      Self::PhysTable => anydb_catalog::FIRST_USER_PHYS_TABLE_ID,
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
      | Self::PhysTable
      | Self::Tenant
      | Self::Database
      | Self::Schema
      | Self::Table
      | Self::Scope
      | Self::View
      | Self::Sequence
      | Self::RowId
      | Self::GinDoc
      | Self::GcTask
      | Self::DdlJob => i64::MAX,
    }
  }

  /// Whether this domain is capped by the 32-bit adaptive step ceiling.
  #[inline]
  pub(crate) const fn is_32bit(self) -> bool {
    matches!(self, Self::Int2 | Self::Int4 | Self::Oid)
  }
}
