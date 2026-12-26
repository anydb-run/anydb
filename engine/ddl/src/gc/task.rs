//! Durable `SYS_GC_TASK` row codec backed by `icode`.
//!
//! Encodes the task metadata, keyspace slot, verified namespace prefix, and
//! ranges with a trailing `#[icode(default)]` slot for forward compatibility.

use anydb_base::{
  OrgId, VALKEY_SPACE_ROTATION, valkey_gen_range_stack, valkey_version_bounds_stack,
};
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceSlot};

use super::GcRange;
use crate::error::{Error, Result};

/// Verified safe prefix that owns every range of one GC task.
///
/// A task may only destroy keys below exactly one namespace: the physical
/// table prefix `t{phys}` of the SQL layout, the org generation prefix
/// `v{org}{org_gen}` of Valkey, or one container version interval
/// `v{org}{org_gen}{space}{database}V{version}`. Encoding the prefix
/// beside the ranges lets the worker reject a task that crosses engines before
/// any range reaches `delete_range`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcPrefix {
  /// SQL physical table `t{phys_table_id}`.
  Sql(i64),
  /// Contiguous SQL physical extent `[start_phys_id, end_phys_id)`.
  SqlExtent {
    /// First physical table id, inclusive.
    start_phys_id: i64,
    /// Exclusive upper physical table id.
    end_phys_id: i64,
  },
  /// Valkey container version `v{org}{org_gen}{space}{db_id}V{version}`.
  Valkey {
    /// Org generation that owns the container.
    org_gen: u64,
    /// Physical namespace of the database: identity or rotation.
    space: u8,
    /// Database owning the container.
    db_id: u64,
    /// Container version that became unreachable.
    version: u64,
  },
  /// Whole Valkey org generation `v{org}{org_gen}`.
  ValkeyGen {
    /// Org generation that became unreachable.
    org_gen: u64,
  },
  /// Paged storage-accounting work over sub-ranges of one SQL physical table.
  SqlUsage {
    /// Physical table that owns every range.
    phys_table_id: i64,
    /// Database whose owner receives the storage adjustment.
    db_id: u64,
    /// UTC hour bucket of the adjustment.
    at_hour: u64,
    /// Sign of the byte adjustment: `1` for additions, `-1` for deductions.
    sign: i8,
  },
}

/// Target of one Valkey container-version GC task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValkeyGcTarget {
  /// Org generation that owns the container.
  pub org_gen: u64,
  /// Physical namespace: identity or rotation.
  pub space: u8,
  /// Database owning the container.
  pub db_id: u64,
  /// Container version that became unreachable.
  pub version: u64,
}

/// Context for one paged SQL storage-accounting GC task.
pub struct GcTaskCtx {
  /// Globally unique task identifier allocated from `SYS_AUTOID`.
  pub task_id: u64,
  /// Org that owns the accounted database.
  pub org_id: u64,
  /// Transaction start timestamp of the DDL that created this task.
  pub drop_start_ts: u64,
  /// Physical table whose remaining sub-ranges are accounted.
  pub phys_table_id: i64,
  /// Database whose owner receives the storage adjustment.
  pub db_id: u64,
  /// UTC hour bucket of the adjustment.
  pub at_hour: u64,
  /// Whether the adjustment adds (`true`) or deducts (`false`) bytes.
  pub adding: bool,
  /// Logical ranges to account.
  pub range_li: Vec<GcRange>,
}

impl GcPrefix {
  /// Half-open range covered by this prefix.
  pub fn bounds(self, org_id: u64) -> (Vec<u8>, Vec<u8>) {
    match self {
      Self::Sql(phys_table_id) => super::table_range(phys_table_id),
      Self::SqlExtent {
        start_phys_id,
        end_phys_id,
      } => super::extent_range(start_phys_id, end_phys_id),
      Self::Valkey {
        org_gen,
        space,
        db_id,
        version,
      } => {
        let (start, end) =
          valkey_version_bounds_stack(OrgId::new(org_id), org_gen, space, db_id, version);
        (start.to_vec(), end.to_vec())
      }
      Self::ValkeyGen { org_gen } => {
        let (start, end) = valkey_gen_range_stack(OrgId::new(org_id), org_gen);
        (start.to_vec(), end.to_vec())
      }
      Self::SqlUsage { phys_table_id, .. } => super::table_range(phys_table_id),
    }
  }

  /// Physical table identifier of a SQL prefix.
  #[inline]
  pub const fn phys_table_id(self) -> Option<i64> {
    match self {
      Self::Sql(phys_table_id)
      | Self::SqlExtent {
        start_phys_id: phys_table_id,
        ..
      }
      | Self::SqlUsage { phys_table_id, .. } => Some(phys_table_id),
      Self::Valkey { .. } | Self::ValkeyGen { .. } => None,
    }
  }
}

/// One deferred range destruction task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcTask {
  /// Globally unique task identifier allocated from `SYS_AUTOID`.
  pub task_id: u64,
  /// Org that owned the dropped object.
  pub org_id: u64,
  /// Keyspace identifier that owns every range of the task.
  ///
  /// Zero means the row has no routing identity yet; a drain then falls back to
  /// the backend that scanned it.
  pub keyspace_id: u32,
  /// Slot of the owning keyspace, so two slots of one keyspace stay distinct.
  pub slot: KeyspaceSlot,
  /// Commit timestamp of the finalised catalog mutation, or zero while open.
  pub drop_ts: u64,
  /// Transaction start timestamp of the DDL that created this task.
  pub drop_start_ts: u64,
  /// Verified namespace every range must stay inside.
  pub prefix: GcPrefix,
  /// Logical ranges to destroy.
  pub range_li: Vec<GcRange>,
}

impl GcTask {
  /// Builds a SQL task rooted at one physical table.
  pub fn new(
    task_id: u64,
    org_id: u64,
    drop_start_ts: u64,
    phys_table_id: i64,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self::with_prefix(
      task_id,
      org_id,
      drop_start_ts,
      GcPrefix::Sql(phys_table_id),
      range_li,
    )
  }

  /// Builds a SQL task covering one contiguous physical table extent.
  pub fn extent(
    task_id: u64,
    org_id: u64,
    drop_start_ts: u64,
    start_phys_id: i64,
    end_phys_id: i64,
  ) -> Self {
    Self::with_prefix(
      task_id,
      org_id,
      drop_start_ts,
      GcPrefix::SqlExtent {
        start_phys_id,
        end_phys_id,
      },
      vec![super::extent_range(start_phys_id, end_phys_id)],
    )
  }

  /// Builds an open task over any verified safe prefix.
  pub fn with_prefix(
    task_id: u64,
    org_id: u64,
    drop_start_ts: u64,
    prefix: GcPrefix,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self {
      task_id,
      org_id,
      keyspace_id: 0,
      slot: KeyspaceSlot::Sys,
      drop_ts: 0,
      drop_start_ts,
      prefix,
      range_li,
    }
  }

  /// Builds one paged SQL storage-accounting task over remaining sub-ranges.
  pub fn usage(ctx: GcTaskCtx) -> Self {
    let GcTaskCtx {
      task_id,
      org_id,
      drop_start_ts,
      phys_table_id,
      db_id,
      at_hour,
      adding,
      range_li,
    } = ctx;
    Self::with_prefix(
      task_id,
      org_id,
      drop_start_ts,
      GcPrefix::SqlUsage {
        phys_table_id,
        db_id,
        at_hour,
        sign: if adding { 1 } else { -1 },
      },
      range_li,
    )
  }

  /// Builds a Valkey task covering one container version.
  pub fn valkey(
    task_id: u64,
    org_id: u64,
    drop_start_ts: u64,
    target: ValkeyGcTarget,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self::with_prefix(
      task_id,
      org_id,
      drop_start_ts,
      GcPrefix::Valkey {
        org_gen: target.org_gen,
        space: target.space,
        db_id: target.db_id,
        version: target.version,
      },
      range_li,
    )
  }

  /// Builds a Valkey task covering one whole org generation.
  pub fn valkey_gen(
    task_id: u64,
    org_id: u64,
    drop_start_ts: u64,
    org_gen: u64,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self::with_prefix(
      task_id,
      org_id,
      drop_start_ts,
      GcPrefix::ValkeyGen { org_gen },
      range_li,
    )
  }

  /// Stamps the keyspace and explicit slot that own this task.
  pub fn stamp_keyspace(&mut self, keyspace: &KeyspaceCodec, slot: KeyspaceSlot) {
    self.keyspace_id = keyspace.id().get();
    self.slot = slot;
  }

  /// Whether the DDL transaction that created this task already committed.
  #[inline]
  pub const fn is_finalised(&self) -> bool {
    self.drop_ts != 0
  }

  /// Serializes one GC task for durable storage in `SYS_GC_TASK`.
  pub fn encode(&self) -> Result<Vec<u8>> {
    if let GcPrefix::Valkey { space, .. } = self.prefix
      && space > VALKEY_SPACE_ROTATION
    {
      return Err(Error::InvalidJob("invalid Valkey physical space"));
    }
    let _ =
      u32::try_from(self.range_li.len()).map_err(|_| Error::InvalidJob("too many GC ranges"))?;
    Ok(icode::encode(&WireGcTaskEnc {
      task_id: self.task_id,
      org_id: self.org_id,
      keyspace_id: self.keyspace_id,
      slot: WireSlot::from(self.slot),
      drop_ts: self.drop_ts,
      drop_start_ts: self.drop_start_ts,
      prefix: WirePrefix::from(self.prefix),
      range_li: &self.range_li,
      reserved: None,
    }))
  }

  /// Decodes one persisted `SYS_GC_TASK` row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire: WireGcTaskDec =
      icode::decode(raw).map_err(|_| Error::InvalidJob("invalid GC task payload"))?;
    let _ = wire.reserved;
    let prefix = GcPrefix::try_from(wire.prefix)?;
    Ok(Self {
      task_id: wire.task_id,
      org_id: wire.org_id,
      keyspace_id: wire.keyspace_id,
      slot: wire.slot.into(),
      drop_ts: wire.drop_ts,
      drop_start_ts: wire.drop_start_ts,
      prefix,
      range_li: wire.range_li,
    })
  }
}

#[derive(Clone, Copy, icode::Encode, icode::Decode)]
enum WireSlot {
  Sys,
  Engine(u16),
}

impl From<KeyspaceSlot> for WireSlot {
  fn from(slot: KeyspaceSlot) -> Self {
    match slot {
      KeyspaceSlot::Sys => Self::Sys,
      KeyspaceSlot::Engine(engine) => Self::Engine(engine.get()),
    }
  }
}

impl From<WireSlot> for KeyspaceSlot {
  fn from(slot: WireSlot) -> Self {
    match slot {
      WireSlot::Sys => Self::Sys,
      WireSlot::Engine(id) => Self::Engine(EngineId::new(id)),
    }
  }
}

#[derive(Clone, Copy, icode::Encode, icode::Decode)]
enum WirePrefix {
  Sql(i64),
  SqlExtent {
    start_phys_id: i64,
    end_phys_id: i64,
  },
  Valkey {
    org_gen: u64,
    space: u8,
    db_id: u64,
    version: u64,
  },
  ValkeyGen {
    org_gen: u64,
  },
  SqlUsage {
    phys_table_id: i64,
    db_id: u64,
    at_hour: u64,
    sign: i8,
  },
}

impl From<GcPrefix> for WirePrefix {
  fn from(prefix: GcPrefix) -> Self {
    match prefix {
      GcPrefix::Sql(phys_table_id) => Self::Sql(phys_table_id),
      GcPrefix::SqlExtent {
        start_phys_id,
        end_phys_id,
      } => Self::SqlExtent {
        start_phys_id,
        end_phys_id,
      },
      GcPrefix::Valkey {
        org_gen,
        space,
        db_id,
        version,
      } => Self::Valkey {
        org_gen,
        space,
        db_id,
        version,
      },
      GcPrefix::ValkeyGen { org_gen } => Self::ValkeyGen { org_gen },
      GcPrefix::SqlUsage {
        phys_table_id,
        db_id,
        at_hour,
        sign,
      } => Self::SqlUsage {
        phys_table_id,
        db_id,
        at_hour,
        sign,
      },
    }
  }
}

impl TryFrom<WirePrefix> for GcPrefix {
  type Error = Error;

  fn try_from(prefix: WirePrefix) -> Result<Self> {
    Ok(match prefix {
      WirePrefix::Sql(phys_table_id) => Self::Sql(phys_table_id),
      WirePrefix::SqlExtent {
        start_phys_id,
        end_phys_id,
      } => Self::SqlExtent {
        start_phys_id,
        end_phys_id,
      },
      WirePrefix::Valkey {
        org_gen,
        space,
        db_id,
        version,
      } => {
        if space > VALKEY_SPACE_ROTATION {
          return Err(Error::InvalidJob("invalid Valkey physical space"));
        }
        Self::Valkey {
          org_gen,
          space,
          db_id,
          version,
        }
      }
      WirePrefix::ValkeyGen { org_gen } => Self::ValkeyGen { org_gen },
      WirePrefix::SqlUsage {
        phys_table_id,
        db_id,
        at_hour,
        sign,
      } => {
        if sign != 1 && sign != -1 {
          return Err(Error::InvalidJob("invalid GC usage task sign"));
        }
        Self::SqlUsage {
          phys_table_id,
          db_id,
          at_hour,
          sign,
        }
      }
    })
  }
}

#[derive(icode::Encode)]
struct WireGcTaskEnc<'a> {
  task_id: u64,
  org_id: u64,
  keyspace_id: u32,
  slot: WireSlot,
  drop_ts: u64,
  drop_start_ts: u64,
  prefix: WirePrefix,
  range_li: &'a [GcRange],
  #[icode(default)]
  reserved: Option<&'a [u8]>,
}

#[derive(icode::Decode)]
struct WireGcTaskDec {
  task_id: u64,
  org_id: u64,
  keyspace_id: u32,
  slot: WireSlot,
  drop_ts: u64,
  drop_start_ts: u64,
  prefix: WirePrefix,
  range_li: Vec<GcRange>,
  #[icode(default)]
  reserved: Option<Vec<u8>>,
}
