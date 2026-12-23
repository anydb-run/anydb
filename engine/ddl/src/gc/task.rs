//! Durable `SYS_GC_TASK` row codec.
//!
//! Version 7 is one big-endian envelope value with a TLV trailer carrying the
//! owning keyspace, slot, and Valkey org generation. A newer writer may append
//! fields without rewriting every task, and a drain pass never guesses the
//! backend from the keyspace it happened to scan.

use anydb_base::{
  EnvelopeReader, EnvelopeWriter, OrgId, VALKEY_SPACE_ROTATION, WireReader, WireWriter,
  valkey_gen_range, valkey_version_bounds,
};
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceSlot};

use super::GcRange;
use crate::error::{Error, Result};

/// Current big-endian envelope version of one task.
const GC_TASK_VERSION: u8 = 8;
/// Prefix tag of a verified SQL physical table.
const PREFIX_SQL: u8 = 0;
/// Prefix tag of a Valkey container version interval.
const PREFIX_VALKEY: u8 = 1;
/// Prefix tag of a Valkey org generation interval.
const PREFIX_VALKEY_GEN: u8 = 2;
/// Prefix tag of a SQL usage-accounting task for one physical table.
const PREFIX_USAGE_SQL: u8 = 3;
/// Prefix tag of a verified SQL contiguous physical extent.
const PREFIX_SQL_EXTENT: u8 = 4;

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
      } => valkey_version_bounds(OrgId::new(org_id), org_gen, space, db_id, version),
      Self::ValkeyGen { org_gen } => valkey_gen_range(OrgId::new(org_id), org_gen),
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
    let mut out = EnvelopeWriter::new(GC_TASK_VERSION, 0);
    {
      let core = out.core()?;
      core.u64(self.task_id);
      core.u64(self.org_id);
      core.u32(self.keyspace_id);
      core.u8(slot_tag(self.slot)?);
      core.u64(self.drop_ts);
      core.u64(self.drop_start_ts);
      encode_prefix(core, self.prefix);
      let range_cnt =
        u32::try_from(self.range_li.len()).map_err(|_| Error::InvalidJob("too many GC ranges"))?;
      core.u32(range_cnt);
      for (start, end) in &self.range_li {
        core.raw(start)?;
        core.raw(end)?;
      }
    }
    Ok(out.finish()?)
  }

  /// Decodes one persisted `SYS_GC_TASK` row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut envelope = EnvelopeReader::parse(raw)?;
    if envelope.version() != GC_TASK_VERSION {
      return Err(Error::InvalidJob("unknown GC task version"));
    }
    let task = Self::decode_body(&mut envelope)?;
    while envelope.next_tlv(&[])?.is_some() {}
    Ok(task)
  }

  /// Decodes the current envelope core.
  fn decode_body(envelope: &mut EnvelopeReader<'_>) -> Result<Self> {
    let (task_id, org_id, keyspace_id, slot, drop_ts, drop_start_ts, prefix, range_li) = {
      let core = envelope.core();
      let task_id = core.u64()?;
      let org_id = core.u64()?;
      let (keyspace_id, slot) = (core.u32()?, decode_slot(core.u8()?)?);
      let drop_ts = core.u64()?;
      let drop_start_ts = core.u64()?;
      let prefix = decode_prefix(core)?;
      let range_cnt = core.u32()? as usize;
      let mut range_li = Vec::with_capacity(range_cnt.min(64));
      for _ in 0..range_cnt {
        let start = core.raw()?.to_vec();
        let end = core.raw()?.to_vec();
        range_li.push((start, end));
      }
      (
        task_id,
        org_id,
        keyspace_id,
        slot,
        drop_ts,
        drop_start_ts,
        prefix,
        range_li,
      )
    };
    Ok(Self {
      task_id,
      org_id,
      keyspace_id,
      slot,
      drop_ts,
      drop_start_ts,
      prefix,
      range_li,
    })
  }
}

/// Encodes the verified safe prefix of one task.
fn encode_prefix(core: &mut WireWriter, prefix: GcPrefix) {
  match prefix {
    GcPrefix::Sql(phys_table_id) => {
      core.u8(PREFIX_SQL);
      core.i64(phys_table_id);
    }
    GcPrefix::SqlExtent {
      start_phys_id,
      end_phys_id,
    } => {
      core.u8(PREFIX_SQL_EXTENT);
      core.i64(start_phys_id);
      core.i64(end_phys_id);
    }
    GcPrefix::Valkey {
      org_gen,
      space,
      db_id,
      version,
    } => {
      core.u8(PREFIX_VALKEY);
      core.u64(org_gen);
      core.u8(space);
      core.u64(db_id);
      core.u64(version);
    }
    GcPrefix::ValkeyGen { org_gen } => {
      core.u8(PREFIX_VALKEY_GEN);
      core.u64(org_gen);
    }
    GcPrefix::SqlUsage {
      phys_table_id,
      db_id,
      at_hour,
      sign,
    } => {
      core.u8(PREFIX_USAGE_SQL);
      core.i64(phys_table_id);
      core.u64(db_id);
      core.u64(at_hour);
      core.i8(sign);
    }
  }
}

/// Encodes one keyspace slot: control plane is zero, an engine is its id plus one.
fn slot_tag(slot: KeyspaceSlot) -> Result<u8> {
  match slot {
    KeyspaceSlot::Sys => Ok(0),
    KeyspaceSlot::Engine(engine) => u8::try_from(engine.get())
      .ok()
      .and_then(|v| v.checked_add(1))
      .ok_or(Error::InvalidJob("GC task engine slot exceeds u8 tag")),
  }
}

/// Decodes one keyspace slot tag.
fn decode_slot(tag: u8) -> Result<KeyspaceSlot> {
  match tag {
    0 => Ok(KeyspaceSlot::Sys),
    tag => Ok(KeyspaceSlot::Engine(EngineId::new(u16::from(tag - 1)))),
  }
}

/// Decodes the verified safe prefix of one task.
fn decode_prefix(core: &mut WireReader<'_>) -> Result<GcPrefix> {
  match core.u8()? {
    PREFIX_SQL => Ok(GcPrefix::Sql(core.i64()?)),
    PREFIX_SQL_EXTENT => Ok(GcPrefix::SqlExtent {
      start_phys_id: core.i64()?,
      end_phys_id: core.i64()?,
    }),
    PREFIX_VALKEY => {
      let org_gen = core.u64()?;
      let space = core.u8()?;
      if space > VALKEY_SPACE_ROTATION {
        return Err(Error::InvalidJob("invalid Valkey physical space"));
      }
      Ok(GcPrefix::Valkey {
        org_gen,
        space,
        db_id: core.u64()?,
        version: core.u64()?,
      })
    }
    PREFIX_VALKEY_GEN => Ok(GcPrefix::ValkeyGen {
      org_gen: core.u64()?,
    }),
    PREFIX_USAGE_SQL => {
      let phys_table_id = core.i64()?;
      let db_id = core.u64()?;
      let at_hour = core.u64()?;
      let sign = core.i8()?;
      if sign != 1 && sign != -1 {
        return Err(Error::InvalidJob("invalid GC usage task sign"));
      }
      Ok(GcPrefix::SqlUsage {
        phys_table_id,
        db_id,
        at_hour,
        sign,
      })
    }
    _ => Err(Error::InvalidJob("invalid GC task prefix tag")),
  }
}
