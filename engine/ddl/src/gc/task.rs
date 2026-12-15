//! Durable `SYS_GC_TASK` row codec.
//!
//! Version 7 is one big-endian envelope value with a TLV trailer carrying the
//! owning keyspace, slot, and Valkey tenant generation. A newer writer may append
//! fields without rewriting every task, and a drain pass never guesses the
//! backend from the keyspace it happened to scan.

use anydb_base::{
  EngineKind, EnvelopeReader, EnvelopeWriter, KeyspaceSlot, TenantId, VALKEY_SPACE_ROTATION,
  WireReader, WireWriter, valkey_gen_range, valkey_version_bounds,
};
use anydb_kv::KeyspaceCodec;

use super::GcRange;
use crate::error::{Error, Result};

/// Current big-endian envelope version of one task.
const GC_TASK_VERSION: u8 = 7;
/// Prefix tag of a verified SQL physical table.
const PREFIX_SQL: u8 = 0;
/// Prefix tag of a Valkey container version interval.
const PREFIX_VALKEY: u8 = 1;
/// Prefix tag of a Valkey tenant generation interval.
const PREFIX_VALKEY_GEN: u8 = 2;

/// Verified safe prefix that owns every range of one GC task.
///
/// A task may only destroy keys below exactly one namespace: the physical
/// table prefix `t{phys}` of the SQL layout, the tenant generation prefix
/// `v{tenant}{tenant_gen}` of Valkey, or one container version interval
/// `v{tenant}{tenant_gen}{space}{database}V{version}`. Encoding the prefix
/// beside the ranges lets the worker reject a task that crosses engines before
/// any range reaches `unsafe_destroy_range`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcPrefix {
  /// SQL physical table `t{phys_table_id}`.
  Sql(i64),
  /// Valkey container version `v{tenant}{tenant_gen}{space}{db_id}V{version}`.
  Valkey {
    /// Tenant generation that owns the container.
    tenant_gen: u64,
    /// Physical namespace of the database: identity or rotation.
    space: u8,
    /// Database owning the container.
    db_id: u64,
    /// Container version that became unreachable.
    version: u64,
  },
  /// Whole Valkey tenant generation `v{tenant}{tenant_gen}`.
  ValkeyGen {
    /// Tenant generation that became unreachable.
    tenant_gen: u64,
  },
}

/// Target of one Valkey container-version GC task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValkeyGcTarget {
  /// Tenant generation that owns the container.
  pub tenant_gen: u64,
  /// Physical namespace: identity or rotation.
  pub space: u8,
  /// Database owning the container.
  pub db_id: u64,
  /// Container version that became unreachable.
  pub version: u64,
}

impl GcPrefix {
  /// Half-open range covered by this prefix.
  pub fn bounds(self, tenant_id: u64) -> (Vec<u8>, Vec<u8>) {
    match self {
      Self::Sql(phys_table_id) => super::table_range(phys_table_id),
      Self::Valkey {
        tenant_gen,
        space,
        db_id,
        version,
      } => valkey_version_bounds(TenantId::new(tenant_id), tenant_gen, space, db_id, version),
      Self::ValkeyGen { tenant_gen } => valkey_gen_range(TenantId::new(tenant_id), tenant_gen),
    }
  }

  /// Physical table identifier of a SQL prefix.
  #[inline]
  pub const fn phys_table_id(self) -> Option<i64> {
    match self {
      Self::Sql(phys_table_id) => Some(phys_table_id),
      Self::Valkey { .. } | Self::ValkeyGen { .. } => None,
    }
  }
}

/// One deferred range destruction task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcTask {
  /// Globally unique task identifier allocated from `SYS_AUTOID`.
  pub task_id: u64,
  /// Tenant that owned the dropped object.
  pub tenant_id: u64,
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
  /// Mode A scope that became unreachable, when applicable.
  pub scope_id: Option<u64>,
  /// Logical ranges to destroy.
  pub range_li: Vec<GcRange>,
}

impl GcTask {
  /// Builds a SQL task rooted at one physical table.
  pub fn new(
    task_id: u64,
    tenant_id: u64,
    drop_start_ts: u64,
    phys_table_id: i64,
    scope_id: Option<u64>,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self::with_prefix(
      task_id,
      tenant_id,
      drop_start_ts,
      GcPrefix::Sql(phys_table_id),
      scope_id,
      range_li,
    )
  }

  /// Builds an open task over any verified safe prefix.
  pub fn with_prefix(
    task_id: u64,
    tenant_id: u64,
    drop_start_ts: u64,
    prefix: GcPrefix,
    scope_id: Option<u64>,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self {
      task_id,
      tenant_id,
      keyspace_id: 0,
      slot: KeyspaceSlot::Sys,
      drop_ts: 0,
      drop_start_ts,
      prefix,
      scope_id,
      range_li,
    }
  }

  /// Builds a Valkey task covering one container version.
  pub fn valkey(
    task_id: u64,
    tenant_id: u64,
    drop_start_ts: u64,
    target: ValkeyGcTarget,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self::with_prefix(
      task_id,
      tenant_id,
      drop_start_ts,
      GcPrefix::Valkey {
        tenant_gen: target.tenant_gen,
        space: target.space,
        db_id: target.db_id,
        version: target.version,
      },
      None,
      range_li,
    )
  }

  /// Builds a Valkey task covering one whole tenant generation.
  pub fn valkey_gen(
    task_id: u64,
    tenant_id: u64,
    drop_start_ts: u64,
    tenant_gen: u64,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self::with_prefix(
      task_id,
      tenant_id,
      drop_start_ts,
      GcPrefix::ValkeyGen { tenant_gen },
      None,
      range_li,
    )
  }

  /// Stamps the keyspace and slot that own this task.
  ///
  /// The slot is inferred from the keyspace name suffix; a deployment that
  /// shares one physical keyspace across slots keeps naming it without an
  /// engine suffix, which maps to the control plane. Routing still matches on
  /// the keyspace identifier in that case.
  pub fn stamp_keyspace(&mut self, keyspace: &KeyspaceCodec) {
    self.keyspace_id = keyspace.id().get();
    self.slot = slot_of_keyspace_name(keyspace.name());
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
      core.u64(self.tenant_id);
      core.u32(self.keyspace_id);
      core.u8(slot_tag(self.slot));
      core.u64(self.drop_ts);
      core.u64(self.drop_start_ts);
      encode_prefix(core, self.prefix);
      match self.scope_id {
        Some(scope) => {
          core.u8(1);
          core.u64(scope);
        }
        None => core.u8(0),
      }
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
    let (task_id, tenant_id, keyspace_id, slot, drop_ts, drop_start_ts, prefix, scope_id, range_li) = {
      let core = envelope.core();
      let task_id = core.u64()?;
      let tenant_id = core.u64()?;
      let (keyspace_id, slot) = (core.u32()?, decode_slot(core.u8()?)?);
      let drop_ts = core.u64()?;
      let drop_start_ts = core.u64()?;
      let prefix = decode_prefix(core)?;
      let scope_id = match core.u8()? {
        0 => None,
        1 => Some(core.u64()?),
        _ => return Err(Error::InvalidJob("invalid GC task scope tag")),
      };
      let range_cnt = core.u32()? as usize;
      let mut range_li = Vec::with_capacity(range_cnt.min(64));
      for _ in 0..range_cnt {
        let start = core.raw()?.to_vec();
        let end = core.raw()?.to_vec();
        range_li.push((start, end));
      }
      (
        task_id,
        tenant_id,
        keyspace_id,
        slot,
        drop_ts,
        drop_start_ts,
        prefix,
        scope_id,
        range_li,
      )
    };
    Ok(Self {
      task_id,
      tenant_id,
      keyspace_id,
      slot,
      drop_ts,
      drop_start_ts,
      prefix,
      scope_id,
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
    GcPrefix::Valkey {
      tenant_gen,
      space,
      db_id,
      version,
    } => {
      core.u8(PREFIX_VALKEY);
      core.u64(tenant_gen);
      core.u8(space);
      core.u64(db_id);
      core.u64(version);
    }
    GcPrefix::ValkeyGen { tenant_gen } => {
      core.u8(PREFIX_VALKEY_GEN);
      core.u64(tenant_gen);
    }
  }
}

/// Encodes one keyspace slot: control plane is zero, an engine is its tag plus
/// one.
fn slot_tag(slot: KeyspaceSlot) -> u8 {
  match slot {
    KeyspaceSlot::Sys => 0,
    KeyspaceSlot::Engine(kind) => kind as u8 + 1,
  }
}

/// Decodes one keyspace slot tag.
fn decode_slot(tag: u8) -> Result<KeyspaceSlot> {
  match tag {
    0 => Ok(KeyspaceSlot::Sys),
    _ => EngineKind::from_tag(tag - 1)
      .map(KeyspaceSlot::Engine)
      .ok_or(Error::InvalidJob("invalid GC task slot tag")),
  }
}

/// Infers the slot of a keyspace from its engine suffix.
fn slot_of_keyspace_name(name: &str) -> KeyspaceSlot {
  name
    .rsplit_once('_')
    .and_then(|(_, suffix)| EngineKind::from_name(suffix))
    .map_or(KeyspaceSlot::Sys, KeyspaceSlot::Engine)
}

/// Decodes the verified safe prefix of one task.
fn decode_prefix(core: &mut WireReader<'_>) -> Result<GcPrefix> {
  match core.u8()? {
    PREFIX_SQL => Ok(GcPrefix::Sql(core.i64()?)),
    PREFIX_VALKEY => {
      let tenant_gen = core.u64()?;
      let space = core.u8()?;
      if space > VALKEY_SPACE_ROTATION {
        return Err(Error::InvalidJob("invalid Valkey physical space"));
      }
      Ok(GcPrefix::Valkey {
        tenant_gen,
        space,
        db_id: core.u64()?,
        version: core.u64()?,
      })
    }
    PREFIX_VALKEY_GEN => Ok(GcPrefix::ValkeyGen {
      tenant_gen: core.u64()?,
    }),
    _ => Err(Error::InvalidJob("invalid GC task prefix tag")),
  }
}
