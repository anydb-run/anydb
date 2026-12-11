//! Durable `SYS_GC_TASK` row codec.

use super::GcRange;
use crate::error::{Error, Result};

/// Magic header for persisted `SYS_GC_TASK` rows.
const GC_TASK_MAGIC: [u8; 4] = *b"GCTK";
/// Current persisted `SYS_GC_TASK` format version.
const GC_TASK_VERSION: u8 = 4;
/// Fixed task body before the variable scope and range tail.
const GC_TASK_FIXED_LEN: usize = 4 + 1 + 8 * 4 + 1 + 8 + 1 + 4;
/// Prefix tag of a verified SQL physical table.
const PREFIX_SQL: u8 = 0;
/// Prefix tag of a Valkey container version interval.
const PREFIX_VALKEY: u8 = 1;
/// `v{tenant}{space}{database}` prefix length in bytes.
const VALKEY_DB_PREFIX_LEN: usize = 1 + 8 + 1 + 8;
/// Rotation space marker of a Valkey physical database; `0` is identity.
const VALKEY_SPACE_ROTATION: u8 = 1;
/// Version tag embedded in a Valkey container key.
const VALKEY_VERSION_TAG: u8 = b'V';
/// Exclusive end tag of a Valkey container version at `u64::MAX`.
const VALKEY_VERSION_END_TAG: u8 = b'W';

/// Verified safe prefix that owns every range of one GC task.
///
/// A task may only destroy keys below exactly one namespace: the physical
/// table prefix `t{phys}` of the SQL layout, or the container version interval
/// `v{tenant}{space}{database}V{version}` of the Valkey layout. Encoding the prefix
/// beside the ranges lets the worker reject a task that crosses engines before
/// any range reaches `unsafe_destroy_range`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcPrefix {
  /// SQL physical table `t{phys_table_id}`.
  Sql(i64),
  /// Valkey container version `v{tenant}{space}{db_id}V{version}`.
  Valkey {
    /// Physical namespace of the database: identity or rotation.
    space: u8,
    /// Database owning the container.
    db_id: u64,
    /// Container version that became unreachable.
    version: u64,
  },
}

/// Target of one Valkey container-version GC task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValkeyGcTarget {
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
        space,
        db_id,
        version,
      } => valkey_version_bounds(tenant_id, space, db_id, version),
    }
  }

  /// Physical table identifier of a SQL prefix.
  #[inline]
  pub const fn phys_table_id(self) -> Option<i64> {
    match self {
      Self::Sql(phys_table_id) => Some(phys_table_id),
      Self::Valkey { .. } => None,
    }
  }

  /// Encodes the tag and body of this prefix.
  fn encode(self, out: &mut Vec<u8>) {
    match self {
      Self::Sql(phys_table_id) => {
        out.push(PREFIX_SQL);
        out.extend_from_slice(&phys_table_id.to_le_bytes());
      }
      Self::Valkey {
        space,
        db_id,
        version,
      } => {
        out.push(PREFIX_VALKEY);
        out.push(space);
        out.extend_from_slice(&db_id.to_le_bytes());
        out.extend_from_slice(&version.to_le_bytes());
      }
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
        space: target.space,
        db_id: target.db_id,
        version: target.version,
      },
      None,
      range_li,
    )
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
    let prefix_len = match self.prefix {
      GcPrefix::Sql(_) => 1 + 8,
      GcPrefix::Valkey { .. } => 1 + 1 + 8 + 8,
    };
    let range_tail: usize = self
      .range_li
      .iter()
      .map(|(start, end)| 8 + start.len() + end.len())
      .sum();
    let mut out = Vec::with_capacity(
      GC_TASK_FIXED_LEN + prefix_len + usize::from(self.scope_id.is_some()) * 8 + range_tail,
    );
    out.extend_from_slice(&GC_TASK_MAGIC);
    out.push(GC_TASK_VERSION);
    out.extend_from_slice(&self.task_id.to_le_bytes());
    out.extend_from_slice(&self.tenant_id.to_le_bytes());
    out.extend_from_slice(&self.drop_ts.to_le_bytes());
    out.extend_from_slice(&self.drop_start_ts.to_le_bytes());
    self.prefix.encode(&mut out);
    match self.scope_id {
      Some(scope) => {
        out.push(1);
        out.extend_from_slice(&scope.to_le_bytes());
      }
      None => out.push(0),
    }
    let range_cnt =
      u32::try_from(self.range_li.len()).map_err(|_| Error::InvalidJob("too many GC ranges"))?;
    out.extend_from_slice(&range_cnt.to_le_bytes());
    for (start, end) in &self.range_li {
      let start_len =
        u32::try_from(start.len()).map_err(|_| Error::InvalidJob("GC start key too long"))?;
      let end_len =
        u32::try_from(end.len()).map_err(|_| Error::InvalidJob("GC end key too long"))?;
      out.extend_from_slice(&start_len.to_le_bytes());
      out.extend_from_slice(start);
      out.extend_from_slice(&end_len.to_le_bytes());
      out.extend_from_slice(end);
    }
    Ok(out)
  }

  /// Decodes one persisted `SYS_GC_TASK` row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() < 5 || raw[..4] != GC_TASK_MAGIC || raw[4] != GC_TASK_VERSION {
      return Err(Error::InvalidJob("malformed GC task header"));
    }
    let mut rest = &raw[5..];
    let take_u32 = |buf: &mut &[u8]| -> Result<u32> {
      let word: [u8; 4] = buf
        .get(..4)
        .ok_or(Error::InvalidJob("truncated GC task"))?
        .try_into()
        .map_err(|_| Error::InvalidJob("truncated GC task"))?;
      *buf = &buf[4..];
      Ok(u32::from_le_bytes(word))
    };
    let take_u64 = |buf: &mut &[u8]| -> Result<u64> {
      let word: [u8; 8] = buf
        .get(..8)
        .ok_or(Error::InvalidJob("truncated GC task"))?
        .try_into()
        .map_err(|_| Error::InvalidJob("truncated GC task"))?;
      *buf = &buf[8..];
      Ok(u64::from_le_bytes(word))
    };
    let task_id = take_u64(&mut rest)?;
    let tenant_id = take_u64(&mut rest)?;
    let drop_ts = take_u64(&mut rest)?;
    let drop_start_ts = take_u64(&mut rest)?;
    let prefix_tag = *rest
      .first()
      .ok_or(Error::InvalidJob("truncated GC task prefix"))?;
    rest = &rest[1..];
    let prefix = match prefix_tag {
      PREFIX_SQL => {
        let word = take_u64(&mut rest)?;
        GcPrefix::Sql(i64::from_le_bytes(word.to_le_bytes()))
      }
      PREFIX_VALKEY => {
        let space = *rest
          .first()
          .ok_or(Error::InvalidJob("truncated GC task prefix"))?;
        rest = &rest[1..];
        if space > VALKEY_SPACE_ROTATION {
          return Err(Error::InvalidJob("invalid Valkey physical space"));
        }
        GcPrefix::Valkey {
          space,
          db_id: take_u64(&mut rest)?,
          version: take_u64(&mut rest)?,
        }
      }
      _ => return Err(Error::InvalidJob("invalid GC task prefix tag")),
    };
    let has_scope = *rest
      .first()
      .ok_or(Error::InvalidJob("truncated GC task scope"))?;
    rest = &rest[1..];
    let scope_id = match has_scope {
      0 => None,
      1 => Some(take_u64(&mut rest)?),
      _ => return Err(Error::InvalidJob("invalid GC task scope tag")),
    };
    let range_cnt = take_u32(&mut rest)? as usize;
    let mut range_li = Vec::with_capacity(range_cnt.min(64));
    for _ in 0..range_cnt {
      let start_len = take_u32(&mut rest)? as usize;
      let start = rest
        .get(..start_len)
        .ok_or(Error::InvalidJob("truncated GC start key"))?
        .to_vec();
      rest = &rest[start_len..];
      let end_len = take_u32(&mut rest)? as usize;
      let end = rest
        .get(..end_len)
        .ok_or(Error::InvalidJob("truncated GC end key"))?
        .to_vec();
      rest = &rest[end_len..];
      range_li.push((start, end));
    }
    if !rest.is_empty() {
      return Err(Error::InvalidJob("trailing GC task bytes"));
    }
    Ok(Self {
      task_id,
      tenant_id,
      drop_ts,
      drop_start_ts,
      prefix,
      scope_id,
      range_li,
    })
  }
}

/// Builds `[v{tenant}{space}{database}V{version}, ...V{version + 1})`.
///
/// The space marker follows the Valkey physical layout, so a task over a
/// rotated database destroys the rotation namespace instead of aliasing the
/// identity database that shares the same numeric identifier.
fn valkey_version_bounds(tenant_id: u64, space: u8, db_id: u64, version: u64) -> GcRange {
  let mut start = Vec::with_capacity(VALKEY_DB_PREFIX_LEN + 1 + 8);
  start.push(b'v');
  start.extend_from_slice(&tenant_id.to_be_bytes());
  start.push(space);
  start.extend_from_slice(&db_id.to_be_bytes());
  start.push(VALKEY_VERSION_TAG);
  start.extend_from_slice(&version.to_be_bytes());
  let mut end = start[..VALKEY_DB_PREFIX_LEN].to_vec();
  if version == u64::MAX {
    end.push(VALKEY_VERSION_END_TAG);
  } else {
    end.push(VALKEY_VERSION_TAG);
    end.extend_from_slice(&(version + 1).to_be_bytes());
  }
  (start, end)
}
