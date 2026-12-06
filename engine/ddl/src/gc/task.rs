//! Durable `SYS_GC_TASK` row codec.

use super::GcRange;
use crate::error::{Error, Result};

/// Magic header for persisted `SYS_GC_TASK` rows.
const GC_TASK_MAGIC: [u8; 4] = *b"GCTK";
/// Current persisted `SYS_GC_TASK` format version.
const GC_TASK_VERSION: u8 = 2;
/// Fixed task body before the variable scope and range tail.
const GC_TASK_FIXED_LEN: usize = 4 + 1 + 8 * 4 + 8 + 1 + 4;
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
  /// Physical table or shared template identifier.
  pub phys_table_id: i64,
  /// Mode A scope that became unreachable, when applicable.
  pub scope_id: Option<u64>,
  /// Logical ranges to destroy.
  pub range_li: Vec<GcRange>,
}

impl GcTask {
  /// Builds an open task before the DDL transaction assigns its commit.
  pub fn new(
    task_id: u64,
    tenant_id: u64,
    drop_start_ts: u64,
    phys_table_id: i64,
    scope_id: Option<u64>,
    range_li: Vec<GcRange>,
  ) -> Self {
    Self {
      task_id,
      tenant_id,
      drop_ts: 0,
      drop_start_ts,
      phys_table_id,
      scope_id,
      range_li,
    }
  }

  /// Whether the DDL transaction that created this task already committed.
  #[inline]
  pub const fn is_finalised(&self) -> bool {
    self.drop_ts != 0
  }

  /// Serializes one GC task for durable storage in `SYS_GC_TASK`.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let range_tail: usize = self
      .range_li
      .iter()
      .map(|(start, end)| 8 + start.len() + end.len())
      .sum();
    let mut out =
      Vec::with_capacity(GC_TASK_FIXED_LEN + usize::from(self.scope_id.is_some()) * 8 + range_tail);
    out.extend_from_slice(&GC_TASK_MAGIC);
    out.push(GC_TASK_VERSION);
    out.extend_from_slice(&self.task_id.to_le_bytes());
    out.extend_from_slice(&self.tenant_id.to_le_bytes());
    out.extend_from_slice(&self.drop_ts.to_le_bytes());
    out.extend_from_slice(&self.drop_start_ts.to_le_bytes());
    out.extend_from_slice(&self.phys_table_id.to_le_bytes());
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
    let phys_table_id = i64::from_le_bytes(take_u64(&mut rest)?.to_le_bytes());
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
      phys_table_id,
      scope_id,
      range_li,
    })
  }
}
