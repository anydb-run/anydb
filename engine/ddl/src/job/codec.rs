//! Forward-compatible `SYS_DDL_JOB` value codecs.
//!
//! Every persisted value is one [`EnvelopeWriter`] value: a fixed core body
//! followed by an optional TLV trailer. A newer writer may append core bytes or
//! non-critical trailer items; an older reader stops at its known core prefix
//! and skips the rest, so a rolling upgrade never has to rewrite a job row.

use anydb_base::{
  ColId, EnvelopeReader, EnvelopeWriter, IndexId, WireReader, WireWriter,
};
use anydb_catalog::{IndexKeyAttr, IndexKind, IndexMeta, IndexState};
use core::str;

use crate::error::{Error, Result};

/// Envelope version of one persisted [`DdlJob`].
const JOB_ENVELOPE_VER: u8 = 2;
/// Envelope version of one persisted [`JobCheckpoint`].
const CHECKPOINT_ENVELOPE_VER: u8 = 3;
/// Non-critical trailer item carrying the opaque job payload.
const JOB_PAYLOAD_TLV: u16 = 1;

/// Operation requested by one DDL job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum DdlKind {
  /// Create a table and publish its descriptor.
  #[default]
  CreateTable = 0,
  /// Alter a table descriptor.
  AlterTable = 1,
  /// Swap the physical table id or scope.
  TruncateTable = 2,
  /// Detach the table descriptor and schedule its ranges.
  DropTable = 3,
  /// Build a secondary index.
  CreateIndex = 4,
  /// Drop a secondary index.
  DropIndex = 5,
  /// Restore one table to a prior timestamp.
  FlashbackTable = 6,
}

impl DdlKind {
  /// Decodes the on-disk discriminant.
  pub fn from_u8(raw: u8) -> Result<Self> {
    Ok(match raw {
      0 => Self::CreateTable,
      1 => Self::AlterTable,
      2 => Self::TruncateTable,
      3 => Self::DropTable,
      4 => Self::CreateIndex,
      5 => Self::DropIndex,
      6 => Self::FlashbackTable,
      _ => return Err(Error::InvalidJob("unknown DDL kind")),
    })
  }
}

/// Lifecycle of one queued job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum DdlJobState {
  /// Waiting for its shard worker.
  #[default]
  Pending = 0,
  /// Currently executing.
  Running = 1,
  /// Finished successfully.
  Done = 2,
  /// Finished with an error and kept in the archive.
  Failed = 3,
}

impl DdlJobState {
  /// Decodes the on-disk discriminant.
  pub fn from_u8(raw: u8) -> Result<Self> {
    Ok(match raw {
      0 => Self::Pending,
      1 => Self::Running,
      2 => Self::Done,
      3 => Self::Failed,
      _ => return Err(Error::InvalidJob("unknown DDL state")),
    })
  }

  /// Whether the job no longer occupies the active queue.
  #[inline]
  pub const fn is_terminal(self) -> bool {
    matches!(self, Self::Done | Self::Failed)
  }
}

/// Durable resumable cursor of one DDL job.
///
/// A crashed worker leaves the cursor it last committed, so the next worker
/// resumes the scan instead of rewriting the prefix a second time.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct JobCheckpoint {
  /// Object the job operates on, such as an index identifier.
  pub object_id: u64,
  /// Logical key the next scan starts from; empty starts at the prefix.
  pub cursor: Vec<u8>,
  /// Rows applied before `cursor`.
  pub applied_n: u64,
  /// Index definition this job was created for.
  ///
  /// Persisting the definition with the job makes the first submitted state
  /// self-describing: a fresh worker can rebuild the descriptor even when a
  /// crash landed between the job commit and the first descriptor commit.
  pub index: Option<IndexMeta>,
}

impl JobCheckpoint {
  /// Encodes the checkpoint into a job payload.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut out = EnvelopeWriter::new(CHECKPOINT_ENVELOPE_VER, 0);
    {
      let core = out.core()?;
      core.u64(self.object_id);
      core.u64(self.applied_n);
      core.raw(&self.cursor)?;
      core.bool(self.index.is_some());
      if let Some(index) = &self.index {
        encode_index(core, index)?;
      }
    }
    Ok(out.finish()?)
  }

  /// Decodes a job payload into a checkpoint.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut envelope = EnvelopeReader::parse(raw)?;
    if envelope.version() != CHECKPOINT_ENVELOPE_VER {
      return Err(Error::InvalidJob("unknown DDL checkpoint version"));
    }
    let (object_id, applied_n, cursor, index) = {
      let core = envelope.core();
      let object_id = core.u64()?;
      let applied_n = core.u64()?;
      let cursor = core.raw()?.to_vec();
      let index = if core.bool()? {
        Some(decode_index(core)?)
      } else {
        None
      };
      (object_id, applied_n, cursor, index)
    };
    skip_trailer(&mut envelope)?;
    Ok(Self {
      object_id,
      applied_n,
      cursor,
      index,
    })
  }
}

/// Encodes one index definition into a job checkpoint.
fn encode_index(w: &mut WireWriter, index: &IndexMeta) -> Result<()> {
  w.u64(index.index_id.get());
  w.text(index.name.as_str())?;
  w.u32(index.pg_oid);
  push_len(w, index.key_col_li.len())?;
  for col in &index.key_col_li {
    w.u32(col.get());
  }
  push_len(w, index.key_attr_li.len())?;
  for attr in &index.key_attr_li {
    w.text(attr.collation.as_str())?;
    w.text(attr.opclass.as_str())?;
  }
  push_len(w, index.include_col_li.len())?;
  for col in &index.include_col_li {
    w.u32(col.get());
  }
  w.bool(index.unique);
  w.bool(index.nulls_not_distinct);
  w.opt_raw(index.expr_raw.as_deref())?;
  w.opt_raw(index.pred_raw.as_deref())?;
  w.u8(index.state.as_u8());
  w.u8(index.kind.tag());
  w.raw(index.kind.raw())?;
  Ok(())
}

/// Writes one collection length that fits the wire format.
fn push_len(w: &mut WireWriter, len: usize) -> Result<()> {
  let len = u32::try_from(len).map_err(|_| Error::InvalidJob("index checkpoint too large"))?;
  w.u32(len);
  Ok(())
}

/// Reads a collection length bounded by the bytes left in the reader.
fn read_len(r: &mut WireReader<'_>, min_item: usize) -> Result<usize> {
  let len = usize::try_from(r.u32()?).map_err(|_| Error::InvalidJob("corrupt index length"))?;
  if min_item > 0 && len > r.remaining() / min_item {
    return Err(Error::InvalidJob("corrupt index length"));
  }
  Ok(len)
}

/// Decodes one index definition from a job checkpoint.
fn decode_index(r: &mut WireReader<'_>) -> Result<IndexMeta> {
  let index_id = IndexId::new(r.u64()?);
  let name = read_text(r)?.into();
  let pg_oid = r.u32()?;
  let key_n = read_len(r, 4)?;
  let mut key_col_li = Vec::with_capacity(key_n);
  for _ in 0..key_n {
    key_col_li.push(ColId::new(r.u32()?));
  }
  let attr_n = read_len(r, 8)?;
  let mut key_attr_li = Vec::with_capacity(attr_n);
  for _ in 0..attr_n {
    let collation = read_text(r)?.into();
    let opclass = read_text(r)?.into();
    key_attr_li.push(IndexKeyAttr { collation, opclass });
  }
  let include_n = read_len(r, 4)?;
  let mut include_col_li = Vec::with_capacity(include_n);
  for _ in 0..include_n {
    include_col_li.push(ColId::new(r.u32()?));
  }
  let unique = r.bool()?;
  let nulls_not_distinct = r.bool()?;
  let expr_raw = r.opt_raw()?.map(<[u8]>::to_vec);
  let pred_raw = r.opt_raw()?.map(<[u8]>::to_vec);
  let state = match r.u8()? {
    0 => IndexState::Absent,
    1 => IndexState::DeleteOnly,
    2 => IndexState::WriteOnly,
    3 => IndexState::WriteReorg,
    4 => IndexState::Public,
    _ => return Err(Error::InvalidJob("unknown index state")),
  };
  let kind = IndexKind::from_tag_raw(r.u8()?, r.raw()?.to_vec())
    .map_err(|_| Error::InvalidJob("unknown index kind"))?;
  Ok(IndexMeta {
    index_id,
    name,
    pg_oid,
    key_col_li,
    key_attr_li,
    include_col_li,
    unique,
    nulls_not_distinct,
    expr_raw,
    pred_raw,
    state,
    kind,
  })
}

/// Reads one UTF-8 string from the wire.
fn read_text<'a>(r: &mut WireReader<'a>) -> Result<&'a str> {
  str::from_utf8(r.raw()?).map_err(|_| Error::InvalidJob("index name is not UTF-8"))
}

/// One queued DDL operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlJob {
  /// Monotonic job identifier allocated from `SYS_AUTOID`.
  pub job_id: u64,
  /// Tenant owning the object.
  pub tenant_id: u64,
  /// Database owning the object.
  pub db_id: u64,
  /// Schema owning the object.
  pub schema_id: u64,
  /// Logical table identifier.
  pub table_id: u64,
  /// Requested operation.
  pub kind: DdlKind,
  /// Lifecycle state.
  pub state: DdlJobState,
  /// Opaque operation payload, normally one [`JobCheckpoint`].
  pub payload: Vec<u8>,
}

impl DdlJob {
  /// Builds a pending job.
  pub fn new(
    job_id: u64,
    tenant_id: u64,
    db_id: u64,
    schema_id: u64,
    table_id: u64,
    kind: DdlKind,
  ) -> Self {
    Self {
      job_id,
      tenant_id,
      db_id,
      schema_id,
      table_id,
      kind,
      state: DdlJobState::Pending,
      payload: Vec::new(),
    }
  }

  /// Encodes the job value.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut out = EnvelopeWriter::new(JOB_ENVELOPE_VER, 0);
    {
      let core = out.core()?;
      core.u64(self.job_id);
      core.u64(self.tenant_id);
      core.u64(self.db_id);
      core.u64(self.schema_id);
      core.u64(self.table_id);
      core.u8(self.kind as u8);
      core.u8(self.state as u8);
    }
    if !self.payload.is_empty() {
      out.tlv(JOB_PAYLOAD_TLV, &self.payload)?;
    }
    Ok(out.finish()?)
  }

  /// Decodes a job value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut envelope = EnvelopeReader::parse(raw)?;
    if envelope.version() != JOB_ENVELOPE_VER {
      return Err(Error::InvalidJob("unknown DDL job version"));
    }
    let (job_id, tenant_id, db_id, schema_id, table_id, kind, state) = {
      let core = envelope.core();
      let job_id = core.u64()?;
      let tenant_id = core.u64()?;
      let db_id = core.u64()?;
      let schema_id = core.u64()?;
      let table_id = core.u64()?;
      let kind = DdlKind::from_u8(core.u8()?)?;
      let state = DdlJobState::from_u8(core.u8()?)?;
      (job_id, tenant_id, db_id, schema_id, table_id, kind, state)
    };
    let mut payload = Vec::new();
    while let Some(item) = envelope.next_tlv(&[JOB_PAYLOAD_TLV])? {
      if item.id() == JOB_PAYLOAD_TLV {
        payload = item.payload().to_vec();
      }
    }
    Ok(Self {
      job_id,
      tenant_id,
      db_id,
      schema_id,
      table_id,
      kind,
      state,
      payload,
    })
  }

  /// Decodes the durable resumable cursor of this job.
  pub fn checkpoint(&self) -> Result<JobCheckpoint> {
    JobCheckpoint::decode(&self.payload)
  }

  /// Replaces the durable resumable cursor of this job.
  pub fn set_checkpoint(&mut self, checkpoint: &JobCheckpoint) -> Result<()> {
    self.payload = checkpoint.encode()?;
    Ok(())
  }
}

/// Skips every trailer item, rejecting an unknown critical tag.
fn skip_trailer(envelope: &mut EnvelopeReader<'_>) -> Result<()> {
  while envelope.next_tlv(&[])?.is_some() {}
  Ok(())
}
