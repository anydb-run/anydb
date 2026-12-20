//! Forward-compatible `SYS_DDL_JOB` value codecs.
//!
//! Every persisted value is one [`EnvelopeWriter`] value: a fixed core body
//! followed by an optional TLV trailer. A newer writer may append core bytes or
//! non-critical trailer items; an older reader stops at its known core prefix
//! and skips the rest, so a rolling upgrade never has to rewrite a job row.

use anydb_base::{ColId, EnvelopeReader, EnvelopeWriter};
use anydb_catalog::{
  ColumnMeta, IndexMeta, decode_column, decode_index, encode_column, encode_index,
  wire::{Reader as CatalogReader, Writer as CatalogWriter},
};

use crate::error::{Error, Result};

/// Envelope version of one persisted [`DdlJob`].
const JOB_ENVELOPE_VER: u8 = 2;
/// Envelope version of one persisted [`JobCheckpoint`].
const CHECKPOINT_ENVELOPE_VER: u8 = 3;
/// Envelope version of one persisted [`AddColumnJobSpec`].
const ADD_COLUMN_ENVELOPE_VER: u8 = 1;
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
  /// Add one column through the durable online state machine.
  AddColumn = 7,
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
      7 => Self::AddColumn,
      _ => return Err(Error::InvalidJob("unknown DDL kind")),
    })
  }
}

/// Execution mode persisted with one durable `ADD COLUMN` job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum AddColumnMode {
  /// Proven constant/stable missing value or nullable column; zero row writes.
  #[default]
  MetadataOnly = 0,
  /// Volatile default expression evaluated per missing row during backfill.
  VolatileBackfill = 1,
  /// Stored generated column recomputed per missing row during backfill.
  GeneratedBackfill = 2,
  /// `NOT NULL` column without a proven non-null missing value; validates rows
  /// after the `WriteReorg` barrier before publication.
  ValidateNotNull = 3,
}

impl AddColumnMode {
  /// Decodes the on-disk discriminant.
  pub fn from_u8(raw: u8) -> Result<Self> {
    Ok(match raw {
      0 => Self::MetadataOnly,
      1 => Self::VolatileBackfill,
      2 => Self::GeneratedBackfill,
      3 => Self::ValidateNotNull,
      _ => return Err(Error::InvalidJob("unknown add-column mode")),
    })
  }

  /// Whether this mode must stop at `WriteReorg` before publishing `Public`.
  #[inline]
  pub const fn needs_barrier(self) -> bool {
    !matches!(self, Self::MetadataOnly)
  }

  /// Whether this mode rewrites historical rows with a per-row backfill.
  #[inline]
  pub const fn needs_backfill(self) -> bool {
    matches!(self, Self::VolatileBackfill | Self::GeneratedBackfill)
  }
}

/// Durable identity, bound column definition, execution mode, and progress of
/// one online `ADD COLUMN` job.
#[derive(Debug, Clone, PartialEq)]
pub struct AddColumnJobSpec {
  /// Non-reusable job identifier owning this column transition.
  pub job_id: u64,
  /// Table schema generation observed when this job was created.
  pub table_version: u64,
  /// Full bound column definition captured at job creation.
  pub column: ColumnMeta,
  /// Persisted execution/backfill strategy.
  pub mode: AddColumnMode,
  /// Primary-key handle column used to scan rows.
  pub handle_col: ColId,
  /// Last committed scan cursor; empty starts at the beginning of the table.
  pub cursor: Vec<u8>,
  /// Rows processed before `cursor`.
  pub applied_n: u64,
}

impl AddColumnJobSpec {
  /// Encodes the full add-column job specification.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut out = EnvelopeWriter::new(ADD_COLUMN_ENVELOPE_VER, 0);
    {
      let core = out.core()?;
      core.u64(self.job_id);
      core.u64(self.table_version);
      core.u8(self.mode as u8);
      core.u32(self.handle_col.get());
      core.u64(self.applied_n);
      core.raw(&self.cursor)?;
      let mut writer = CatalogWriter::with_capacity(64);
      encode_column(&mut writer, &self.column)?;
      match self.column.enum_type_oid {
        Some(oid) => {
          writer.u8(1);
          writer.u32(oid);
        }
        None => writer.u8(0),
      }
      writer.u8(u8::from(self.column.has_non_finite_numeric));
      core.raw(&writer.buf)?;
    }
    Ok(out.finish()?)
  }

  /// Decodes a persisted add-column job specification.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut envelope = EnvelopeReader::parse(raw)?;
    if envelope.version() != ADD_COLUMN_ENVELOPE_VER {
      return Err(Error::InvalidJob("unknown add-column job version"));
    }
    let (job_id, table_version, mode, handle_col, applied_n, cursor, column) = {
      let core = envelope.core();
      let job_id = core.u64()?;
      let table_version = core.u64()?;
      let mode = AddColumnMode::from_u8(core.u8()?)?;
      let handle_col = ColId::new(core.u32()?);
      let applied_n = core.u64()?;
      let cursor = core.raw()?.to_vec();
      let col_raw = core.raw()?;
      let mut reader = CatalogReader::new(col_raw);
      let mut column = decode_column(&mut reader)?;
      column.enum_type_oid = match reader.u8()? {
        0 => None,
        1 => Some(reader.u32()?),
        _ => return Err(Error::InvalidJob("invalid enum oid flag in add-column job")),
      };
      column.has_non_finite_numeric = match reader.u8()? {
        0 => false,
        1 => true,
        _ => {
          return Err(Error::InvalidJob(
            "invalid non-finite flag in add-column job",
          ));
        }
      };
      (
        job_id,
        table_version,
        mode,
        handle_col,
        applied_n,
        cursor,
        column,
      )
    };
    skip_trailer(&mut envelope)?;
    Ok(Self {
      job_id,
      table_version,
      column,
      mode,
      handle_col,
      cursor,
      applied_n,
    })
  }

  /// Whether `column` and `mode` represent the exact same bound column
  /// definition as this persisted job (ignoring lifecycle state and slot id).
  pub fn matches_definition(&self, column: &ColumnMeta, mode: AddColumnMode) -> bool {
    self.mode == mode
      && self.column.name == column.name
      && self.column.pg_type == column.pg_type
      && self.column.elem_type == column.elem_type
      && self.column.typmod == column.typmod
      && self.column.not_null == column.not_null
      && self.column.default_val == column.default_val
      && self.column.missing_val == column.missing_val
      && self.column.attgenerated == column.attgenerated
      && self.column.enum_type_oid == column.enum_type_oid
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
        let mut reader = CatalogReader::from_wire(*core);
        let index = decode_index(&mut reader)?;
        *core = *reader;
        Some(index)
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

/// One queued DDL operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlJob {
  /// Monotonic job identifier allocated from `SYS_AUTOID`.
  pub job_id: u64,
  /// Org owning the object.
  pub org_id: u64,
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
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    table_id: u64,
    kind: DdlKind,
  ) -> Self {
    Self {
      job_id,
      org_id,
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
      core.u64(self.org_id);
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
    let (job_id, org_id, db_id, schema_id, table_id, kind, state) = {
      let core = envelope.core();
      let job_id = core.u64()?;
      let org_id = core.u64()?;
      let db_id = core.u64()?;
      let schema_id = core.u64()?;
      let table_id = core.u64()?;
      let kind = DdlKind::from_u8(core.u8()?)?;
      let state = DdlJobState::from_u8(core.u8()?)?;
      (job_id, org_id, db_id, schema_id, table_id, kind, state)
    };
    let mut payload = Vec::new();
    while let Some(item) = envelope.next_tlv(&[JOB_PAYLOAD_TLV])? {
      if item.id() == JOB_PAYLOAD_TLV {
        payload = item.payload().to_vec();
      }
    }
    Ok(Self {
      job_id,
      org_id,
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

  /// Decodes the durable add-column specification of this job.
  pub fn add_column_spec(&self) -> Result<AddColumnJobSpec> {
    AddColumnJobSpec::decode(&self.payload)
  }

  /// Replaces the durable add-column specification of this job.
  pub fn set_add_column_spec(&mut self, spec: &AddColumnJobSpec) -> Result<()> {
    self.payload = spec.encode()?;
    Ok(())
  }
}

/// Skips every trailer item, rejecting an unknown critical tag.
fn skip_trailer(envelope: &mut EnvelopeReader<'_>) -> Result<()> {
  while envelope.next_tlv(&[])?.is_some() {}
  Ok(())
}
