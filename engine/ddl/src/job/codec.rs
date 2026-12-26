//! `icode`-backed `SYS_DDL_JOB` codecs.
//!
//! Every persisted job, checkpoint, and `ADD COLUMN` descriptor uses single-pass
//! `icode` columnar encoding with trailing `#[icode(default)]` extension slots.

use anydb_base::ColId;
use anydb_catalog::{
  ColumnMeta, IndexMeta, decode_column, decode_index, encode_column, encode_index,
  wire::{Reader as CatalogReader, Writer as CatalogWriter},
};

use crate::error::{Error, Result};

/// Operation requested by one DDL job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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

/// Execution mode persisted with one durable `ADD COLUMN` job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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

#[derive(icode::Encode)]
struct WireAddColumnSpecEnc<'a> {
  job_id: u64,
  table_version: u64,
  mode: AddColumnMode,
  handle_col: u32,
  applied_n: u64,
  cursor: &'a [u8],
  column_raw: &'a [u8],
  enum_type_oid: Option<u32>,
  has_non_finite_numeric: bool,
  #[icode(default)]
  reserved: Option<&'a [u8]>,
}

#[derive(icode::Decode)]
struct WireAddColumnSpecDec {
  job_id: u64,
  table_version: u64,
  mode: AddColumnMode,
  handle_col: u32,
  applied_n: u64,
  cursor: Vec<u8>,
  column_raw: Vec<u8>,
  enum_type_oid: Option<u32>,
  has_non_finite_numeric: bool,
  #[icode(default)]
  reserved: Option<Vec<u8>>,
}

impl AddColumnJobSpec {
  /// Encodes the full add-column job specification.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut writer = CatalogWriter::with_capacity(64);
    encode_column(&mut writer, &self.column)?;
    Ok(icode::encode(&WireAddColumnSpecEnc {
      job_id: self.job_id,
      table_version: self.table_version,
      mode: self.mode,
      handle_col: self.handle_col.get(),
      applied_n: self.applied_n,
      cursor: &self.cursor,
      column_raw: &writer.buf,
      enum_type_oid: self.column.enum_type_oid,
      has_non_finite_numeric: self.column.has_non_finite_numeric,
      reserved: None,
    }))
  }

  /// Decodes a persisted add-column job specification.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire: WireAddColumnSpecDec =
      icode::decode(raw).map_err(|_| Error::InvalidJob("invalid add-column job payload"))?;
    let _ = wire.reserved;
    let mut reader = CatalogReader::new(&wire.column_raw);
    let mut column = decode_column(&mut reader)?;
    if !reader.is_empty() {
      return Err(Error::InvalidJob("trailing bytes in add-column column"));
    }
    column.enum_type_oid = wire.enum_type_oid;
    column.has_non_finite_numeric = wire.has_non_finite_numeric;
    Ok(Self {
      job_id: wire.job_id,
      table_version: wire.table_version,
      column,
      mode: wire.mode,
      handle_col: ColId::new(wire.handle_col),
      cursor: wire.cursor,
      applied_n: wire.applied_n,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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
  pub index: Option<IndexMeta>,
}

#[derive(icode::Encode)]
struct WireCheckpointEnc<'a> {
  object_id: u64,
  applied_n: u64,
  cursor: &'a [u8],
  index_raw: Option<&'a [u8]>,
  #[icode(default)]
  reserved: Option<&'a [u8]>,
}

#[derive(icode::Decode)]
struct WireCheckpointDec {
  object_id: u64,
  applied_n: u64,
  cursor: Vec<u8>,
  index_raw: Option<Vec<u8>>,
  #[icode(default)]
  reserved: Option<Vec<u8>>,
}

impl JobCheckpoint {
  /// Encodes the checkpoint into a job payload.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let index_buf = match &self.index {
      Some(index) => {
        let mut writer = CatalogWriter::with_capacity(64);
        encode_index(&mut writer, index)?;
        Some(writer.buf)
      }
      None => None,
    };
    Ok(icode::encode(&WireCheckpointEnc {
      object_id: self.object_id,
      applied_n: self.applied_n,
      cursor: &self.cursor,
      index_raw: index_buf.as_deref(),
      reserved: None,
    }))
  }

  /// Decodes a job payload into a checkpoint.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire: WireCheckpointDec =
      icode::decode(raw).map_err(|_| Error::InvalidJob("invalid DDL checkpoint payload"))?;
    let _ = wire.reserved;
    let index = match wire.index_raw.as_deref() {
      Some(buf) => {
        let mut reader = CatalogReader::new(buf);
        let decoded = decode_index(&mut reader)?;
        if !reader.is_empty() {
          return Err(Error::InvalidJob("trailing bytes in DDL checkpoint index"));
        }
        Some(decoded)
      }
      None => None,
    };
    Ok(Self {
      object_id: wire.object_id,
      applied_n: wire.applied_n,
      cursor: wire.cursor,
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
  /// Operation payload, normally one encoded [`JobCheckpoint`] or [`AddColumnJobSpec`].
  pub payload: Vec<u8>,
}

#[derive(icode::Encode)]
struct WireDdlJobEnc<'a> {
  job_id: u64,
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  kind: DdlKind,
  state: DdlJobState,
  payload: &'a [u8],
  #[icode(default)]
  reserved: Option<&'a [u8]>,
}

#[derive(icode::Decode)]
struct WireDdlJobDec {
  job_id: u64,
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  kind: DdlKind,
  state: DdlJobState,
  payload: Vec<u8>,
  #[icode(default)]
  reserved: Option<Vec<u8>>,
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
    Ok(icode::encode(&WireDdlJobEnc {
      job_id: self.job_id,
      org_id: self.org_id,
      db_id: self.db_id,
      schema_id: self.schema_id,
      table_id: self.table_id,
      kind: self.kind,
      state: self.state,
      payload: &self.payload,
      reserved: None,
    }))
  }

  /// Decodes a job value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire: WireDdlJobDec =
      icode::decode(raw).map_err(|_| Error::InvalidJob("invalid DDL job payload"))?;
    let _ = wire.reserved;
    Ok(Self {
      job_id: wire.job_id,
      org_id: wire.org_id,
      db_id: wire.db_id,
      schema_id: wire.schema_id,
      table_id: wire.table_id,
      kind: wire.kind,
      state: wire.state,
      payload: wire.payload,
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
