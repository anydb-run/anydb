//! `cron_job` (id 20) and `cron_run` (id 21) static table models plus the
//! job/run contract mapping shared by the cron scheduler and relation adapters.

use anydb_spi_cron::{
  CronAction, CronEngineKind, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus,
};
use anydb_spi_type::{
  ColId, ColSchema, Datum, DecodedRow, IndexId, JobId, NodeId, SqlType, TableId, TenantId,
};
use anyframe::{FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame, encode_frame};

use super::{
  col_bool, col_bytes, col_i32, col_i64, col_opt_str, col_str, col_u8, col_u32, col_u64,
  decode_int_handle,
};
use crate::{
  CdcMode, IndexSchema, KeyBuilder, RelErr, RelKey, RelResult, RelRow, RowBuilder, ShardKey,
  StaticHandleLayout, StaticTable, TableKind, TableSchema, WritePolicy, ordkey,
};

/// Primary and shard key for `cron_job`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct CronJobRowKey {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Key column `job_id`.
  pub job_id: u64,
}

impl RelKey for CronJobRowKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    out.push_i64_be(self.job_id as i64);
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    Ok(Self {
      tenant_id: Default::default(),
      job_id: decode_int_handle(bytes)?,
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

/// `cron_job` static table row (id 20).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CronJobRow {
  /// Cron job identifier.
  pub job_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Job name unique within `(tenant_id, username)`.
  pub name: String,
  /// Cron schedule expression.
  pub expr: String,
  /// Timezone offset east of UTC in seconds.
  pub tz_offset_sec: i32,
  /// `icode`-encoded scheduled action payload.
  pub action: Vec<u8>,
  /// Whether scheduling is enabled.
  pub enabled: bool,
  /// Next scheduled fire timestamp in Unix seconds.
  pub next_fire_sec: i64,
  /// Fencing epoch incremented on lease claim.
  pub owner_epoch: u64,
  /// Lease expiration timestamp (epoch ms).
  pub lease_until_ms: u64,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Last update timestamp (epoch ms).
  pub updated_ms: u64,
  /// Target engine kind discriminant (`CRON_ENGINE_PG`, `CRON_ENGINE_WORKER`, `CRON_ENGINE_TRIGGER_EVENT`).
  pub engine_kind: u8,
  /// Effective database user context for engine commands.
  pub username: String,
  /// Logical database name for engine commands.
  pub db_name: String,
  /// Display command aligned with `cron.job.command`.
  pub command: String,
}

impl CronJobRow {
  fn encode_cols(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    out.push_col(ColId::new(1), Datum::Uint8(self.job_id))?;
    out.push_col(ColId::new(2), Datum::Uint8(self.tenant_id))?;
    out.push_col(ColId::new(3), Datum::Text(&self.name))?;
    out.push_col(ColId::new(4), Datum::Text(&self.expr))?;
    out.push_col(ColId::new(5), Datum::Int4(self.tz_offset_sec))?;
    out.push_col(ColId::new(6), Datum::Bytea(&self.action))?;
    out.push_col(ColId::new(7), Datum::Bool(self.enabled))?;
    out.push_col(ColId::new(8), Datum::Int8(self.next_fire_sec))?;
    out.push_col(ColId::new(9), Datum::Uint8(self.owner_epoch))?;
    out.push_col(ColId::new(10), Datum::Uint8(self.lease_until_ms))?;
    out.push_col(ColId::new(11), Datum::Uint8(self.created_ms))?;
    out.push_col(ColId::new(12), Datum::Uint8(self.updated_ms))?;
    out.push_col(ColId::new(13), Datum::Uint1(self.engine_kind))?;
    out.push_col(ColId::new(14), Datum::Text(&self.username))?;
    out.push_col(ColId::new(15), Datum::Text(&self.db_name))?;
    out.push_col(ColId::new(16), Datum::Text(&self.command))
  }
}

impl StaticTable for CronJobRow {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(20),
    name: "cron_job",
    kind: TableKind::Static,
    shard_by: &[ColId::new(2)],
    col_li: &[
      ColSchema::new(ColId::new(1), "job_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "tenant_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(3), "name", SqlType::Text, true),
      ColSchema::new(ColId::new(4), "expr", SqlType::Text, true),
      ColSchema::new(ColId::new(5), "tz_offset_sec", SqlType::Int4, true),
      ColSchema::new(ColId::new(6), "action", SqlType::Bytea, true),
      ColSchema::new(ColId::new(7), "enabled", SqlType::Bool, true),
      ColSchema::new(ColId::new(8), "next_fire_sec", SqlType::Int8, true),
      ColSchema::new(ColId::new(9), "owner_epoch", SqlType::Uint8, true),
      ColSchema::new(ColId::new(10), "lease_until_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(11), "created_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(12), "updated_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(13), "engine_kind", SqlType::Uint1, true),
      ColSchema::new(ColId::new(14), "username", SqlType::Text, true),
      ColSchema::new(ColId::new(15), "db_name", SqlType::Text, true),
      ColSchema::new(ColId::new(16), "command", SqlType::Text, true),
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[
      IndexSchema {
        index_id: IndexId::new(1),
        name: "idx_cron_job_tenant_username_name",
        key_col_li: &[ColId::new(2), ColId::new(14), ColId::new(3)],
        include_col_li: &[],
        unique: true,
        null_not_distinct: false,
        kind_tag: 0,
      },
      IndexSchema {
        index_id: IndexId::new(2),
        name: "idx_cron_job_tenant_enabled_next",
        key_col_li: &[ColId::new(2), ColId::new(7), ColId::new(8)],
        include_col_li: &[],
        unique: false,
        null_not_distinct: false,
        kind_tag: 0,
      },
    ],
    cdc_mode: CdcMode::Row,
    write_policy: WritePolicy::ControlPlaneOnly,
    hidden_col_li: &[],
  };
}

impl RelRow for CronJobRow {
  const TABLE: TableId = TableId::new(20);
  type Key = CronJobRowKey;

  fn key(&self) -> Self::Key {
    CronJobRowKey {
      tenant_id: self.tenant_id,
      job_id: self.job_id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.try_start_schema(Self::SCHEMA.col_li)?;
    let res = self.encode_cols(out);
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    Ok(Self {
      job_id: col_u64(row, 1, "job_id")?,
      tenant_id: col_u64(row, 2, "tenant_id")?,
      name: col_str(row, 3, "name")?,
      expr: col_str(row, 4, "expr")?,
      tz_offset_sec: col_i32(row, 5, "tz_offset_sec")?,
      action: col_bytes(row, 6, "action")?,
      enabled: col_bool(row, 7, "enabled")?,
      next_fire_sec: col_i64(row, 8, "next_fire_sec")?,
      owner_epoch: col_u64(row, 9, "owner_epoch")?,
      lease_until_ms: col_u64(row, 10, "lease_until_ms")?,
      created_ms: col_u64(row, 11, "created_ms")?,
      updated_ms: col_u64(row, 12, "updated_ms")?,
      engine_kind: col_u8(row, 13, "engine_kind")?,
      username: col_str(row, 14, "username")?,
      db_name: col_str(row, 15, "db_name")?,
      command: col_str(row, 16, "command")?,
    })
  }
}

/// Primary and shard key for `cron_run`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct CronRunRowKey {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Key column `job_id`.
  pub job_id: u64,
  /// Key column `fire_sec`.
  pub fire_sec: i64,
}

impl RelKey for CronRunRowKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    let buf = out.as_mut_vec();
    buf.extend_from_slice(&ordkey::encode_u64_arr(self.job_id));
    buf.extend_from_slice(&ordkey::encode_i64_arr(self.fire_sec));
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    let mut cur = bytes;
    let (head, rest) = cur
      .split_at_checked(8)
      .ok_or_else(|| RelErr::TypeMismatch(Box::from("truncated fixed key")))?;
    cur = rest;
    let job_id = ordkey::decode_u64_arr(
      head
        .try_into()
        .map_err(|_| RelErr::TypeMismatch(Box::from("invalid key width")))?,
    );
    let (head, rest) = cur
      .split_at_checked(8)
      .ok_or_else(|| RelErr::TypeMismatch(Box::from("truncated fixed key")))?;
    cur = rest;
    let fire_sec = ordkey::decode_i64_arr(
      head
        .try_into()
        .map_err(|_| RelErr::TypeMismatch(Box::from("invalid key width")))?,
    );
    if !cur.is_empty() {
      return Err(RelErr::TypeMismatch(Box::from("trailing bytes in key")));
    }
    Ok(Self {
      tenant_id: Default::default(),
      job_id,
      fire_sec,
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

/// `cron_run` static table row (id 21).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CronRunRow {
  /// Executed cron job identifier.
  pub job_id: u64,
  /// Scheduled fire timestamp in Unix seconds.
  pub fire_sec: i64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Executing compute node identifier.
  pub node_id: u64,
  /// Execution state (`CRON_RUN_RUNNING`, `CRON_RUN_SUCCEEDED`, `CRON_RUN_FAILED`, `CRON_RUN_ORPHANED`).
  pub state: u8,
  /// Monotonic claim generation fenced on takeover and completion.
  pub claim_gen: u64,
  /// Lease expiration timestamp (epoch ms).
  pub lease_until_ms: u64,
  /// Execution attempt number starting at `1`.
  pub attempt: u32,
  /// Completion timestamp in Unix seconds (`0` while running).
  pub finished_sec: i64,
  /// Optional failure diagnostic.
  pub err_msg: Option<String>,
  /// Target engine kind discriminant copied from the firing job.
  pub engine_kind: u8,
  /// Effective database user context copied from the firing job.
  pub username: String,
  /// Logical database name copied from the firing job.
  pub db_name: String,
  /// Display command copied from the firing job.
  pub command: String,
  /// Process identifier reported by the executing engine (`0` while running).
  pub job_pid: i32,
  /// Engine return message (`""` when empty or still running).
  pub return_message: String,
}

impl CronRunRow {
  fn encode_cols(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    out.push_col(ColId::new(1), Datum::Uint8(self.job_id))?;
    out.push_col(ColId::new(2), Datum::Int8(self.fire_sec))?;
    out.push_col(ColId::new(3), Datum::Uint8(self.tenant_id))?;
    out.push_col(ColId::new(4), Datum::Uint8(self.node_id))?;
    out.push_col(ColId::new(5), Datum::Uint1(self.state))?;
    out.push_col(ColId::new(6), Datum::Uint8(self.claim_gen))?;
    out.push_col(ColId::new(7), Datum::Uint8(self.lease_until_ms))?;
    out.push_col(ColId::new(8), Datum::Uint4(self.attempt))?;
    out.push_col(ColId::new(9), Datum::Int8(self.finished_sec))?;
    match &self.err_msg {
      Some(val) => out.push_col(ColId::new(10), Datum::Text(val))?,
      None => out.push_col(ColId::new(10), Datum::Null)?,
    }
    out.push_col(ColId::new(11), Datum::Uint1(self.engine_kind))?;
    out.push_col(ColId::new(12), Datum::Text(&self.username))?;
    out.push_col(ColId::new(13), Datum::Text(&self.db_name))?;
    out.push_col(ColId::new(14), Datum::Text(&self.command))?;
    out.push_col(ColId::new(15), Datum::Int4(self.job_pid))?;
    out.push_col(ColId::new(16), Datum::Text(&self.return_message))
  }
}

impl StaticTable for CronRunRow {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(21),
    name: "cron_run",
    kind: TableKind::Static,
    shard_by: &[ColId::new(3)],
    col_li: &[
      ColSchema::new(ColId::new(1), "job_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "fire_sec", SqlType::Int8, true),
      ColSchema::new(ColId::new(3), "tenant_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(4), "node_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(5), "state", SqlType::Uint1, true),
      ColSchema::new(ColId::new(6), "claim_gen", SqlType::Uint8, true),
      ColSchema::new(ColId::new(7), "lease_until_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(8), "attempt", SqlType::Uint4, true),
      ColSchema::new(ColId::new(9), "finished_sec", SqlType::Int8, true),
      ColSchema::new(ColId::new(10), "err_msg", SqlType::Text, false),
      ColSchema::new(ColId::new(11), "engine_kind", SqlType::Uint1, true),
      ColSchema::new(ColId::new(12), "username", SqlType::Text, true),
      ColSchema::new(ColId::new(13), "db_name", SqlType::Text, true),
      ColSchema::new(ColId::new(14), "command", SqlType::Text, true),
      ColSchema::new(ColId::new(15), "job_pid", SqlType::Int4, true),
      ColSchema::new(ColId::new(16), "return_message", SqlType::Text, true),
    ],
    handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2)]),
    index_li: &[IndexSchema {
      index_id: IndexId::new(1),
      name: "idx_cron_run_tenant_state_lease",
      key_col_li: &[ColId::new(3), ColId::new(5), ColId::new(7)],
      include_col_li: &[],
      unique: false,
      null_not_distinct: false,
      kind_tag: 0,
    }],
    cdc_mode: CdcMode::Row,
    write_policy: WritePolicy::ReadOnly,
    hidden_col_li: &[],
  };
}

impl RelRow for CronRunRow {
  const TABLE: TableId = TableId::new(21);
  type Key = CronRunRowKey;

  fn key(&self) -> Self::Key {
    CronRunRowKey {
      tenant_id: self.tenant_id,
      job_id: self.job_id,
      fire_sec: self.fire_sec,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.try_start_schema(Self::SCHEMA.col_li)?;
    let res = self.encode_cols(out);
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    Ok(Self {
      job_id: col_u64(row, 1, "job_id")?,
      fire_sec: col_i64(row, 2, "fire_sec")?,
      tenant_id: col_u64(row, 3, "tenant_id")?,
      node_id: col_u64(row, 4, "node_id")?,
      state: col_u8(row, 5, "state")?,
      claim_gen: col_u64(row, 6, "claim_gen")?,
      lease_until_ms: col_u64(row, 7, "lease_until_ms")?,
      attempt: col_u32(row, 8, "attempt")?,
      finished_sec: col_i64(row, 9, "finished_sec")?,
      err_msg: col_opt_str(row, 10, "err_msg")?,
      engine_kind: col_u8(row, 11, "engine_kind")?,
      username: col_str(row, 12, "username")?,
      db_name: col_str(row, 13, "db_name")?,
      command: col_str(row, 14, "command")?,
      job_pid: col_i32(row, 15, "job_pid")?,
      return_message: col_str(row, 16, "return_message")?,
    })
  }
}

/// Static schema constant for `cron_job` (id 20).
pub const CRON_JOB_SCHEMA: TableSchema = CronJobRow::SCHEMA;
/// Static schema constant for `cron_run` (id 21).
pub const CRON_RUN_SCHEMA: TableSchema = CronRunRow::SCHEMA;
/// Unique `(tenant_id, username, name)` index identifier on `cron_job`.
pub const CRON_JOB_IDX_NAME: IndexId = IndexId::new(1);
/// Due-time `(tenant_id, enabled, next_fire_sec)` index identifier on `cron_job`.
pub const CRON_JOB_IDX_DUE: IndexId = IndexId::new(2);
/// Active lease `(tenant_id, state, lease_until_ms)` index identifier on `cron_run`.
pub const CRON_RUN_IDX_STATE_LEASE: IndexId = IndexId::new(1);

/// Cron run state: claimed and currently executing under an active lease.
pub const CRON_RUN_RUNNING: u8 = 0;
/// Cron run state: execution finished without error.
pub const CRON_RUN_SUCCEEDED: u8 = 1;
/// Cron run state: execution failed.
pub const CRON_RUN_FAILED: u8 = 2;
/// Cron run state: owning job was removed while this run lease existed.
pub const CRON_RUN_ORPHANED: u8 = 3;

/// `AnyFrame v1` magic tag for [`CronWireAction`].
const CRON_ACTION_MAGIC: [u8; 4] = *b"CRA\x01";
/// `AnyFrame v1` format version for [`CronWireAction`].
const CRON_ACTION_FORMAT_VER: u16 = 1;
/// Upper bound on an encoded [`CronWireAction`] payload (16 MiB).
const CRON_ACTION_MAX_PAYLOAD_LEN: usize = 16 * 1024 * 1024;

/// Engine command payload for [`CronWireAction::EngineCmd`].
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct CronEngineCmdPayload {
  /// Target engine kind discriminant.
  pub engine_kind: u8,
  /// Target database name.
  pub db_name: String,
  /// Database user context.
  pub username: String,
  /// SQL command text.
  pub cmd: String,
}

/// Worker handler invocation payload for [`CronWireAction::WorkerFn`].
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct CronWorkerFnPayload {
  /// Target worker handler path.
  pub target: String,
  /// Raw payload bytes.
  pub payload: Vec<u8>,
}

/// Trigger outbox event payload for [`CronWireAction::TriggerEvent`].
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct CronTriggerEventPayload {
  /// Trigger topic or routing key.
  pub topic: String,
  /// Opaque event payload bytes.
  pub payload: Vec<u8>,
}

/// Wire payload layout for [`CronJobRow::action`] shared by `cron_sched` and SQL `cron.*`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub enum CronWireAction {
  /// Execute a command against a target database engine.
  EngineCmd(CronEngineCmdPayload),
  /// Dispatch a registered worker handler with opaque payload bytes.
  WorkerFn(CronWorkerFnPayload),
  /// Deliver an event to the trigger-rule outbox.
  TriggerEvent(CronTriggerEventPayload),
}

impl CronWireAction {
  /// Encodes this action inside a canonical `AnyFrame v1` envelope.
  pub fn try_encode(&self) -> RelResult<Vec<u8>> {
    let body = icode::encode(self);
    let mut spec = FrameSpec::raw(CRON_ACTION_MAGIC, CRON_ACTION_FORMAT_VER);
    spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
    encode_frame(spec, &body)
      .map_err(|err| RelErr::TypeMismatch(format!("cron action frame encode error: {err}").into()))
  }

  /// Encodes this action with its `AnyFrame v1` envelope into [`CronJobRow::action`] bytes.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let Ok(frame) = self.try_encode() else {
      return Vec::new();
    };
    frame
  }

  /// Decodes [`CronJobRow::action`] bytes into a [`CronWireAction`], validating the `AnyFrame v1` envelope.
  pub fn decode(raw: &[u8]) -> RelResult<Self> {
    let frame = decode_frame(
      raw,
      Some(CRON_ACTION_MAGIC),
      INCOMPAT_CANONICAL_STRICT,
      CRON_ACTION_MAX_PAYLOAD_LEN,
    )
    .map_err(|err| RelErr::TypeMismatch(format!("invalid cron action frame: {err}").into()))?;
    if frame.hdr.format_ver != CRON_ACTION_FORMAT_VER {
      return Err(RelErr::TypeMismatch(
        format!(
          "invalid cron action frame: unsupported format_ver {}",
          frame.hdr.format_ver
        )
        .into(),
      ));
    }
    if frame.hdr.comp_and_checksum != 0 || frame.hdr.enc_alg != 0 {
      return Err(RelErr::TypeMismatch(Box::from(
        "invalid cron action frame: unsupported algorithm flags",
      )));
    }
    icode::decode(frame.payload)
      .map_err(|err| RelErr::TypeMismatch(format!("invalid cron action: {err}").into()))
  }
}

/// Converts a typed [`CronAction`] into its persisted wire payload.
///
/// `username` is mirrored into the engine command payload to keep the stored
/// action wire layout stable; [`CronJobMeta::username`] stays authoritative.
#[must_use]
pub fn wire_from_action(action: &CronAction, username: &str) -> CronWireAction {
  match action {
    CronAction::EngineCmd {
      engine,
      db_name,
      cmd,
    } => CronWireAction::EngineCmd(CronEngineCmdPayload {
      engine_kind: engine.as_u8(),
      db_name: db_name.as_ref().to_owned(),
      username: username.to_owned(),
      cmd: cmd.as_ref().to_owned(),
    }),
    CronAction::WorkerFn { target, payload } => CronWireAction::WorkerFn(CronWorkerFnPayload {
      target: target.as_ref().to_owned(),
      payload: payload.clone(),
    }),
    CronAction::TriggerEvent { topic, payload } => {
      CronWireAction::TriggerEvent(CronTriggerEventPayload {
        topic: topic.as_ref().to_owned(),
        payload: payload.clone(),
      })
    }
  }
}

/// Converts a persisted wire payload back into a typed [`CronAction`].
pub fn action_from_wire(wire: CronWireAction) -> CronResult<CronAction> {
  match wire {
    CronWireAction::EngineCmd(CronEngineCmdPayload {
      engine_kind,
      db_name,
      cmd,
      ..
    }) => {
      let engine = CronEngineKind::from_u8(engine_kind)
        .ok_or_else(|| CronErr::Store(format!("unknown cron engine kind {engine_kind}").into()))?;
      Ok(CronAction::EngineCmd {
        engine,
        db_name: db_name.into_boxed_str(),
        cmd: cmd.into_boxed_str(),
      })
    }
    CronWireAction::WorkerFn(CronWorkerFnPayload { target, payload }) => Ok(CronAction::WorkerFn {
      target: target.into_boxed_str(),
      payload,
    }),
    CronWireAction::TriggerEvent(CronTriggerEventPayload { topic, payload }) => {
      Ok(CronAction::TriggerEvent {
        topic: topic.into_boxed_str(),
        payload,
      })
    }
  }
}

fn action_meta(action: &CronAction) -> (u8, String, String) {
  (
    action.engine_kind().as_u8(),
    action.db_name().to_owned(),
    action.command_text(),
  )
}

fn encode_action(action: &CronAction, username: &str) -> Vec<u8> {
  wire_from_action(action, username).encode()
}

fn decode_action_wire(raw: &[u8]) -> CronResult<(CronWireAction, CronAction)> {
  let wire = CronWireAction::decode(raw).map_err(|err| CronErr::Store(err.to_string().into()))?;
  let action = action_from_wire(wire.clone())?;
  Ok((wire, action))
}

/// Maps one job metadata record into its persisted `cron_job` row at `now_ms`.
///
/// `now_ms` is supplied by the caller so this layer never reads a wall clock.
#[must_use]
pub fn job_to_row_at(
  job: &CronJobMeta,
  existing: Option<&CronJobRow>,
  owner_epoch: u64,
  now_ms: u64,
) -> CronJobRow {
  let ts = now_ms;
  let (engine_kind, db_name, command) = action_meta(&job.action);
  CronJobRow {
    job_id: job.job_id.get(),
    tenant_id: job.tenant_id.get(),
    name: job.name.as_ref().to_owned(),
    expr: job.expr.as_ref().to_owned(),
    tz_offset_sec: job.tz_offset_sec,
    action: encode_action(&job.action, &job.username),
    enabled: job.enabled,
    next_fire_sec: job.next_fire_sec,
    owner_epoch,
    lease_until_ms: existing.map_or(0, |old| old.lease_until_ms),
    created_ms: existing.map_or(ts, |old| old.created_ms),
    updated_ms: ts,
    engine_kind,
    username: job.username.as_ref().to_owned(),
    db_name,
    command,
  }
}

/// Maps one persisted `cron_job` row back into job metadata.
pub fn row_to_job(row: &CronJobRow) -> CronResult<CronJobMeta> {
  let job_id =
    JobId::new(row.job_id).ok_or_else(|| CronErr::Store(Box::from("zero job_id in store")))?;
  let tenant_id = TenantId::new(row.tenant_id)
    .ok_or_else(|| CronErr::Store(Box::from("zero tenant_id in store")))?;
  let (wire, action) = decode_action_wire(&row.action)?;
  let (expected_kind, expected_db, expected_cmd) = action_meta(&action);
  if row.engine_kind != expected_kind || row.db_name != expected_db || row.command != expected_cmd {
    return Err(CronErr::Store(Box::from(
      "cron_job row columns diverge from action payload",
    )));
  }
  if let CronWireAction::EngineCmd(cmd) = &wire
    && cmd.username != row.username
  {
    return Err(CronErr::Store(Box::from(
      "cron_job row username diverges from engine command payload",
    )));
  }
  Ok(CronJobMeta {
    job_id,
    tenant_id,
    username: Box::from(row.username.as_str()),
    name: Box::from(row.name.as_str()),
    expr: Box::from(row.expr.as_str()),
    tz_offset_sec: row.tz_offset_sec,
    action,
    enabled: row.enabled,
    next_fire_sec: row.next_fire_sec,
  })
}

/// Maps one persisted `cron_run` row back into run history metadata.
pub fn row_to_run(row: &CronRunRow) -> CronResult<CronRunRecord> {
  let job_id =
    JobId::new(row.job_id).ok_or_else(|| CronErr::Store(Box::from("zero job_id in run")))?;
  let tenant_id = TenantId::new(row.tenant_id)
    .ok_or_else(|| CronErr::Store(Box::from("zero tenant_id in run")))?;
  if row.attempt == 0 {
    return Err(CronErr::Store(Box::from("zero attempt in cron_run")));
  }
  let status = match row.state {
    CRON_RUN_RUNNING => CronRunStatus::Running,
    CRON_RUN_SUCCEEDED => CronRunStatus::Succeeded,
    CRON_RUN_FAILED | CRON_RUN_ORPHANED => CronRunStatus::Failed,
    other => {
      return Err(CronErr::Store(
        format!("unknown cron_run state {other}").into(),
      ));
    }
  };
  Ok(CronRunRecord {
    job_id,
    tenant_id,
    fire_sec: row.fire_sec,
    finished_sec: row.finished_sec,
    status,
    attempt: row.attempt,
    node_id: NodeId::new(row.node_id),
    claim_gen: row.claim_gen,
    err_msg: row.err_msg.as_deref().map(Box::from),
    job_pid: row.job_pid,
    return_message: Box::from(row.return_message.as_str()),
  })
}
