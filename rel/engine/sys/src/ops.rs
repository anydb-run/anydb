//! R03 static control-plane tables for usage metering, trigger rules/errors,
//! and transactional outbox, plus re-exports of the shared `cron_job` /
//! `cron_run` table models owned by `anydb_spi_rel`.

pub use anydb_spi_rel::{
  CRON_JOB_IDX_DUE, CRON_JOB_IDX_NAME, CRON_JOB_SCHEMA, CRON_RUN_FAILED, CRON_RUN_IDX_STATE_LEASE,
  CRON_RUN_ORPHANED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CronEngineCmdPayload,
  CronJobRow, CronJobRowKey, CronRunRow, CronRunRowKey, CronTriggerEventPayload, CronWireAction,
  CronWorkerFnPayload, TRIGGER_RULE_SCHEMA, TriggerRuleRecord, TriggerRuleRecordKey,
};
use anydb_spi_rel::{RelErr, RelResult, StaticTable, TableSchema};
use anyframe::{FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame, encode_frame};
use rel_derive::RelTable;

/// `usage_delta` static table row (id 6).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 6,
  name = "usage_delta",
  shard_by = "tenant_id",
  pk = ["tenant_id", "subject_kind", "subject_id", "engine_id", "writer_epoch", "hour_ts"],
  cdc = "none",
  write_policy = "read_only"
)]
pub struct UsageDeltaRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Subject category discriminant.
  pub subject_kind: u8,
  /// Subject identifier.
  pub subject_id: u64,
  /// Engine identifier.
  pub engine_id: u16,
  /// Hourly bucket timestamp.
  pub hour_ts: u64,
  /// Signed object count delta.
  pub obj_cnt: i64,
  /// Signed stored byte delta.
  pub byte_cnt: i64,
  /// Request count.
  pub req_cnt: u64,
  /// Ingress byte count.
  pub in_byte: u64,
  /// Egress byte count.
  pub out_byte: u64,
  /// Whether this hour bucket has been sealed for rollup.
  pub sealed: bool,
  /// Lua execution CPU time in nanoseconds.
  pub lua_cpu_ns: u64,
  /// Writer incarnation for independently flushed cores. Zero denotes the shared collector.
  pub writer_epoch: u64,
}

/// Static schema constant for `usage_delta` (id 6).
pub const USAGE_DELTA_SCHEMA: TableSchema = UsageDeltaRow::SCHEMA;

/// `usage_meta_delta` static table row (id 23).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 23,
  name = "usage_meta_delta",
  shard_by = "tenant_id",
  pk = ["tenant_id", "resource_id", "node_id", "boot_epoch", "hour_ts"],
  cdc = "none",
  write_policy = "read_only"
)]
pub struct UsageMetaDeltaRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target resource identifier.
  pub resource_id: u64,
  /// Reporting compute node identifier.
  pub node_id: u64,
  /// Node boot epoch.
  pub boot_epoch: u64,
  /// Hourly bucket timestamp.
  pub hour_ts: u64,
  /// Signed metadata byte delta.
  pub byte_cnt: i64,
  /// Signed metadata object delta.
  pub obj_cnt: i64,
  /// Whether this bucket has been sealed.
  pub sealed: bool,
}

/// Static schema constant for `usage_meta_delta` (id 23).
pub const USAGE_META_DELTA_SCHEMA: TableSchema = UsageMetaDeltaRow::SCHEMA;

/// `usage_rollup` static table row (id 12).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 12,
  name = "usage_rollup",
  shard_by = "tenant_id",
  pk = ["tenant_id", "subject_kind", "subject_id", "engine_id", "granularity", "period_ts"],
  cdc = "row",
  write_policy = "read_only"
)]
#[rel_index(
  id = 1,
  name = "idx_usage_rollup_tenant_gran_period",
  cols = ["tenant_id", "granularity", "period_ts"]
)]
pub struct UsageRollupRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Subject category discriminant.
  pub subject_kind: u8,
  /// Subject identifier.
  pub subject_id: u64,
  /// Engine identifier.
  pub engine_id: u16,
  /// Rollup granularity tag.
  pub granularity: u8,
  /// Period start timestamp.
  pub period_ts: u64,
  /// Aggregated object count.
  pub obj_cnt: i64,
  /// Aggregated byte count.
  pub byte_cnt: i64,
  /// Aggregated request count.
  pub req_cnt: u64,
  /// Aggregated ingress bytes.
  pub in_byte: u64,
  /// Aggregated egress bytes.
  pub out_byte: u64,
  /// Aggregated Lua execution CPU time in nanoseconds.
  pub lua_cpu_ns: u64,
}

/// Static schema constant for `usage_rollup` (id 12).
pub const USAGE_ROLLUP_SCHEMA: TableSchema = UsageRollupRow::SCHEMA;

/// `usage_pub` static table row (id 13).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 13,
  name = "usage_pub",
  shard_by = "tenant_id",
  pk = ["tenant_id", "period_ts", "engine_id", "subject_kind", "subject_id"],
  cdc = "row",
  write_policy = "read_only"
)]
pub struct UsagePubRow {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Billing period timestamp.
  pub period_ts: u64,
  /// Engine identifier.
  pub engine_id: u16,
  /// Subject category discriminant.
  pub subject_kind: u8,
  /// Subject identifier.
  pub subject_id: u64,
  /// Signed manifest bytes.
  pub manifest: Vec<u8>,
  /// Detailed line-item payload.
  pub detail: Vec<u8>,
  /// Publication timestamp (epoch ms).
  pub published_ms: u64,
}

/// Static schema constant for `usage_pub` (id 13).
pub const USAGE_PUB_SCHEMA: TableSchema = UsagePubRow::SCHEMA;

/// Authoritative `trigger_error` static table row (id 8).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 8,
  name = "trigger_error",
  shard_by = "tenant_id",
  pk = "error_id",
  cdc = "row",
  write_policy = "read_only"
)]
#[rel_index(
  id = 1,
  name = "idx_trigger_error_tenant_occurred",
  cols = ["tenant_id", "occurred_ms"]
)]
pub struct TriggerErrorRecord {
  /// Error row identifier.
  pub error_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Matched trigger rule identifier.
  pub rule_id: u64,
  /// Originating event identifier.
  pub event_id: u64,
  /// Observed hop depth.
  pub hop_depth: u8,
  /// Error code.
  pub code: u16,
  /// Diagnostic message.
  pub message: String,
  /// Occurrence timestamp (epoch ms).
  pub occurred_ms: u64,
}

/// Static schema constant for `trigger_error` (id 8).
pub const TRIGGER_ERROR_SCHEMA: TableSchema = TriggerErrorRecord::SCHEMA;

/// Fixed `AnyFrame v1` magic (`OBX1`) and format version for [`OutboxEnvelope`].
const OUTBOX_ENV_MAGIC: [u8; 4] = *b"OBX1";
const OUTBOX_ENV_VER: u16 = 1;
const MAX_OUTBOX_ENV_BYTES: usize = 16 * 1024 * 1024;

/// Structured trigger delivery envelope encoded inside [`OutboxEntry::payload`].
///
/// Originating shard tenant and producer commit timestamp live on [`OutboxEntry::tenant_id`]
/// and [`OutboxEntry::enqueued_ms`] to avoid duplicating 16 bytes per outbox row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct OutboxEnvelope {
  /// Tenant context the subscriber executes under.
  pub runner_tenant_id: u64,
  /// Originating engine identifier.
  pub engine_id: u16,
  /// Canonical source path or outbox topic.
  pub source_path: String,
  /// Event kind or routing key label.
  pub event_kind: String,
  /// Causal trace identifier.
  pub trace_id: u64,
  /// Inline event payload bytes.
  pub inline_payload: Vec<u8>,
  /// Optional locator bytes when `truncated` is `true`.
  pub locator: Vec<u8>,
  /// Target worker module path.
  pub target_module: String,
  /// Target worker bundle subpath.
  pub target_sub_path: String,
  /// Optional worker version pin.
  pub target_version: Option<String>,
  /// Maximum permitted hop depth (`0` means unchecked).
  pub max_depth: u8,
  /// Maximum delivery attempts before terminal failure.
  pub max_attempts: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
  /// Whether the target rule is an alert rule.
  pub is_alert_rule: bool,
}

/// Single authoritative `outbox` static table row (id 99) for `worker/trigger`.
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 99,
  name = "outbox",
  shard_by = "tenant_id",
  pk = ["next_attempt_ms", "event_id"],
  cdc = "none",
  write_policy = "read_only"
)]
pub struct OutboxEntry {
  /// Earliest delivery timestamp (epoch ms).
  pub next_attempt_ms: u64,
  /// Unique event sequence identifier.
  pub event_id: u64,
  /// Owning shard tenant identifier.
  pub tenant_id: u64,
  /// Matched trigger rule identifier.
  pub rule_id: u64,
  /// Trigger hop depth.
  pub hop_depth: u8,
  /// Current delivery attempt counter.
  pub attempt: u32,
  /// Encoded [`OutboxEnvelope`] or raw event payload bytes.
  pub payload: Vec<u8>,
  /// Whether the inline payload was truncated with a locator.
  pub truncated: bool,
  /// Enqueue timestamp (epoch ms).
  pub enqueued_ms: u64,
  /// Identifier of the worker/core currently holding the claim lease (`0` when unclaimed).
  pub claim_owner: u64,
  /// Monotonic claim generation fenced on ack, reschedule, and terminal failure.
  pub claim_gen: u64,
}

impl OutboxEntry {
  /// Encodes `envelope` inside a validated `AnyFrame v1` frame into [`Self::payload`].
  pub fn try_with_envelope(&mut self, envelope: &OutboxEnvelope) -> RelResult<()> {
    let body = icode::encode(envelope);
    let mut spec = FrameSpec::raw(OUTBOX_ENV_MAGIC, OUTBOX_ENV_VER);
    spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
    self.payload = encode_frame(spec, &body)
      .map_err(|_| RelErr::TypeMismatch(Box::from("outbox envelope payload overflow")))?;
    Ok(())
  }

  /// Encodes `envelope` inside an `AnyFrame v1` frame into [`Self::payload`].
  pub fn with_envelope(mut self, envelope: &OutboxEnvelope) -> Self {
    if self.try_with_envelope(envelope).is_err() {
      self.payload.clear();
    }
    self
  }

  /// Decodes [`Self::payload`] as an [`OutboxEnvelope`], validating its `AnyFrame v1` envelope.
  pub fn decode_envelope(&self) -> RelResult<OutboxEnvelope> {
    let frame = decode_frame(
      &self.payload,
      Some(OUTBOX_ENV_MAGIC),
      INCOMPAT_CANONICAL_STRICT,
      MAX_OUTBOX_ENV_BYTES,
    )
    .map_err(|_| RelErr::TypeMismatch(Box::from("invalid outbox envelope frame")))?;
    if frame.hdr.format_ver != OUTBOX_ENV_VER
      || frame.hdr.comp_and_checksum != 0
      || frame.hdr.enc_alg != 0
      || !frame.hdr.has_incompat(INCOMPAT_CANONICAL_STRICT)
    {
      return Err(RelErr::TypeMismatch(Box::from(
        "invalid outbox envelope header",
      )));
    }
    icode::decode_exact(frame.payload)
      .map_err(|_| RelErr::TypeMismatch(Box::from("invalid outbox envelope payload")))
  }
}

/// Static schema constant for `outbox` (id 99).
pub const OUTBOX_SCHEMA: TableSchema = OutboxEntry::SCHEMA;

/// Target engine discriminant for PostgreSQL-compatible SQL engines.
pub const CRON_ENGINE_PG: u8 = 1;
/// Target engine discriminant for worker handler invocations.
pub const CRON_ENGINE_WORKER: u8 = 2;
/// Target engine discriminant for trigger-rule outbox events.
pub const CRON_ENGINE_TRIGGER_EVENT: u8 = 3;

/// One explicit Valkey grant within a resource. Only control functions mutate it.
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(id=61,name="valkey_acl",shard_by="tenant_id",pk=["tenant_id","resource_id","principal_id"],cdc="none",write_policy="control_plane_only")]
pub struct ValkeyAclRow {
  pub tenant_id: u64,
  pub resource_id: u64,
  pub principal_id: u64,
  pub db_id: u64,
  pub key_prefix: Vec<u8>,
  pub cap_mask: u64,
}

/// Upstream configuration never contains a password or token.
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(id=62,name="valkey_replica",shard_by="tenant_id",pk=["tenant_id","resource_id"],cdc="none",write_policy="control_plane_only")]
pub struct ValkeyReplicaRow {
  pub tenant_id: u64,
  pub resource_id: u64,
  pub host: String,
  pub port: u16,
  /// Optional reference to one tenant credential row, never secret material.
  pub credential_id: Option<u64>,
}
