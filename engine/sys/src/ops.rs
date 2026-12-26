//! R03 static control-plane tables for usage metering, trigger rules/errors,
//! transactional outbox, and cron scheduling.

use anydb_spi_rel::{RelErr, RelResult, StaticTable, TableSchema};
use anydb_spi_type::IndexId;
use rel_derive::RelTable;

/// `usage_delta` static table row (id 6).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 6,
  name = "usage_delta",
  shard_by = "tenant_id",
  pk = ["tenant_id", "subject_kind", "subject_id", "engine_id", "hour_ts"],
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

/// Authoritative `trigger_rule` static table row (id 7).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 7,
  name = "trigger_rule",
  shard_by = "tenant_id",
  pk = "rule_id",
  cdc = "row",
  write_policy = "controlled_direct"
)]
#[rel_index(
  id = 1,
  name = "idx_trigger_rule_tenant_enabled",
  cols = ["tenant_id", "enabled"]
)]
pub struct TriggerRuleRecord {
  /// Rule identifier.
  pub rule_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Visibility scope (`0` = self-only, `1` = subtree).
  pub scope: u8,
  /// Bitmask of subscribed engines.
  pub engine_mask: u64,
  /// Canonical source path prefix filter.
  pub source_prefix: String,
  /// Bitmask of matched event kinds.
  pub event_mask: u64,
  /// Target worker function path.
  pub target_path: String,
  /// Maximum causal hop depth.
  pub max_depth: u8,
  /// Invocation timeout in milliseconds.
  pub timeout_ms: u32,
  /// Maximum delivery attempts before terminal failure (must be >= 1).
  pub max_attempts: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
  /// Enabled flag.
  pub enabled: bool,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
}

/// Static schema constant for `trigger_rule` (id 7).
pub const TRIGGER_RULE_SCHEMA: TableSchema = TriggerRuleRecord::SCHEMA;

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

/// Fixed magic and single-byte version header (`OBX` v1) for [`OutboxEnvelope`].
const OUTBOX_ENV_HEADER_V1: &[u8; 4] = b"OBX\x01";

/// Structured trigger delivery envelope encoded inside [`OutboxEntry::payload`].
///
/// Originating shard tenant and producer commit timestamp live on [`OutboxEntry::tenant_id`]
/// and [`OutboxEntry::enqueued_ms`] to avoid duplicating 16 bytes per outbox row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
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
  /// Encodes `envelope` with its versioned magic header into [`Self::payload`].
  pub fn with_envelope(mut self, envelope: &OutboxEnvelope) -> Self {
    let body = icode::encode(envelope);
    let mut out = Vec::with_capacity(OUTBOX_ENV_HEADER_V1.len() + body.len());
    out.extend_from_slice(OUTBOX_ENV_HEADER_V1);
    out.extend_from_slice(&body);
    self.payload = out;
    self
  }

  /// Decodes [`Self::payload`] as an [`OutboxEnvelope`], validating its magic/version header.
  pub fn decode_envelope(&self) -> RelResult<OutboxEnvelope> {
    let Some(body) = self.payload.strip_prefix(OUTBOX_ENV_HEADER_V1) else {
      return Err(RelErr::TypeMismatch(Box::from(
        "invalid outbox envelope magic or version",
      )));
    };
    icode::decode(body)
      .map_err(|_| RelErr::TypeMismatch(Box::from("invalid outbox envelope payload")))
  }
}

/// Static schema constant for `outbox` (id 99).
pub const OUTBOX_SCHEMA: TableSchema = OutboxEntry::SCHEMA;

/// `cron_job` static table row (id 20).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 20,
  name = "cron_job",
  shard_by = "tenant_id",
  pk = "job_id",
  cdc = "row",
  write_policy = "controlled_direct"
)]
#[rel_index(
  id = 1,
  name = "idx_cron_job_tenant_name",
  cols = ["tenant_id", "name"],
  unique = true
)]
#[rel_index(
  id = 2,
  name = "idx_cron_job_tenant_enabled_next",
  cols = ["tenant_id", "enabled", "next_fire_sec"]
)]
pub struct CronJobRow {
  /// Cron job identifier.
  pub job_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Job name unique within `tenant_id`.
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
}

/// Static schema constant for `cron_job` (id 20).
pub const CRON_JOB_SCHEMA: TableSchema = CronJobRow::SCHEMA;
/// Unique `(tenant_id, name)` index identifier on `cron_job`.
pub const CRON_JOB_IDX_NAME: IndexId = IndexId::new(1);
/// Due-time `(tenant_id, enabled, next_fire_sec)` index identifier on `cron_job`.
pub const CRON_JOB_IDX_DUE: IndexId = IndexId::new(2);
/// Active lease `(tenant_id, state, lease_until_ms)` index identifier on `cron_run`.
pub const CRON_RUN_IDX_STATE_LEASE: IndexId = IndexId::new(1);

/// Fixed magic and single-byte version header (`CRA` v1) for [`CronWireAction`].
const CRON_ACTION_HEADER_V1: &[u8; 4] = b"CRA\x01";

/// Database SQL command payload for [`CronWireAction::DbCmd`].
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct CronDbCmdPayload {
  /// Target database name.
  pub db_name: String,
  /// SQL command text.
  pub cmd: String,
}

/// Worker handler invocation payload for [`CronWireAction::WorkerFn`].
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct CronWorkerFnPayload {
  /// Target worker handler path.
  pub target: String,
  /// Raw payload bytes.
  pub payload: Vec<u8>,
}

/// Wire payload layout for [`CronJobRow::action`] shared by `cron_sched` and SQL `cron.*`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub enum CronWireAction {
  /// Execute a SQL command against a target database.
  DbCmd(CronDbCmdPayload),
  /// Dispatch a registered worker handler with opaque payload bytes.
  WorkerFn(CronWorkerFnPayload),
}

impl CronWireAction {
  /// Encodes this action with its versioned magic header into [`CronJobRow::action`] bytes.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let body = icode::encode(self);
    let mut out = Vec::with_capacity(CRON_ACTION_HEADER_V1.len() + body.len());
    out.extend_from_slice(CRON_ACTION_HEADER_V1);
    out.extend_from_slice(&body);
    out
  }

  /// Decodes [`CronJobRow::action`] bytes into a [`CronWireAction`], rejecting missing or mismatched headers.
  pub fn decode(raw: &[u8]) -> RelResult<Self> {
    let Some(body) = raw.strip_prefix(CRON_ACTION_HEADER_V1) else {
      return Err(RelErr::TypeMismatch(Box::from(
        "invalid cron action magic or version",
      )));
    };
    icode::decode(body)
      .map_err(|err| RelErr::TypeMismatch(format!("invalid cron action: {err}").into()))
  }
}

/// Cron run state: claimed and currently executing under an active lease.
pub const CRON_RUN_RUNNING: u8 = 0;
/// Cron run state: execution finished without error.
pub const CRON_RUN_SUCCEEDED: u8 = 1;
/// Cron run state: execution failed.
pub const CRON_RUN_FAILED: u8 = 2;
/// Cron run state: owning job was removed while this run lease existed.
pub const CRON_RUN_ORPHANED: u8 = 3;

/// `cron_run` static table row (id 21).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 21,
  name = "cron_run",
  shard_by = "tenant_id",
  pk = ["job_id", "fire_sec"],
  cdc = "row",
  write_policy = "read_only"
)]
#[rel_index(
  id = 1,
  name = "idx_cron_run_tenant_state_lease",
  cols = ["tenant_id", "state", "lease_until_ms"]
)]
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
}

/// Static schema constant for `cron_run` (id 21).
pub const CRON_RUN_SCHEMA: TableSchema = CronRunRow::SCHEMA;
