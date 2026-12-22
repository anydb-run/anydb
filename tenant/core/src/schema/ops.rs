//! Static `TableSchema` definitions for usage metering, trigger rules/errors,
//! transactional outbox, and cron scheduling control-plane tables defined by R03.

use anydb_spi_rel::{
  CdcMode, IndexSchema, StaticHandleLayout, TableKind, TableSchema, WritePolicy,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, ColSchema, IndexId, SqlType};

use super::col;

const USAGE_DELTA_COL_LI: &[ColSchema] = &[
  col(1, "tenant_id", SqlType::Uint8, true),
  col(2, "subject_kind", SqlType::Uint1, true),
  col(3, "subject_id", SqlType::Uint8, true),
  col(4, "engine_id", SqlType::Uint2, true),
  col(5, "hour_ts", SqlType::Uint8, true),
  col(6, "obj_cnt", SqlType::Int8, true),
  col(7, "byte_cnt", SqlType::Int8, true),
  col(8, "req_cnt", SqlType::Uint8, true),
  col(9, "in_byte", SqlType::Uint8, true),
  col(10, "out_byte", SqlType::Uint8, true),
  col(11, "sealed", SqlType::Bool, true),
];

/// Static schema for `usage_delta` (id 6).
pub const USAGE_DELTA_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::USAGE_DELTA,
  name: "usage_delta",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: USAGE_DELTA_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[
    ColId::new(1),
    ColId::new(2),
    ColId::new(3),
    ColId::new(4),
    ColId::new(5),
  ]),
  index_li: &[],
  cdc_mode: CdcMode::None,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const USAGE_META_DELTA_COL_LI: &[ColSchema] = &[
  col(1, "tenant_id", SqlType::Uint8, true),
  col(2, "resource_id", SqlType::Uint8, true),
  col(3, "node_id", SqlType::Uint8, true),
  col(4, "boot_epoch", SqlType::Uint8, true),
  col(5, "hour_ts", SqlType::Uint8, true),
  col(6, "byte_cnt", SqlType::Int8, true),
  col(7, "obj_cnt", SqlType::Int8, true),
  col(8, "sealed", SqlType::Bool, true),
];

/// Static schema for `usage_meta_delta` (id 23).
pub const USAGE_META_DELTA_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::USAGE_META_DELTA,
  name: "usage_meta_delta",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: USAGE_META_DELTA_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[
    ColId::new(1),
    ColId::new(2),
    ColId::new(3),
    ColId::new(4),
    ColId::new(5),
  ]),
  index_li: &[],
  cdc_mode: CdcMode::None,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const USAGE_ROLLUP_COL_LI: &[ColSchema] = &[
  col(1, "tenant_id", SqlType::Uint8, true),
  col(2, "subject_kind", SqlType::Uint1, true),
  col(3, "subject_id", SqlType::Uint8, true),
  col(4, "engine_id", SqlType::Uint2, true),
  col(5, "granularity", SqlType::Uint1, true),
  col(6, "period_ts", SqlType::Uint8, true),
  col(7, "obj_cnt", SqlType::Int8, true),
  col(8, "byte_cnt", SqlType::Int8, true),
  col(9, "req_cnt", SqlType::Uint8, true),
  col(10, "in_byte", SqlType::Uint8, true),
  col(11, "out_byte", SqlType::Uint8, true),
];

const USAGE_ROLLUP_INDEX_LI: &[IndexSchema] = &[IndexSchema {
  index_id: IndexId::new(1),
  name: "idx_usage_rollup_tenant_gran_period",
  key_col_li: &[ColId::new(1), ColId::new(5), ColId::new(6)],
  include_col_li: &[],
  unique: false,
  kind_tag: 0,
}];

/// Static schema for `usage_rollup` (id 12).
pub const USAGE_ROLLUP_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::USAGE_ROLLUP,
  name: "usage_rollup",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: USAGE_ROLLUP_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[
    ColId::new(1),
    ColId::new(2),
    ColId::new(3),
    ColId::new(4),
    ColId::new(5),
    ColId::new(6),
  ]),
  index_li: USAGE_ROLLUP_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const USAGE_PUB_COL_LI: &[ColSchema] = &[
  col(1, "tenant_id", SqlType::Uint8, true),
  col(2, "period_ts", SqlType::Uint8, true),
  col(3, "engine_id", SqlType::Uint2, true),
  col(4, "subject_kind", SqlType::Uint1, true),
  col(5, "subject_id", SqlType::Uint8, true),
  col(6, "manifest", SqlType::Bytea, true),
  col(7, "detail", SqlType::Bytea, true),
  col(8, "published_ms", SqlType::Uint8, true),
];

/// Static schema for `usage_pub` (id 13).
pub const USAGE_PUB_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::USAGE_PUB,
  name: "usage_pub",
  kind: TableKind::Static,
  shard_by: &[ColId::new(1)],
  col_li: USAGE_PUB_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[
    ColId::new(1),
    ColId::new(2),
    ColId::new(3),
    ColId::new(4),
    ColId::new(5),
  ]),
  index_li: &[],
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const TRIGGER_RULE_COL_LI: &[ColSchema] = &[
  col(1, "rule_id", SqlType::Uint8, true),
  col(2, "tenant_id", SqlType::Uint8, true),
  col(3, "scope", SqlType::Uint1, true),
  col(4, "engine_mask", SqlType::Uint8, true),
  col(5, "source_prefix", SqlType::Text, true),
  col(6, "event_mask", SqlType::Uint8, true),
  col(7, "target_path", SqlType::Text, true),
  col(8, "max_depth", SqlType::Uint1, true),
  col(9, "timeout_ms", SqlType::Uint4, true),
  col(10, "enabled", SqlType::Bool, true),
  col(11, "created_ms", SqlType::Uint8, true),
];

const TRIGGER_RULE_INDEX_LI: &[IndexSchema] = &[IndexSchema {
  index_id: IndexId::new(1),
  name: "idx_trigger_rule_tenant_enabled",
  key_col_li: &[ColId::new(2), ColId::new(10)],
  include_col_li: &[],
  unique: false,
  kind_tag: 0,
}];

/// Static schema for `trigger_rule` (id 7).
pub const TRIGGER_RULE_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::TRIGGER_RULE,
  name: "trigger_rule",
  kind: TableKind::Static,
  shard_by: &[ColId::new(2)],
  col_li: TRIGGER_RULE_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: TRIGGER_RULE_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ControlledDirect,
  hidden_col_li: &[],
};

const TRIGGER_ERROR_COL_LI: &[ColSchema] = &[
  col(1, "error_id", SqlType::Uint8, true),
  col(2, "tenant_id", SqlType::Uint8, true),
  col(3, "rule_id", SqlType::Uint8, true),
  col(4, "event_id", SqlType::Uint8, true),
  col(5, "hop_depth", SqlType::Uint1, true),
  col(6, "code", SqlType::Uint2, true),
  col(7, "message", SqlType::Text, true),
  col(8, "occurred_ms", SqlType::Uint8, true),
];

const TRIGGER_ERROR_INDEX_LI: &[IndexSchema] = &[IndexSchema {
  index_id: IndexId::new(1),
  name: "idx_trigger_error_tenant_occurred",
  key_col_li: &[ColId::new(2), ColId::new(8)],
  include_col_li: &[],
  unique: false,
  kind_tag: 0,
}];

/// Static schema for `trigger_error` (id 8).
pub const TRIGGER_ERROR_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::TRIGGER_ERROR,
  name: "trigger_error",
  kind: TableKind::Static,
  shard_by: &[ColId::new(2)],
  col_li: TRIGGER_ERROR_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: TRIGGER_ERROR_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const OUTBOX_COL_LI: &[ColSchema] = &[
  col(1, "next_attempt_ms", SqlType::Uint8, true),
  col(2, "event_id", SqlType::Uint8, true),
  col(3, "tenant_id", SqlType::Uint8, true),
  col(4, "rule_id", SqlType::Uint8, true),
  col(5, "hop_depth", SqlType::Uint1, true),
  col(6, "attempt", SqlType::Uint4, true),
  col(7, "payload", SqlType::Bytea, true),
  col(8, "truncated", SqlType::Bool, true),
  col(9, "enqueued_ms", SqlType::Uint8, true),
];

/// Static schema for `outbox` (id 99).
pub const OUTBOX_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::OUTBOX,
  name: "outbox",
  kind: TableKind::Static,
  shard_by: &[ColId::new(3)],
  col_li: OUTBOX_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2)]),
  index_li: &[],
  cdc_mode: CdcMode::None,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};

const CRON_JOB_COL_LI: &[ColSchema] = &[
  col(1, "job_id", SqlType::Uint8, true),
  col(2, "tenant_id", SqlType::Uint8, true),
  col(3, "name", SqlType::Text, true),
  col(4, "expr", SqlType::Text, true),
  col(5, "tz_offset_sec", SqlType::Int4, true),
  col(6, "action", SqlType::Bytea, true),
  col(7, "enabled", SqlType::Bool, true),
  col(8, "next_fire_sec", SqlType::Int8, true),
  col(9, "owner_epoch", SqlType::Uint8, true),
  col(10, "lease_until_ms", SqlType::Uint8, true),
  col(11, "created_ms", SqlType::Uint8, true),
  col(12, "updated_ms", SqlType::Uint8, true),
];

const CRON_JOB_INDEX_LI: &[IndexSchema] = &[
  IndexSchema {
    index_id: IndexId::new(1),
    name: "idx_cron_job_tenant_name",
    key_col_li: &[ColId::new(2), ColId::new(3)],
    include_col_li: &[],
    unique: true,
    kind_tag: 0,
  },
  IndexSchema {
    index_id: IndexId::new(2),
    name: "idx_cron_job_tenant_enabled_next",
    key_col_li: &[ColId::new(2), ColId::new(7), ColId::new(8)],
    include_col_li: &[],
    unique: false,
    kind_tag: 0,
  },
];

/// Static schema for `cron_job` (id 20).
pub const CRON_JOB_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::CRON_JOB,
  name: "cron_job",
  kind: TableKind::Static,
  shard_by: &[ColId::new(2)],
  col_li: CRON_JOB_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: CRON_JOB_INDEX_LI,
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ControlledDirect,
  hidden_col_li: &[],
};

const CRON_RUN_COL_LI: &[ColSchema] = &[
  col(1, "job_id", SqlType::Uint8, true),
  col(2, "fire_sec", SqlType::Int8, true),
  col(3, "tenant_id", SqlType::Uint8, true),
  col(4, "node_id", SqlType::Uint8, true),
  col(5, "finished_sec", SqlType::Int8, true),
  col(6, "ok", SqlType::Bool, true),
  col(7, "err_msg", SqlType::Text, false),
];

/// Static schema for `cron_run` (id 21).
pub const CRON_RUN_SCHEMA: TableSchema = TableSchema {
  table_id: sys_table_id::CRON_RUN,
  name: "cron_run",
  kind: TableKind::Static,
  shard_by: &[ColId::new(3)],
  col_li: CRON_RUN_COL_LI,
  handle: StaticHandleLayout::CommonPk(&[ColId::new(1), ColId::new(2)]),
  index_li: &[],
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
};
