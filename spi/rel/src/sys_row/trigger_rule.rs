//! `trigger_rule` static control-plane table model (id 7).

use anydb_spi_type::{ColId, ColSchema, Datum, DecodedRow, IndexId, SqlType, TableId};

use super::{
  check_signed_int_pk, col_bool, col_str, col_u8, col_u32, col_u64, decode_signed_int_handle,
};
use crate::{
  CdcMode, IndexSchema, KeyBuilder, RelKey, RelResult, RelRow, RowBuilder, ShardKey,
  StaticHandleLayout, StaticTable, TableKind, TableSchema, WritePolicy,
};

/// Primary and shard key for `trigger_rule`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TriggerRuleRecordKey {
  /// Key column `tenant_id`.
  pub tenant_id: u64,
  /// Key column `rule_id`.
  pub rule_id: u64,
}

impl RelKey for TriggerRuleRecordKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    out.push_i64_be(self.rule_id as i64);
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    Ok(Self {
      tenant_id: 0,
      rule_id: decode_signed_int_handle(bytes, "rule_id")?,
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

/// Authoritative `trigger_rule` static table row (id 7).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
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
  /// Bitmask of subscribed event kinds.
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
  /// Marks alert rules so terminal failures suppress recursive error rows.
  pub is_alert_rule: bool,
}

impl TriggerRuleRecord {
  fn encode_cols(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    out.push_col(ColId::new(1), Datum::Uint8(self.rule_id))?;
    out.push_col(ColId::new(2), Datum::Uint8(self.tenant_id))?;
    out.push_col(ColId::new(3), Datum::Uint1(self.scope))?;
    out.push_col(ColId::new(4), Datum::Uint8(self.engine_mask))?;
    out.push_col(ColId::new(5), Datum::Text(&self.source_prefix))?;
    out.push_col(ColId::new(6), Datum::Uint8(self.event_mask))?;
    out.push_col(ColId::new(7), Datum::Text(&self.target_path))?;
    out.push_col(ColId::new(8), Datum::Uint1(self.max_depth))?;
    out.push_col(ColId::new(9), Datum::Uint4(self.timeout_ms))?;
    out.push_col(ColId::new(10), Datum::Uint4(self.max_attempts))?;
    out.push_col(ColId::new(11), Datum::Uint8(self.base_backoff_ms))?;
    out.push_col(ColId::new(12), Datum::Bool(self.enabled))?;
    out.push_col(ColId::new(13), Datum::Uint8(self.created_ms))?;
    out.push_col(ColId::new(14), Datum::Bool(self.is_alert_rule))
  }
}

impl StaticTable for TriggerRuleRecord {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(7),
    name: "trigger_rule",
    kind: TableKind::Static,
    shard_by: &[ColId::new(2)],
    col_li: &[
      ColSchema::new(ColId::new(1), "rule_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "tenant_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(3), "scope", SqlType::Uint1, true),
      ColSchema::new(ColId::new(4), "engine_mask", SqlType::Uint8, true),
      ColSchema::new(ColId::new(5), "source_prefix", SqlType::Text, true),
      ColSchema::new(ColId::new(6), "event_mask", SqlType::Uint8, true),
      ColSchema::new(ColId::new(7), "target_path", SqlType::Text, true),
      ColSchema::new(ColId::new(8), "max_depth", SqlType::Uint1, true),
      ColSchema::new(ColId::new(9), "timeout_ms", SqlType::Uint4, true),
      ColSchema::new(ColId::new(10), "max_attempts", SqlType::Uint4, true),
      ColSchema::new(ColId::new(11), "base_backoff_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(12), "enabled", SqlType::Bool, true),
      ColSchema::new(ColId::new(13), "created_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(14), "is_alert_rule", SqlType::Bool, true),
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[IndexSchema {
      index_id: IndexId::new(1),
      name: "idx_trigger_rule_tenant_enabled",
      key_col_li: &[ColId::new(2), ColId::new(12)],
      include_col_li: &[],
      unique: false,
      null_not_distinct: false,
      kind_tag: 0,
    }],
    cdc_mode: CdcMode::Row,
    write_policy: WritePolicy::ControlPlaneOnly,
    hidden_col_li: &[],
  };
}

impl RelRow for TriggerRuleRecord {
  const TABLE: TableId = TableId::new(7);
  type Key = TriggerRuleRecordKey;

  fn key(&self) -> Self::Key {
    TriggerRuleRecordKey {
      tenant_id: self.tenant_id,
      rule_id: self.rule_id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    check_signed_int_pk(self.rule_id, "rule_id")?;
    let mark = out.len();
    out.try_start_schema(Self::SCHEMA.col_li)?;
    let res = self.encode_cols(out);
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    let rule_id = col_u64(row, 1, "rule_id")?;
    check_signed_int_pk(rule_id, "rule_id")?;
    Ok(Self {
      rule_id,
      tenant_id: col_u64(row, 2, "tenant_id")?,
      scope: col_u8(row, 3, "scope")?,
      engine_mask: col_u64(row, 4, "engine_mask")?,
      source_prefix: col_str(row, 5, "source_prefix")?,
      event_mask: col_u64(row, 6, "event_mask")?,
      target_path: col_str(row, 7, "target_path")?,
      max_depth: col_u8(row, 8, "max_depth")?,
      timeout_ms: col_u32(row, 9, "timeout_ms")?,
      max_attempts: col_u32(row, 10, "max_attempts")?,
      base_backoff_ms: col_u64(row, 11, "base_backoff_ms")?,
      enabled: col_bool(row, 12, "enabled")?,
      created_ms: col_u64(row, 13, "created_ms")?,
      is_alert_rule: col_bool(row, 14, "is_alert_rule")?,
    })
  }
}

/// Static schema constant for `trigger_rule` (id 7).
pub const TRIGGER_RULE_SCHEMA: TableSchema = TriggerRuleRecord::SCHEMA;
