//! `trigger_rule` static control-plane table model (id 7).

use core::future::Future;

use anydb_spi_type::{ColId, ColSchema, Datum, DecodedRow, IndexId, SqlType, TableId};

use super::{col_bool, col_str, col_u8, col_u32, col_u64, decode_int_handle};
use crate::{
  CdcMode, IndexSchema, KeyBuilder, RelKey, RelResult, RelRow, RelStaticTable, RelTxn, RowBuilder,
  ShardKey, StaticHandleLayout, StaticTable, TableKind, TableSchema, WritePolicy, static_get,
  static_put, static_remove,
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
      rule_id: decode_int_handle(bytes)?,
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
    out.push_col(ColId::new(13), Datum::Uint8(self.created_ms))
  }
}

impl StaticTable for TriggerRuleRecord {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(7),
    name: "trigger_rule",
    kind: TableKind::Static,
    shard_by: &[ColId::new(2)],
    col_li: &[
      ColSchema {
        col_id: ColId::new(1),
        name: "rule_id",
        ty: SqlType::Uint8,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(2),
        name: "tenant_id",
        ty: SqlType::Uint8,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(3),
        name: "scope",
        ty: SqlType::Uint1,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(4),
        name: "engine_mask",
        ty: SqlType::Uint8,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(5),
        name: "source_prefix",
        ty: SqlType::Text,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(6),
        name: "event_mask",
        ty: SqlType::Uint8,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(7),
        name: "target_path",
        ty: SqlType::Text,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(8),
        name: "max_depth",
        ty: SqlType::Uint1,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(9),
        name: "timeout_ms",
        ty: SqlType::Uint4,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(10),
        name: "max_attempts",
        ty: SqlType::Uint4,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(11),
        name: "base_backoff_ms",
        ty: SqlType::Uint8,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(12),
        name: "enabled",
        ty: SqlType::Bool,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(13),
        name: "created_ms",
        ty: SqlType::Uint8,
        not_null: true,
      },
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[IndexSchema {
      index_id: IndexId::new(1),
      name: "idx_trigger_rule_tenant_enabled",
      key_col_li: &[ColId::new(2), ColId::new(12)],
      include_col_li: &[],
      unique: false,
      kind_tag: 0,
    }],
    cdc_mode: CdcMode::Row,
    write_policy: WritePolicy::ControlledDirect,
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
    let mark = out.len();
    out.start_row(13);
    let res = self.encode_cols(out);
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    Ok(Self {
      rule_id: col_u64(row, 1, "rule_id")?,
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
    })
  }
}

impl RelStaticTable for TriggerRuleRecord {
  fn get<T: RelTxn>(txn: &T, key: &Self::Key) -> impl Future<Output = RelResult<Option<Self>>> {
    static_get::<Self, T>(txn, key)
  }

  fn put<T: RelTxn>(txn: &mut T, row: &Self) -> impl Future<Output = RelResult<()>> {
    static_put::<Self, T>(txn, row)
  }

  fn remove<T: RelTxn>(txn: &mut T, key: &Self::Key) -> impl Future<Output = RelResult<()>> {
    static_remove::<Self, T>(txn, key)
  }
}

/// Static schema constant for `trigger_rule` (id 7).
pub const TRIGGER_RULE_SCHEMA: TableSchema = TriggerRuleRecord::SCHEMA;
