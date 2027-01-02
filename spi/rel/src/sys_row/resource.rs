//! `resource` static control-plane table model (id 4).

use anydb_spi_type::{ColId, ColSchema, Datum, DecodedRow, IndexId, SqlType, TableId};

use super::{
  check_signed_int_pk, col_bytes, col_opt_u64, col_str, col_u8, col_u8_or_zero, col_u16,
  col_u16_or_zero, col_u32_or_zero, col_u64, decode_signed_int_handle,
};
use crate::{
  CdcMode, IndexSchema, KeyBuilder, RelKey, RelResult, RelRow, RowBuilder, ShardKey,
  StaticHandleLayout, StaticTable, TableKind, TableSchema, WritePolicy,
};

/// Resource lifecycle state: active and routable.
pub const RESOURCE_STATE_ACTIVE: u8 = 0;
/// Resource lifecycle state: retiring or cleanup retry pending.
pub const RESOURCE_STATE_RETIRING: u8 = 1;
/// Resource lifecycle state: retired and quota returned.
pub const RESOURCE_STATE_RETIRED: u8 = 2;
/// Resource lifecycle state: quota reserved while engine provisioning is in flight.
pub const RESOURCE_STATE_PROVISIONING: u8 = 3;

/// Primary and shard key for `resource`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ResourceRowKey {
  /// Key column `tenant_id`.
  pub tenant_id: u64,
  /// Key column `resource_id`.
  pub resource_id: u64,
}

impl RelKey for ResourceRowKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    out.push_i64_be(self.resource_id as i64);
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    Ok(Self {
      tenant_id: 0,
      resource_id: decode_signed_int_handle(bytes, "resource_id")?,
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

/// `resource` static table row (id 4).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResourceRow {
  /// Resource identifier (bucket id or database id).
  pub resource_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Namespace within the engine.
  pub namespace: String,
  /// Owning engine identifier.
  pub engine_id: u16,
  /// Resource name unique within `(tenant_id, namespace, engine_id)`.
  pub name: String,
  /// Monotonic incarnation counter.
  pub incarnation: u64,
  /// Lifecycle state tag.
  pub state: u8,
  /// Storage tier tag.
  pub tier: u8,
  /// Serialized engine-specific resource configuration.
  pub config: Vec<u8>,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Optional retirement timestamp (epoch ms).
  pub retired_ms: Option<u64>,
  /// Reserved home region identifier for phase-2 geo-residency (`0` in phase 1).
  pub home_region: u16,
  /// Reserved jurisdiction classification tag (`0` in phase 1).
  pub jurisdiction_tag: u8,
  /// Reserved custom jurisdiction code (`0` in phase 1).
  pub jurisdiction_custom: u8,
  /// Reserved default resource key-encryption-key identifier (`0` in phase 1).
  pub default_kek_id: u32,
}

impl ResourceRow {
  fn encode_cols(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    out.push_col(ColId::new(1), Datum::Uint8(self.resource_id))?;
    out.push_col(ColId::new(2), Datum::Uint8(self.tenant_id))?;
    out.push_col(ColId::new(3), Datum::Text(&self.namespace))?;
    out.push_col(ColId::new(4), Datum::Uint2(self.engine_id))?;
    out.push_col(ColId::new(5), Datum::Text(&self.name))?;
    out.push_col(ColId::new(6), Datum::Uint8(self.incarnation))?;
    out.push_col(ColId::new(7), Datum::Uint1(self.state))?;
    out.push_col(ColId::new(8), Datum::Uint1(self.tier))?;
    out.push_col(ColId::new(9), Datum::Bytea(&self.config))?;
    out.push_col(ColId::new(10), Datum::Uint8(self.created_ms))?;
    match self.retired_ms {
      Some(val) => out.push_col(ColId::new(11), Datum::Uint8(val))?,
      None => out.push_col(ColId::new(11), Datum::Null)?,
    }
    out.push_col(ColId::new(12), Datum::Uint2(self.home_region))?;
    out.push_col(ColId::new(13), Datum::Uint1(self.jurisdiction_tag))?;
    out.push_col(ColId::new(14), Datum::Uint1(self.jurisdiction_custom))?;
    out.push_col(ColId::new(15), Datum::Uint4(self.default_kek_id))
  }
}

impl StaticTable for ResourceRow {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(4),
    name: "resource",
    kind: TableKind::Static,
    shard_by: &[ColId::new(2)],
    col_li: &[
      ColSchema::new(ColId::new(1), "resource_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "tenant_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(3), "namespace", SqlType::Text, true),
      ColSchema::new(ColId::new(4), "engine_id", SqlType::Uint2, true),
      ColSchema::new(ColId::new(5), "name", SqlType::Text, true),
      ColSchema::new(ColId::new(6), "incarnation", SqlType::Uint8, true),
      ColSchema::new(ColId::new(7), "state", SqlType::Uint1, true),
      ColSchema::new(ColId::new(8), "tier", SqlType::Uint1, true),
      ColSchema::new(ColId::new(9), "config", SqlType::Bytea, true),
      ColSchema::new(ColId::new(10), "created_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(11), "retired_ms", SqlType::Uint8, false),
      ColSchema::new(ColId::new(12), "home_region", SqlType::Uint2, true),
      ColSchema::new(ColId::new(13), "jurisdiction_tag", SqlType::Uint1, true),
      ColSchema::new(ColId::new(14), "jurisdiction_custom", SqlType::Uint1, true),
      ColSchema::new(ColId::new(15), "default_kek_id", SqlType::Uint4, true),
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[
      IndexSchema {
        index_id: IndexId::new(1),
        name: "idx_resource_tenant_ns_engine_name",
        key_col_li: &[ColId::new(2), ColId::new(3), ColId::new(4), ColId::new(5)],
        include_col_li: &[],
        unique: false,
        null_not_distinct: false,
        kind_tag: 0,
      },
      IndexSchema {
        index_id: IndexId::new(2),
        name: "idx_resource_tenant_engine_state",
        key_col_li: &[ColId::new(2), ColId::new(4), ColId::new(7)],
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

impl RelRow for ResourceRow {
  const TABLE: TableId = TableId::new(4);
  type Key = ResourceRowKey;

  fn key(&self) -> Self::Key {
    ResourceRowKey {
      tenant_id: self.tenant_id,
      resource_id: self.resource_id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    check_signed_int_pk(self.resource_id, "resource_id")?;
    let mark = out.len();
    out.try_start_schema(Self::SCHEMA.col_li)?;
    let res = self.encode_cols(out);
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    let resource_id = col_u64(row, 1, "resource_id")?;
    check_signed_int_pk(resource_id, "resource_id")?;
    Ok(Self {
      resource_id,
      tenant_id: col_u64(row, 2, "tenant_id")?,
      namespace: col_str(row, 3, "namespace")?,
      engine_id: col_u16(row, 4, "engine_id")?,
      name: col_str(row, 5, "name")?,
      incarnation: col_u64(row, 6, "incarnation")?,
      state: col_u8(row, 7, "state")?,
      tier: col_u8(row, 8, "tier")?,
      config: col_bytes(row, 9, "config")?,
      created_ms: col_u64(row, 10, "created_ms")?,
      retired_ms: col_opt_u64(row, 11, "retired_ms")?,
      home_region: col_u16_or_zero(row, 12, "home_region")?,
      jurisdiction_tag: col_u8_or_zero(row, 13, "jurisdiction_tag")?,
      jurisdiction_custom: col_u8_or_zero(row, 14, "jurisdiction_custom")?,
      default_kek_id: col_u32_or_zero(row, 15, "default_kek_id")?,
    })
  }
}

/// Static schema constant for `resource` (id 4).
pub const RESOURCE_SCHEMA: TableSchema = ResourceRow::SCHEMA;
