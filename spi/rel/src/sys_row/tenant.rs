//! `tenant` static control-plane table model (id 1).

use anydb_spi_type::{CharacterWidth, ColId, ColSchema, Datum, DecodedRow, SqlType, TableId};

use super::{
  check_signed_int_pk, col_bool, col_opt_str, col_str, col_u8, col_u8_or_zero, col_u16_or_zero,
  col_u32, col_u32_or_zero, col_u64, col_u64_arr, decode_signed_int_handle,
};
use crate::{
  CdcMode, KeyBuilder, RelKey, RelResult, RelRow, RowBuilder, ShardKey, StaticHandleLayout,
  StaticTable, TableKind, TableSchema, WritePolicy, array_ref_from_bytes, encode_u64_array,
};

/// Primary and shard key for `tenant`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct TenantRowKey {
  /// Key column `tenant_id`.
  pub tenant_id: u64,
}

impl RelKey for TenantRowKey {
  fn encode(&self, out: &mut KeyBuilder<'_>) {
    out.push_i64_be(self.tenant_id as i64);
  }

  fn decode(bytes: &[u8]) -> RelResult<Self> {
    Ok(Self {
      tenant_id: decode_signed_int_handle(bytes, "tenant_id")?,
    })
  }

  fn shard_key(&self) -> ShardKey {
    ShardKey::from_u64(self.tenant_id)
  }
}

/// `tenant` static table row (id 1).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantRow {
  /// Tenant identifier (root is `1`).
  pub tenant_id: u64,
  /// Parent tenant identifier (`0` or `1` for root).
  pub parent_id: u64,
  /// Tree depth (`0` for root).
  pub depth: u8,
  /// Ancestor chain from root through this tenant.
  pub ancestor_path: Vec<u64>,
  /// Tenant name unique under `parent_id`.
  pub name: String,
  /// Optional globally unique route slug.
  pub route_slug: Option<String>,
  /// Whether the tenant is suspended.
  pub suspended: bool,
  /// Whether TLS is mandatory.
  pub require_tls: bool,
  /// Whether quota enforcement blocks new writes.
  pub quota_exceeded: bool,
  /// Enabled engine bitmask.
  pub engine_mask: u64,
  /// Maximum query timeout in milliseconds.
  pub timeout_ceiling: u64,
  /// Maximum child tenants allowed.
  pub child_limit: u32,
  /// Maximum resources allowed.
  pub resource_limit: u32,
  /// Monotonic tenant metadata epoch.
  pub epoch: u64,
  /// Bitmask of engines with active local trigger rules.
  pub has_local_rule_mask: u64,
  /// Whether any ancestor carries a subtree system trigger rule.
  pub has_subtree_sys_rule: bool,
  /// Creation timestamp (epoch ms).
  pub created_ms: u64,
  /// Last update timestamp (epoch ms).
  pub updated_ms: u64,
  /// Reserved home region identifier for phase-2 geo-residency (`0` in phase 1).
  pub home_region: u16,
  /// Reserved jurisdiction classification tag (`0` in phase 1).
  pub jurisdiction_tag: u8,
  /// Reserved custom jurisdiction code (`0` in phase 1).
  pub jurisdiction_custom: u8,
  /// Reserved default tenant key-encryption-key identifier (`0` in phase 1).
  pub default_kek_id: u32,
}

impl TenantRow {
  /// Maximum number of Unicode scalar values per tenant varchar column.
  pub const VARCHAR_LIMIT: CharacterWidth = CharacterWidth::clamped(255);

  fn encode_cols(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    out.push_col(ColId::new(1), Datum::Uint8(self.tenant_id))?;
    out.push_col(ColId::new(2), Datum::Uint8(self.parent_id))?;
    out.push_col(ColId::new(3), Datum::Uint1(self.depth))?;
    let ancestor_arr = encode_u64_array(&self.ancestor_path);
    out.push_col(
      ColId::new(4),
      Datum::Array(array_ref_from_bytes(&ancestor_arr)),
    )?;
    out.push_col(ColId::new(5), Datum::Text(&self.name))?;
    match &self.route_slug {
      Some(val) => out.push_col(ColId::new(6), Datum::Text(val))?,
      None => out.push_col(ColId::new(6), Datum::Null)?,
    }
    out.push_col(ColId::new(7), Datum::Bool(self.suspended))?;
    out.push_col(ColId::new(8), Datum::Bool(self.require_tls))?;
    out.push_col(ColId::new(9), Datum::Bool(self.quota_exceeded))?;
    out.push_col(ColId::new(10), Datum::Uint8(self.engine_mask))?;
    out.push_col(ColId::new(11), Datum::Uint8(self.timeout_ceiling))?;
    out.push_col(ColId::new(12), Datum::Uint4(self.child_limit))?;
    out.push_col(ColId::new(13), Datum::Uint4(self.resource_limit))?;
    out.push_col(ColId::new(14), Datum::Uint8(self.epoch))?;
    out.push_col(ColId::new(15), Datum::Uint8(self.has_local_rule_mask))?;
    out.push_col(ColId::new(16), Datum::Bool(self.has_subtree_sys_rule))?;
    out.push_col(ColId::new(17), Datum::Uint8(self.created_ms))?;
    out.push_col(ColId::new(18), Datum::Uint8(self.updated_ms))?;
    out.push_col(ColId::new(19), Datum::Uint2(self.home_region))?;
    out.push_col(ColId::new(20), Datum::Uint1(self.jurisdiction_tag))?;
    out.push_col(ColId::new(21), Datum::Uint1(self.jurisdiction_custom))?;
    out.push_col(ColId::new(22), Datum::Uint4(self.default_kek_id))
  }
}

impl StaticTable for TenantRow {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(1),
    name: "tenant",
    kind: TableKind::Static,
    shard_by: &[ColId::new(1)],
    col_li: &[
      ColSchema::new(ColId::new(1), "tenant_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "parent_id", SqlType::Uint8, true),
      ColSchema::new(ColId::new(3), "depth", SqlType::Uint1, true),
      ColSchema::new(ColId::new(4), "ancestor_path", SqlType::Uint8Array, true),
      ColSchema::varchar(ColId::new(5), "name", Self::VARCHAR_LIMIT, true),
      ColSchema::varchar(ColId::new(6), "route_slug", Self::VARCHAR_LIMIT, false),
      ColSchema::new(ColId::new(7), "suspended", SqlType::Bool, true),
      ColSchema::new(ColId::new(8), "require_tls", SqlType::Bool, true),
      ColSchema::new(ColId::new(9), "quota_exceeded", SqlType::Bool, true),
      ColSchema::new(ColId::new(10), "engine_mask", SqlType::Uint8, true),
      ColSchema::new(ColId::new(11), "timeout_ceiling", SqlType::Uint8, true),
      ColSchema::new(ColId::new(12), "child_limit", SqlType::Uint4, true),
      ColSchema::new(ColId::new(13), "resource_limit", SqlType::Uint4, true),
      ColSchema::new(ColId::new(14), "epoch", SqlType::Uint8, true),
      ColSchema::new(ColId::new(15), "has_local_rule_mask", SqlType::Uint8, true),
      ColSchema::new(ColId::new(16), "has_subtree_sys_rule", SqlType::Bool, true),
      ColSchema::new(ColId::new(17), "created_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(18), "updated_ms", SqlType::Uint8, true),
      ColSchema::new(ColId::new(19), "home_region", SqlType::Uint2, true),
      ColSchema::new(ColId::new(20), "jurisdiction_tag", SqlType::Uint1, true),
      ColSchema::new(ColId::new(21), "jurisdiction_custom", SqlType::Uint1, true),
      ColSchema::new(ColId::new(22), "default_kek_id", SqlType::Uint4, true),
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[],
    cdc_mode: CdcMode::Gate,
    write_policy: WritePolicy::ControlPlaneOnly,
    hidden_col_li: &[],
  };
}

impl RelRow for TenantRow {
  const TABLE: TableId = TableId::new(1);
  type Key = TenantRowKey;

  fn key(&self) -> Self::Key {
    TenantRowKey {
      tenant_id: self.tenant_id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    check_signed_int_pk(self.tenant_id, "tenant_id")?;
    let mark = out.len();
    out.try_start_schema(Self::SCHEMA.col_li)?;
    let res = self.encode_cols(out);
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    let tenant_id = col_u64(row, 1, "tenant_id")?;
    check_signed_int_pk(tenant_id, "tenant_id")?;
    Ok(Self {
      tenant_id,
      parent_id: col_u64(row, 2, "parent_id")?,
      depth: col_u8(row, 3, "depth")?,
      ancestor_path: col_u64_arr(row, 4, "ancestor_path")?,
      name: col_str(row, 5, "name")?,
      route_slug: col_opt_str(row, 6, "route_slug")?,
      suspended: col_bool(row, 7, "suspended")?,
      require_tls: col_bool(row, 8, "require_tls")?,
      quota_exceeded: col_bool(row, 9, "quota_exceeded")?,
      engine_mask: col_u64(row, 10, "engine_mask")?,
      timeout_ceiling: col_u64(row, 11, "timeout_ceiling")?,
      child_limit: col_u32(row, 12, "child_limit")?,
      resource_limit: col_u32(row, 13, "resource_limit")?,
      epoch: col_u64(row, 14, "epoch")?,
      has_local_rule_mask: col_u64(row, 15, "has_local_rule_mask")?,
      has_subtree_sys_rule: col_bool(row, 16, "has_subtree_sys_rule")?,
      created_ms: col_u64(row, 17, "created_ms")?,
      updated_ms: col_u64(row, 18, "updated_ms")?,
      home_region: col_u16_or_zero(row, 19, "home_region")?,
      jurisdiction_tag: col_u8_or_zero(row, 20, "jurisdiction_tag")?,
      jurisdiction_custom: col_u8_or_zero(row, 21, "jurisdiction_custom")?,
      default_kek_id: col_u32_or_zero(row, 22, "default_kek_id")?,
    })
  }
}

/// Static schema constant for `tenant` (id 1).
pub const TENANT_SCHEMA: TableSchema = TenantRow::SCHEMA;
