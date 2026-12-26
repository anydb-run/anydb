//! `resource` static control-plane table model (id 4).

use core::future::Future;

use anydb_spi_type::{ColId, ColSchema, Datum, DecodedRow, IndexId, SqlType, TableId};

use super::{col_bytes, col_opt_u64, col_str, col_u8, col_u16, col_u64, decode_int_handle};
use crate::{
  CdcMode, IndexSchema, KeyBuilder, RelKey, RelResult, RelRow, RelStaticTable, RelTxn, RowBuilder,
  ShardKey, StaticHandleLayout, StaticTable, TableKind, TableSchema, WritePolicy, static_get,
  static_put, static_remove,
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
      resource_id: decode_int_handle(bytes)?,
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
      Some(val) => out.push_col(ColId::new(11), Datum::Uint8(val)),
      None => out.push_col(ColId::new(11), Datum::Null),
    }
  }
}

impl StaticTable for ResourceRow {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(4),
    name: "resource",
    kind: TableKind::Static,
    shard_by: &[ColId::new(2)],
    col_li: &[
      ColSchema {
        col_id: ColId::new(1),
        name: "resource_id",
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
        name: "namespace",
        ty: SqlType::Text,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(4),
        name: "engine_id",
        ty: SqlType::Uint2,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(5),
        name: "name",
        ty: SqlType::Text,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(6),
        name: "incarnation",
        ty: SqlType::Uint8,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(7),
        name: "state",
        ty: SqlType::Uint1,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(8),
        name: "tier",
        ty: SqlType::Uint1,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(9),
        name: "config",
        ty: SqlType::Bytea,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(10),
        name: "created_ms",
        ty: SqlType::Uint8,
        not_null: true,
      },
      ColSchema {
        col_id: ColId::new(11),
        name: "retired_ms",
        ty: SqlType::Uint8,
        not_null: false,
      },
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[
      IndexSchema {
        index_id: IndexId::new(1),
        name: "idx_resource_tenant_ns_engine_name",
        key_col_li: &[ColId::new(2), ColId::new(3), ColId::new(4), ColId::new(5)],
        include_col_li: &[],
        unique: true,
        kind_tag: 0,
      },
      IndexSchema {
        index_id: IndexId::new(2),
        name: "idx_resource_tenant_engine_state",
        key_col_li: &[ColId::new(2), ColId::new(4), ColId::new(7)],
        include_col_li: &[],
        unique: false,
        kind_tag: 0,
      },
    ],
    cdc_mode: CdcMode::Row,
    write_policy: WritePolicy::ControlledDirect,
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
    let mark = out.len();
    out.start_row(11);
    let res = self.encode_cols(out);
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    Ok(Self {
      resource_id: col_u64(row, 1, "resource_id")?,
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
    })
  }
}

impl RelStaticTable for ResourceRow {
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

/// Static schema constant for `resource` (id 4).
pub const RESOURCE_SCHEMA: TableSchema = ResourceRow::SCHEMA;
