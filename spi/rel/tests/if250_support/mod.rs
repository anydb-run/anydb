//! Derived-style `StaticTable + RelRow` fixture and transactional double for the IF250
//! blanket checks.
//!
//! `If250Row` deliberately omits a `RelStaticTable` implementation so the blanket
//! implementation in `anydb_spi_rel` is exercised.

use core::mem::take;
use std::collections::BTreeMap;

use anydb_spi_kv::{CdcCursor, CommitRes};
use anydb_spi_rel::{
  CdcMode, Handle, PutMode, RelErr, RelResult, RelRow, RelTxn, RowBuf, RowBuilder, RowBytes,
  RowRange, SchemaFence, ShardKey, StaticHandleLayout, StaticTable, TableKind, TableSchema,
  WritePolicy,
};
use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, Datum, DecodedRow, SchemaId, SchemaVer, SqlType, TableId, TenantId,
  Tso,
};

use super::{EmptyScan, SampleKey};

/// Derived-style row with a shrinkable payload column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct If250Row {
  /// Owning tenant identifier, also the colocation shard key.
  pub tenant_id: u64,
  /// Primary key column.
  pub id: i64,
  /// Text payload column used to shrink encoded length.
  pub label: String,
}

impl StaticTable for If250Row {
  const SCHEMA: TableSchema = TableSchema {
    table_id: TableId::new(90),
    name: "if250_static",
    kind: TableKind::Static,
    shard_by: &[ColId::new(1)],
    col_li: &[
      ColSchema::new(ColId::new(1), "tenant", SqlType::Uint8, true),
      ColSchema::new(ColId::new(2), "id", SqlType::Int8, true),
      ColSchema::new(ColId::new(3), "label", SqlType::Text, true),
    ],
    handle: StaticHandleLayout::IntPk(ColId::new(2)),
    index_li: &[],
    cdc_mode: CdcMode::Gate,
    write_policy: WritePolicy::ControlPlaneOnly,
    hidden_col_li: &[],
  };
}

impl RelRow for If250Row {
  const TABLE: TableId = TableId::new(90);
  type Key = SampleKey;

  fn key(&self) -> Self::Key {
    SampleKey {
      tenant_id: self.tenant_id,
      id: self.id,
    }
  }

  fn encode(&self, out: &mut RowBuilder<'_>) -> RelResult<()> {
    let mark = out.len();
    out.start_row(3);
    let res = (|| -> RelResult<()> {
      out.push_col(ColId::new(1), Datum::Uint8(self.tenant_id))?;
      out.push_col(ColId::new(2), Datum::Int8(self.id))?;
      out.push_col(ColId::new(3), Datum::Text(&self.label))?;
      Ok(())
    })();
    if res.is_err() {
      out.truncate(mark);
    }
    res
  }

  fn decode(row: &DecodedRow<'_>) -> RelResult<Self> {
    let Some(Datum::Uint8(tenant_id)) = row.get(ColId::new(1)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing tenant")));
    };
    let Some(Datum::Int8(id)) = row.get(ColId::new(2)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing id")));
    };
    let Some(Datum::Text(label)) = row.get(ColId::new(3)) else {
      return Err(RelErr::TypeMismatch(Box::from("missing label")));
    };
    Ok(Self {
      tenant_id,
      id,
      label: label.to_owned(),
    })
  }
}

type If250Slot = (u64, Vec<u8>, Vec<u8>);

pub type If250Store = BTreeMap<If250Slot, Vec<u8>>;

/// BTreeMap-backed transactional double staging writes until `commit`.
pub struct If250Txn<'a> {
  base: &'a mut If250Store,
  staged: BTreeMap<If250Slot, Option<Vec<u8>>>,
}

impl<'a> If250Txn<'a> {
  /// Opens one staged transaction over `base`.
  pub fn open(base: &'a mut If250Store) -> Self {
    Self {
      base,
      staged: BTreeMap::new(),
    }
  }

  fn slot(table: TableId, shard: &[u8], handle: &[u8]) -> If250Slot {
    (table.get(), shard.to_vec(), handle.to_vec())
  }
}

impl RelTxn for If250Txn<'_> {
  type Scan<'a>
    = EmptyScan
  where
    Self: 'a;

  fn start_ts(&self) -> Tso {
    Tso::new(CdcCursor::ZERO.commit_ts)
  }

  async fn get(
    &self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
    _col_li: &[ColId],
  ) -> RelResult<Option<RowBuf>> {
    let slot = Self::slot(table, shard.as_slice(), handle.as_slice());
    let val = match self.staged.get(&slot) {
      Some(staged) => staged.as_deref(),
      None => self.base.get(&slot).map(Vec::as_slice),
    };
    match val {
      Some(val) => Ok(Some(RowBuf::from_part(
        shard.as_slice(),
        handle.as_slice(),
        val,
      )?)),
      None => Ok(None),
    }
  }

  async fn scan(&self, _table: TableId, _range: &RowRange) -> RelResult<Self::Scan<'_>> {
    Ok(EmptyScan)
  }

  async fn put(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    row: RowBytes<'_>,
    _mode: PutMode,
  ) -> RelResult<()> {
    let slot = Self::slot(table, shard.as_slice(), row.handle);
    self.staged.insert(slot, Some(row.val.to_vec()));
    Ok(())
  }

  async fn delete(&mut self, table: TableId, shard: &ShardKey, handle: &Handle) -> RelResult<()> {
    let slot = Self::slot(table, shard.as_slice(), handle.as_slice());
    self.staged.insert(slot, None);
    Ok(())
  }

  fn schema_fence(&self) -> SchemaFence {
    SchemaFence::new(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TableId::new(1),
      SchemaVer::new(1),
    )
  }

  async fn commit(mut self) -> RelResult<CommitRes> {
    for (slot, val) in take(&mut self.staged) {
      if let Some(val) = val {
        self.base.insert(slot, val);
      } else {
        self.base.remove(&slot);
      }
    }
    Ok(CommitRes {
      commit_ts: CdcCursor::ZERO.commit_ts,
    })
  }

  async fn rollback(self) -> RelResult<()> {
    Ok(())
  }
}
