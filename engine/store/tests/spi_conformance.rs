//! Conformance and behavioral tests for [`KvRelEngine`] over `MemKvStore`.

use std::error;

use anydb_mock_kv::MemKvStore;
use anydb_spi_rel::{
  ColumnMeta, DatabaseMeta, HandleLayout, IndexMeta, TableKind, TableMeta,
};
use anydb_spi_type::{ColId, DatabaseId, IndexId, OrgId, SchemaId, SchemaVer, SqlType, TableId};
use anydb_store::KvRelEngine;

#[path = "spi_conformance/cdc.rs"]
mod cdc;
#[path = "spi_conformance/index_and_batch.rs"]
mod index_and_batch;
#[path = "spi_conformance/ordkey_and_key_codec.rs"]
mod ordkey_and_key_codec;

type TestResult = Result<(), Box<dyn error::Error>>;

const ORG_ID: OrgId = OrgId::new(1);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);
const TABLE_ID: TableId = TableId::new(5000);
const UNCOLOCATED_TABLE_ID: TableId = TableId::new(5001);
const UNIQUE_IDX_ID: IndexId = IndexId::new(1);
const NON_UNIQUE_IDX_ID: IndexId = IndexId::new(2);

fn db_meta() -> DatabaseMeta {
  DatabaseMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    name: "app".into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  }
}

fn colocated_table_meta() -> TableMeta {
  TableMeta {
    org_id: ORG_ID,
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TABLE_ID,
    name: "account".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: vec![ColId::new(1)],
    colocation_group: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "tenant_id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "email", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "region", SqlType::Text),
    ],
    index_li: vec![
      IndexMeta::new(UNIQUE_IDX_ID, "idx_email", vec![ColId::new(2)]).with_unique(true),
      IndexMeta::new(NON_UNIQUE_IDX_ID, "idx_region", vec![ColId::new(3)]),
    ],
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn plain_table_meta() -> TableMeta {
  let mut meta = colocated_table_meta();
  meta.table_id = UNCOLOCATED_TABLE_ID;
  meta.name = "global_cfg".into();
  meta.shard_by.clear();
  meta.index_li.clear();
  meta
}

fn make_engine() -> KvRelEngine<MemKvStore> {
  let engine = KvRelEngine::new(MemKvStore::new());
  engine.register_database(db_meta());
  engine.register_table(colocated_table_meta());
  engine.register_table(plain_table_meta());
  engine
}
