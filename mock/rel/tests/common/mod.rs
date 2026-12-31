use anydb_spi_rel::{ColumnMeta, HandleLayout, IndexMeta, TableKind, TableMeta};
use anydb_spi_type::{ColId, DatabaseId, IndexId, OrgId, SchemaId, SchemaVer, SqlType, TableId};
pub use hio_test_support::block_on_once as block_on;

pub fn user_table_meta(table_id: TableId, shard_by: Vec<ColId>) -> TableMeta {
  let email_idx =
    IndexMeta::new(IndexId::new(1), "idx_email", vec![ColId::new(2)]).with_unique(true);
  let tag_idx = IndexMeta::new(IndexId::new(2), "idx_tag", vec![ColId::new(3)]);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id,
    name: "account".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "email", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "tag", SqlType::Text),
    ],
    index_li: vec![email_idx, tag_idx],
    partition: None,
    rls: false,
    force_rls: false,
  }
}
