//! Bounded and unbounded strings on an ordinary derived static table.

use anydb_spi_rel::{
  RelErr, RelRow, RowBuilder, RowKeyAad, StaticTable, decode_static_row_with_aad,
};
use anydb_spi_type::{KeyspaceId, RowScratch, SqlType, TypeErr};
use rel_derive::RelTable;

#[derive(Debug, PartialEq, Eq, RelTable)]
#[rel_table(id = 3001, name = "label", shard_by = "id", pk = "id")]
struct Label {
  id: u64,
  #[rel_col(id = 4, varchar = 2)]
  name: Option<String>,
  #[rel_col(id = 8, ty = "Varchar")]
  note: String,
  #[rel_col(id = 9, varchar = 65536)]
  wide: String,
}

#[test]
fn derived_column_modifiers_are_preserved_for_nonconsecutive_ids() {
  let meta = Label::SCHEMA.to_table_meta();
  let actual: Vec<_> = meta
    .column_li
    .iter()
    .map(|col| (col.ty, col.typmod))
    .collect();
  assert_eq!(
    actual,
    [
      (SqlType::Uint8, -1),
      (SqlType::Varchar, 6),
      (SqlType::Varchar, -1),
      (SqlType::Varchar, 65540)
    ]
  );
  let mut label = Label {
    id: 1,
    name: None,
    note: "字".repeat(300),
    wide: "a".repeat(65536),
  };
  let aad_key = b"label-row-key-1";
  let aad = RowKeyAad::new(KeyspaceId::default(), aad_key);
  let mut buf = Vec::new();
  for name in [None, Some("树🌳".into())] {
    label.name = name;
    buf.clear();
    label
      .encode(&mut RowBuilder::new_with_aad(&mut buf, aad))
      .unwrap();
    let read = decode_static_row_with_aad::<Label>(&buf, &mut RowScratch::new(), aad).unwrap();
    assert_eq!(read, label);
  }
  label.name = Some("树🌳长".into());
  let mark = buf.len();
  assert!(
    matches!(label.encode(&mut RowBuilder::new_with_aad(&mut buf, aad)), Err(RelErr::Type(err)) if *err == TypeErr::StringTooLong(2))
  );
  assert_eq!(buf.len(), mark);
}
