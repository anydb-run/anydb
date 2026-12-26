//! Row v2 structural corruption must fail rather than fall back to defaults.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_spi_type::KeyspaceId;
use anydb_store::{
  RowDecodeCtx, decode_row, decode_row_projected, encode_row, encode_row_xmin, parse_prepared_row,
};
use anydb_tuple::{RowKeyAad, RowV2};

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_aad() -> RowKeyAad<'static> {
  RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  )
}

fn table_meta() -> TableMeta {
  let mut first = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  first.missing_val = Some(OwnedDatum::Int8(77));
  let mut third = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
  third.missing_val = Some(OwnedDatum::Int4(42));
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      first,
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
      third,
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

fn decode_ctx(meta: &TableMeta) -> RowDecodeCtx<'_> {
  RowDecodeCtx {
    meta,
    col_slot_by_id: &[],
    row_schema: None,
  }
}

fn swap_ids(row: &mut [u8], left: usize, right: usize, width: usize) {
  for offset in 0..width {
    row.swap(left + offset, right + offset);
  }
}

#[test]
fn r8k9_swapped_ids_error_instead_of_backfilling_defaults() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4),
  ];
  let aad = test_aad();
  let sparse_row = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(3), OwnedDatum::Int4(42)),
  ];
  let raw = encode_row(&sparse_row, aad)?;
  // Sparse self-contained row: header(2) | id_wide(1) | id 1 | id 3 | offsets | values.
  assert_eq!(raw[0] & 0x10, 0x10);
  let mut corrupt = raw.clone();
  swap_ids(&mut corrupt, 3, 4, 1);

  let ctx = decode_ctx(&meta);
  assert!(matches!(
    decode_row(&corrupt, &[ColId::new(1)], &meta, aad),
    Err(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. } | anydb_tuple::Error::ColumnOrder(_)
    ))
  ));
  assert!(matches!(
    decode_row_projected(&corrupt, &[ColId::new(1)], ctx, aad),
    Err(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. } | anydb_tuple::Error::ColumnOrder(_)
    ))
  ));
  assert!(matches!(
    parse_prepared_row(&corrupt, ctx, aad),
    Err(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. } | anydb_tuple::Error::ColumnOrder(_)
    ))
  ));
  Ok(())
}

#[test]
fn r8k9_big_checked_xmin_row_rejects_swapped_ids() -> TestResult {
  let mut meta = table_meta();
  let aad = test_aad();
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(300), "big", SqlType::Int8));
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(300), OwnedDatum::Int8(300)),
  ];
  let raw = encode_row_xmin(&value_li, 0x1234_5678, aad)?;
  // Big sparse row: header(2) | id_wide=1(1) | id 1(4) | id 300(4) | offsets | values | trailer(13).
  assert_eq!(raw[0] & 0x04, 0x04);
  assert_eq!(raw[0] & 0x10, 0x10);
  assert_eq!(raw[2], 1);
  let projection = [ColId::new(1), ColId::new(300)];
  let ctx = decode_ctx(&meta);
  assert_eq!(decode_row(&raw, &projection, &meta, aad)?, value_li);
  assert_eq!(RowV2::parse(&raw, aad)?.extra(), 0x1234_5678);

  let mut corrupt = raw;
  swap_ids(&mut corrupt, 3, 7, 4);
  assert!(matches!(
    decode_row(&corrupt, &projection, &meta, aad),
    Err(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. } | anydb_tuple::Error::ColumnOrder(_)
    ))
  ));
  assert!(matches!(
    decode_row_projected(&corrupt, &projection, ctx, aad),
    Err(anydb_store::Error::Tuple(
      anydb_tuple::Error::ChecksumMismatch { .. } | anydb_tuple::Error::ColumnOrder(_)
    ))
  ));
  assert!(matches!(
    RowV2::parse(&corrupt, aad),
    Err(anydb_tuple::Error::ChecksumMismatch { .. } | anydb_tuple::Error::ColumnOrder(_))
  ));
  Ok(())
}

#[test]
fn r8k9_point_projection_and_backfill_agree_on_valid_rows() -> TestResult {
  let meta = table_meta();
  let aad = test_aad();
  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let ctx = decode_ctx(&meta);

  // Historical row missing column 3: only the absent column is backfilled.
  let old_raw = encode_row(&row_a(), aad)?;
  let expected = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
    (ColId::new(3), OwnedDatum::Int4(42)),
  ];
  assert_eq!(decode_row(&old_raw, &projection, &meta, aad)?, expected);
  assert_eq!(
    decode_row_projected(&old_raw, &projection, ctx, aad)?,
    expected
      .iter()
      .map(|(_, value)| value.clone())
      .collect::<Vec<_>>()
  );
  let prepared = parse_prepared_row(&old_raw, ctx, aad)?;
  assert_eq!(prepared.decode_col(ColId::new(1))?, OwnedDatum::Int8(1));
  assert_eq!(
    prepared.decode_col(ColId::new(2))?,
    OwnedDatum::Text("alpha".into())
  );
  assert_eq!(prepared.decode_col(ColId::new(3))?, OwnedDatum::Int4(42));

  // Checked row with xmin and an empty text value keeps the empty value distinct.
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Int8(9)),
    (ColId::new(2), OwnedDatum::Text("".into())),
    (ColId::new(3), OwnedDatum::Null),
  ];
  let raw = encode_row_xmin(&value_li, 99, aad)?;
  assert_eq!(
    decode_row_projected(&raw, &projection, ctx, aad)?,
    value_li
      .iter()
      .map(|(_, value)| value.clone())
      .collect::<Vec<_>>()
  );
  let prepared = parse_prepared_row(&raw, ctx, aad)?;
  assert_eq!(prepared.xmin(), 99);
  assert_eq!(
    prepared.decode_col(ColId::new(2))?,
    OwnedDatum::Text("".into())
  );
  assert_eq!(prepared.decode_col(ColId::new(3))?, OwnedDatum::Null);
  Ok(())
}
