//! Row v2 structural corruption must fail rather than fall back to defaults.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_store::{
  RowDecodeCtx, decode_row, decode_row_projected, encode_row, encode_row_xmin, parse_prepared_row,
  row_xmin,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta() -> TableMeta {
  let mut first = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  first.default_val = Some(OwnedDatum::Int8(77));
  let mut third = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
  third.default_val = Some(OwnedDatum::Int4(42));
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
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
    col_type_by_id: &[],
    col_slot_by_id: &[],
  }
}

fn swap_ids(row: &mut [u8], left: usize, right: usize, width: usize) {
  for offset in 0..width {
    row.swap(left + offset, right + offset);
  }
}

#[test]
fn r8k9_swapped_ids_error_instead_of_backfilling_defaults() -> TestResult {
  let meta = table_meta();
  let raw = encode_row(&row_a())?;
  // Small row: header(6) | id 1 | id 2 | offsets | values.
  let mut corrupt = raw.clone();
  swap_ids(&mut corrupt, 6, 7, 1);

  let ctx = decode_ctx(&meta);
  assert!(decode_row(&corrupt, &[ColId::new(1)], &meta).is_err());
  assert!(decode_row_projected(&corrupt, &[ColId::new(1)], ctx, false).is_err());
  assert!(decode_row_projected(&corrupt, &[ColId::new(1)], ctx, true).is_err());
  assert!(parse_prepared_row(&corrupt, ctx, false).is_err());
  Ok(())
}

#[test]
fn r8k9_big_checked_xmin_row_rejects_swapped_ids() -> TestResult {
  let mut meta = table_meta();
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(300), "big", SqlType::Int8));
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(300), OwnedDatum::Int8(300)),
  ];
  let raw = encode_row_xmin(&value_li, 0x1234_5678)?;
  // Big row: header(6) | id 1(4) | id 300(4) | offsets | values | trailer(9).
  assert_eq!(raw[1] & 0x01, 0x01);
  assert_eq!(raw[1] & 0x02, 0x02);
  let projection = [ColId::new(1), ColId::new(300)];
  let ctx = decode_ctx(&meta);
  assert_eq!(decode_row(&raw, &projection, &meta)?, value_li);
  assert_eq!(row_xmin(&raw)?, Some(0x1234_5678));

  let mut corrupt = raw;
  swap_ids(&mut corrupt, 6, 10, 4);
  assert!(decode_row(&corrupt, &projection, &meta).is_err());
  assert!(decode_row_projected(&corrupt, &projection, ctx, true).is_err());
  assert!(decode_row_projected(&corrupt, &projection, ctx, false).is_err());
  assert!(row_xmin(&corrupt).is_err());
  Ok(())
}

#[test]
fn r8k9_point_projection_and_backfill_agree_on_valid_rows() -> TestResult {
  let meta = table_meta();
  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let ctx = decode_ctx(&meta);

  // Historical row missing column 3: only the absent column is backfilled.
  let old_raw = encode_row(&row_a())?;
  let expected = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
    (ColId::new(3), OwnedDatum::Int4(42)),
  ];
  assert_eq!(decode_row(&old_raw, &projection, &meta)?, expected);
  assert_eq!(
    decode_row_projected(&old_raw, &projection, ctx, false)?,
    expected
      .iter()
      .map(|(_, value)| value.clone())
      .collect::<Vec<_>>()
  );
  let prepared = parse_prepared_row(&old_raw, ctx, false)?;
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
  let raw = encode_row_xmin(&value_li, 99)?;
  assert_eq!(
    decode_row_projected(&raw, &projection, ctx, true)?,
    value_li
      .iter()
      .map(|(_, value)| value.clone())
      .collect::<Vec<_>>()
  );
  let prepared = parse_prepared_row(&raw, ctx, true)?;
  assert_eq!(prepared.xmin(), Some(99));
  assert_eq!(
    prepared.decode_col(ColId::new(2))?,
    OwnedDatum::Text("".into())
  );
  assert_eq!(prepared.decode_col(ColId::new(3))?, OwnedDatum::Null);
  Ok(())
}
