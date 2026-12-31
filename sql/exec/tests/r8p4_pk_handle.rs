//! r8p4 primary-key handle contract tests.
//!
//! The table descriptor is the single source of primary-key column order,
//! borrowed encoder inputs produce one canonical handle, and a malformed,
//! missing, NULL or unsupported key is never confused with a keyless table.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  encode_pk_col_bytes, encode_pk_handle_for_col_li, encode_pk_handle_ordered, encode_pk_handle_row,
  pk_handle_of_value,
};
use anydb_index::{Handle, IndexKeyBuf};
use anydb_spi_type::SqlType;
use anydb_tuple::{BYTEA_TAG, KeyDatum, encode_key};

type TestResult = Result<(), Box<dyn error::Error>>;

fn pk_constraint(col_li: Vec<ColId>) -> ConstraintMeta {
  ConstraintMeta {
    name: "t_pkey".into(),
    pg_oid: NonZeroU32::new(1).expect("non-zero oid"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li,
    expr_raw: None,
  }
}

fn table_meta(column_li: Vec<ColumnMeta>, constraint_li: Vec<ConstraintMeta>) -> TableMeta {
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
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn int_col() -> ColumnMeta {
  ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)
}

#[test]
fn r8p4_descriptor_orders_pk_and_rejects_invalid_references() -> TestResult {
  let keyed = table_meta(
    vec![ColumnMeta::new(ColId::new(1), "a", SqlType::Int8)],
    vec![pk_constraint(vec![ColId::new(1)])],
  );
  assert_eq!(
    keyed.pk_col_li()?.map(<[ColId]>::to_vec),
    Some(vec![ColId::new(1)])
  );

  let mut dropped = keyed.clone();
  dropped.column_li[0].dropped = true;
  assert!(
    matches!(
      dropped.pk_col_li(),
      Err(anydb_catalog::Error::InvalidTable { .. })
    ),
    "dropped PK column must fail"
  );

  let missing = table_meta(vec![int_col()], vec![pk_constraint(vec![ColId::new(9)])]);
  assert!(
    matches!(
      missing.pk_col_li(),
      Err(anydb_catalog::Error::InvalidTable { .. })
    ),
    "missing PK column must fail"
  );

  let empty = table_meta(vec![int_col()], vec![pk_constraint(Vec::new())]);
  assert!(
    matches!(
      empty.pk_col_li(),
      Err(anydb_catalog::Error::InvalidTable { .. })
    ),
    "empty PK constraint must fail"
  );

  let keyless = table_meta(vec![int_col()], Vec::new());
  assert_eq!(keyless.pk_col_li()?, None);
  Ok(())
}

#[test]
fn r8p4_single_and_composite_handles_match_across_encoders() -> TestResult {
  let single = table_meta(vec![int_col()], vec![pk_constraint(vec![ColId::new(1)])]);
  let id = OwnedDatum::Int8(42);
  let direct = pk_handle_of_value(&id, SqlType::Int8)?;
  assert!(matches!(direct, Handle::Int(42)));
  assert_eq!(
    encode_pk_handle_for_col_li(&single, &[ColId::new(1)], &[&id])?,
    direct
  );
  assert_eq!(
    encode_pk_handle_ordered(&single, &[&id])?,
    Some(direct.clone())
  );
  assert_eq!(
    encode_pk_handle_row(&single, &[(ColId::new(1), id.clone())])?,
    Some(direct.clone())
  );
  // A single-column key is a complete integer handle, never a strict prefix.
  assert_eq!(
    encode_pk_handle_ordered(&single, &[&id])?,
    Some(direct.clone())
  );

  let composite = table_meta(
    vec![
      ColumnMeta::new(ColId::new(1), "a", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "b", SqlType::Text),
    ],
    vec![pk_constraint(vec![ColId::new(1), ColId::new(2)])],
  );
  let a = OwnedDatum::Int8(7);
  let b = OwnedDatum::Text("hello".into());
  let pk_li = [ColId::new(1), ColId::new(2)];
  let for_col = encode_pk_handle_for_col_li(&composite, &pk_li, &[&a, &b])?;
  let ordered =
    encode_pk_handle_ordered(&composite, &[&a, &b])?.ok_or("composite key must encode")?;
  let by_row = encode_pk_handle_row(
    &composite,
    &[(ColId::new(2), b.clone()), (ColId::new(1), a.clone())],
  )?
  .ok_or("composite row key must encode")?;
  assert_eq!(for_col, ordered);
  assert_eq!(for_col, by_row);
  assert!(for_col.is_common());

  let mut expected = IndexKeyBuf::with_capacity(64);
  encode_pk_col_bytes(&a, SqlType::Int8, &mut expected).ok_or("encode a")?;
  encode_pk_col_bytes(&b, SqlType::Text, &mut expected).ok_or("encode b")?;
  assert_eq!(for_col, Handle::Common(expected.into_vec()));
  Ok(())
}

#[test]
fn r8p4_long_text_prefix_and_full_handle_share_bytes() -> TestResult {
  let meta = table_meta(
    vec![
      ColumnMeta::new(ColId::new(1), "a", SqlType::Text),
      ColumnMeta::new(ColId::new(2), "b", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "c", SqlType::Int8),
    ],
    vec![pk_constraint(vec![
      ColId::new(1),
      ColId::new(2),
      ColId::new(3),
    ])],
  );
  let long = "x".repeat(4096);
  let a = OwnedDatum::Text(long.as_str().into());
  let b = OwnedDatum::Text("tail".into());
  let c = OwnedDatum::Int8(9);
  let pk_li = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let full = encode_pk_handle_for_col_li(&meta, &pk_li, &[&a, &b, &c])?;
  let ordered =
    encode_pk_handle_ordered(&meta, &[&a, &b, &c])?.ok_or("long composite key must encode")?;
  assert_eq!(full, ordered);
  // Long key bytes are copied into the contiguous handle without truncation.
  let full_bytes = full.encode_handle();
  assert!(full_bytes.len() > long.len());
  let short = OwnedDatum::Text("x".into());
  let short_handle = encode_pk_handle_for_col_li(&meta, &pk_li, &[&short, &b, &c])?;
  assert!(full_bytes.len() > short_handle.encode_handle().len());
  let mut expected = IndexKeyBuf::with_capacity(full_bytes.len());
  encode_pk_col_bytes(&a, SqlType::Text, &mut expected).ok_or("encode long a")?;
  encode_pk_col_bytes(&b, SqlType::Text, &mut expected).ok_or("encode long b")?;
  encode_pk_col_bytes(&c, SqlType::Int8, &mut expected).ok_or("encode long c")?;
  assert_eq!(full_bytes, expected.into_vec());
  Ok(())
}

#[test]
fn r8p4_empty_string_and_short_text_pk_handles() -> TestResult {
  let text_meta = table_meta(
    vec![ColumnMeta::new(ColId::new(1), "k", SqlType::Text)],
    vec![pk_constraint(vec![ColId::new(1)])],
  );
  let pk_li = [ColId::new(1)];
  let empty_text = OwnedDatum::Text("".into());
  let empty_handle = Handle::Common(vec![BYTEA_TAG, 0x00, 0x00]);
  assert_eq!(empty_handle.encode_handle().len(), 3);
  assert_eq!(
    pk_handle_of_value(&empty_text, SqlType::Text)?,
    empty_handle
  );
  assert_eq!(
    encode_pk_handle_for_col_li(&text_meta, &pk_li, &[&empty_text])?,
    empty_handle
  );
  assert_eq!(
    encode_pk_handle_ordered(&text_meta, &[&empty_text])?,
    Some(empty_handle.clone())
  );
  assert_eq!(
    encode_pk_handle_row(&text_meta, &[(ColId::new(1), empty_text.clone())])?,
    Some(empty_handle.clone())
  );

  // An empty `bytea` key shares the same three bytes as an empty `text` key.
  let bytea_meta = table_meta(
    vec![ColumnMeta::new(ColId::new(1), "k", SqlType::Bytea)],
    vec![pk_constraint(vec![ColId::new(1)])],
  );
  let empty_bytea = OwnedDatum::Bytea(Vec::new().into());
  assert_eq!(
    pk_handle_of_value(&empty_bytea, SqlType::Bytea)?,
    Handle::Common(vec![BYTEA_TAG, 0x00, 0x00])
  );
  assert_eq!(
    encode_pk_handle_for_col_li(&bytea_meta, &pk_li, &[&empty_bytea])?,
    Handle::Common(vec![BYTEA_TAG, 0x00, 0x00])
  );
  let zero_byte = OwnedDatum::Bytea(vec![0x00].into());
  assert_eq!(
    pk_handle_of_value(&zero_byte, SqlType::Bytea)?,
    encode_pk_handle_for_col_li(&bytea_meta, &pk_li, &[&zero_byte])?
  );

  // A single-byte text key keeps its exact bytes across every helper.
  let short_text = OwnedDatum::Text("a".into());
  let short_handle = Handle::Common(vec![BYTEA_TAG, b'a', 0x00, 0x00]);
  assert_eq!(
    pk_handle_of_value(&short_text, SqlType::Text)?,
    short_handle
  );
  assert_eq!(
    encode_pk_handle_for_col_li(&text_meta, &pk_li, &[&short_text])?,
    short_handle
  );
  assert_eq!(
    encode_pk_handle_ordered(&text_meta, &[&short_text])?,
    Some(short_handle.clone())
  );
  assert_eq!(
    encode_pk_handle_row(&text_meta, &[(ColId::new(1), short_text.clone())])?,
    Some(short_handle.clone())
  );

  // A composite key encodes the empty text component without dropping it.
  let composite = table_meta(
    vec![
      ColumnMeta::new(ColId::new(1), "a", SqlType::Text),
      ColumnMeta::new(ColId::new(2), "b", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "c", SqlType::Text),
    ],
    vec![pk_constraint(vec![
      ColId::new(1),
      ColId::new(2),
      ColId::new(3),
    ])],
  );
  let minus = OwnedDatum::Int8(-7);
  let tenant = OwnedDatum::Text("tenant".into());
  let composite_li = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let composite_handle =
    encode_pk_handle_for_col_li(&composite, &composite_li, &[&empty_text, &minus, &tenant])?;
  let mut expected = Vec::new();
  for datum in [
    KeyDatum::Bytea(b"".as_slice().into()),
    KeyDatum::Int(-7),
    KeyDatum::Bytea(b"tenant".as_slice().into()),
  ] {
    encode_key(&datum, &mut expected)?;
  }
  assert_eq!(composite_handle, Handle::Common(expected));
  assert_eq!(
    encode_pk_handle_ordered(&composite, &[&empty_text, &minus, &tenant])?,
    Some(composite_handle.clone())
  );
  assert_eq!(
    encode_pk_handle_row(
      &composite,
      &[
        (ColId::new(1), empty_text.clone()),
        (ColId::new(2), minus.clone()),
        (ColId::new(3), tenant.clone()),
      ],
    )?,
    Some(composite_handle)
  );
  Ok(())
}

#[test]
fn r8p4_invalid_keys_fail_instead_of_allocating_none() -> TestResult {
  let keyed = table_meta(
    vec![
      ColumnMeta::new(ColId::new(1), "a", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "b", SqlType::Text),
    ],
    vec![pk_constraint(vec![ColId::new(1), ColId::new(2)])],
  );

  let null = OwnedDatum::Null;
  let text = OwnedDatum::Text("x".into());
  assert!(matches!(
    encode_pk_handle_ordered(&keyed, &[&null, &text]),
    Err(anydb_exec::Error::Invalid("row has no primary key"))
  ));
  assert!(matches!(
    encode_pk_handle_for_col_li(&keyed, &[ColId::new(1), ColId::new(2)], &[&text, &text]),
    Err(anydb_exec::Error::Invalid("unsupported primary key type"))
  ));
  assert!(matches!(
    encode_pk_handle_row(&keyed, &[(ColId::new(1), OwnedDatum::Int8(1))]),
    Err(anydb_exec::Error::Invalid(
      "primary key column is missing from the row"
    ))
  ));
  assert!(matches!(
    encode_pk_handle_for_col_li(&keyed, &[ColId::new(9)], &[&text]),
    Err(anydb_exec::Error::Invalid(
      "primary key column is missing from the table"
    ))
  ));

  let unsupported = table_meta(
    vec![ColumnMeta::new(ColId::new(1), "p", SqlType::Point)],
    vec![pk_constraint(vec![ColId::new(1)])],
  );
  let point = OwnedDatum::Text("(1,2)".into());
  assert!(matches!(
    encode_pk_handle_ordered(&unsupported, &[&point]),
    Err(anydb_exec::Error::Invalid("unsupported primary key type"))
  ));

  let keyless = table_meta(vec![int_col()], Vec::new());
  assert_eq!(encode_pk_handle_ordered(&keyless, &[])?, None);
  assert_eq!(encode_pk_handle_row(&keyless, &[])?, None);
  Ok(())
}
