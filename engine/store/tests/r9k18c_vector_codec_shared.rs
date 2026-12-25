//! r9k18c: row storage shares the `VectorFloat32` wire codec contract.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_spi_type::KeyspaceId;
use anydb_store::{Error, decode_row, encode_row};
use anydb_tuple::{Error as TupleError, RowFieldLen, RowKeyAad, RowV2, encode_row_layout_xmin};

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_aad() -> RowKeyAad<'static> {
  RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  )
}

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "vector".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "emb", SqlType::Vector)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_with_payload(payload: &[u8]) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut raw = payload.to_vec();
  encode_row_layout_xmin(
    &[RowFieldLen::new(1, Some(payload.len()))],
    &mut raw,
    0,
    test_aad(),
  )?;
  Ok(raw)
}

#[test]
fn r9k18c_row_vector_round_trips_original_wire_bytes() -> TestResult {
  let aad = test_aad();
  let row = vec![(ColId::new(1), OwnedDatum::Vector(vec![1.5_f32, -2.5_f32]))];
  let raw = encode_row(&row, aad)?;
  let parsed = RowV2::parse(&raw, aad)?;
  let payload = parsed.get(1)?.ok_or("missing vector payload")?;
  let mut expected = 2_u32.to_le_bytes().to_vec();
  expected.extend_from_slice(&1.5_f32.to_le_bytes());
  expected.extend_from_slice(&(-2.5_f32).to_le_bytes());
  assert_eq!(payload, expected.as_slice());
  let decoded = decode_row(&raw, &[ColId::new(1)], &table_meta(), aad)?;
  assert_eq!(decoded, row);
  Ok(())
}

#[test]
fn r9k18c_row_vector_encoding_rejects_non_finite() {
  let aad = test_aad();
  for element in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
    let err = encode_row(
      &[(ColId::new(1), OwnedDatum::Vector(vec![1.0_f32, element]))],
      aad,
    )
    .expect_err("a non-finite vector must not encode");
    assert!(
      matches!(err, Error::Tuple(TupleError::VectorNotFinite(1))),
      "{element}: {err:?}"
    );
  }
}

#[test]
fn r9k18c_row_vector_decoding_rejects_non_finite() -> TestResult {
  let meta = table_meta();
  let aad = test_aad();
  for element in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
    let mut payload = 1_u32.to_le_bytes().to_vec();
    payload.extend_from_slice(&element.to_le_bytes());
    let raw = row_with_payload(&payload)?;
    let err = decode_row(&raw, &[ColId::new(1)], &meta, aad)
      .expect_err("a non-finite vector must not decode");
    assert!(
      matches!(err, Error::Tuple(TupleError::VectorNotFinite(0))),
      "{element}: {err:?}"
    );
  }
  Ok(())
}

#[test]
fn r9k18c_row_vector_decoding_rejects_truncated_mismatched_and_trailing_payload() -> TestResult {
  let meta = table_meta();
  let aad = test_aad();

  // Dimension 2 with only one element behind it.
  let mut truncated = 2_u32.to_le_bytes().to_vec();
  truncated.extend_from_slice(&1.0_f32.to_le_bytes());
  let raw = row_with_payload(&truncated)?;
  let err = decode_row(&raw, &[ColId::new(1)], &meta, aad).expect_err("truncated vector must fail");
  assert!(
    matches!(
      err,
      Error::Tuple(TupleError::UnexpectedEof("vector payload"))
    ),
    "{err:?}"
  );

  // Dimension 1 padded with an extra element.
  let mut trailing = 1_u32.to_le_bytes().to_vec();
  trailing.extend_from_slice(&1.0_f32.to_le_bytes());
  trailing.extend_from_slice(&2.0_f32.to_le_bytes());
  let raw = row_with_payload(&trailing)?;
  let err =
    decode_row(&raw, &[ColId::new(1)], &meta, aad).expect_err("trailing vector bytes must fail");
  assert!(
    matches!(err, Error::CorruptRow("vector trailing bytes")),
    "{err:?}"
  );

  // Incomplete dimension header.
  let raw = row_with_payload(&[1_u8, 0])?;
  let err =
    decode_row(&raw, &[ColId::new(1)], &meta, aad).expect_err("missing dimension must fail");
  assert!(
    matches!(
      err,
      Error::Tuple(TupleError::UnexpectedEof("vector dimension"))
    ),
    "{err:?}"
  );
  Ok(())
}
