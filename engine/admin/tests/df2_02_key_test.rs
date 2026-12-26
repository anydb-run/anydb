//! Regression tests for `anydb_admin_core::key` domain validation and canonical key layout.

use anydb_admin_core::key::{parse_usage_pub_manifest_key, usage_pub_manifest_key};
use anydb_rel_sys::{USAGE_PUB_SCHEMA, UsagePubRow, UsagePubRowKey, schema_to_table_meta};
use anydb_spi_rel::{RelKey, RelRow, RelTable};
use anydb_spi_type::EngineId;
use anydb_store::{DecodedKey, KvRelTable, decode_kv_key};
use anydb_usage::SUBJECT_DB;

#[test]
fn rejects_reclaim_tag_g_and_non_colocated_keys() {
  let pk = UsagePubRowKey {
    tenant_id: 42,
    period_ts: 202503,
    engine_id: EngineId::PG.get(),
    subject_kind: SUBJECT_DB,
    subject_id: 77,
  };
  let handle = pk.to_handle();

  // Counterexample: b'g' || table_id(13) || b'r' || handle must never be parsed as usage_pub.
  let mut reclaim_domain_key = Vec::with_capacity(10 + handle.as_slice().len());
  reclaim_domain_key.push(b'g');
  reclaim_domain_key.extend_from_slice(&UsagePubRow::TABLE.get().to_be_bytes());
  reclaim_domain_key.push(b'r');
  reclaim_domain_key.extend_from_slice(handle.as_slice());
  assert_eq!(parse_usage_pub_manifest_key(&reclaim_domain_key), None);

  // Non-colocated b't' key must also be rejected.
  let mut non_colocated = Vec::with_capacity(10 + handle.as_slice().len());
  non_colocated.push(b't');
  non_colocated.extend_from_slice(&UsagePubRow::TABLE.get().to_be_bytes());
  non_colocated.push(b'r');
  non_colocated.extend_from_slice(handle.as_slice());
  assert_eq!(parse_usage_pub_manifest_key(&non_colocated), None);

  // Colocated b's' key with auxiliary reclaim record tag b'g' must be rejected.
  let mut colocated_reclaim = Vec::with_capacity(19 + handle.as_slice().len());
  colocated_reclaim.push(b's');
  colocated_reclaim.push(8);
  colocated_reclaim.extend_from_slice(&42_u64.to_be_bytes());
  colocated_reclaim.extend_from_slice(&UsagePubRow::TABLE.get().to_be_bytes());
  colocated_reclaim.push(b'g');
  colocated_reclaim.extend_from_slice(handle.as_slice());
  assert_eq!(parse_usage_pub_manifest_key(&colocated_reclaim), None);
  assert!(matches!(decode_kv_key(&colocated_reclaim), Ok(None)));

  // Colocated key with tenant_id == 0 must be rejected.
  let zero_tenant = usage_pub_manifest_key(0, 202503, EngineId::PG, 77);
  assert_eq!(parse_usage_pub_manifest_key(&zero_tenant), None);
  assert_eq!(parse_usage_pub_manifest_key(&[]), None);
}

#[test]
fn usage_pub_manifest_key_matches_rel_row_key_and_roundtrips() {
  let org_id = 42_u64;
  let month = 202503_u32;
  let engine = EngineId::PG;
  let db_id = 77_u64;

  let encoded = usage_pub_manifest_key(org_id, month, engine, db_id);
  let pk = UsagePubRowKey {
    tenant_id: org_id,
    period_ts: u64::from(month),
    engine_id: engine.get(),
    subject_kind: SUBJECT_DB,
    subject_id: db_id,
  };
  let tbl = KvRelTable::new(schema_to_table_meta(&USAGE_PUB_SCHEMA));
  let expected = tbl
    .row_key(&pk.shard_key(), &pk.to_handle())
    .expect("canonical rel_row_key")
    .into_vec();

  let expected_shard = org_id.to_be_bytes();
  let expected_handle = pk.to_handle();
  assert_eq!(encoded, expected);
  assert_eq!(
    parse_usage_pub_manifest_key(&encoded),
    Some((org_id, month, engine, db_id))
  );
  assert_eq!(
    decode_kv_key(&encoded).expect("decode_kv_key"),
    Some(DecodedKey::Row {
      table: UsagePubRow::TABLE,
      shard: &expected_shard,
      handle: expected_handle.as_slice(),
    })
  );
}

#[test]
fn rejects_invalid_subject_zero_db_or_overflow_month() {
  assert_eq!(
    parse_usage_pub_manifest_key(&usage_pub_manifest_key(42, 202503, EngineId::PG, 0)),
    None
  );

  let tbl = KvRelTable::new(schema_to_table_meta(&USAGE_PUB_SCHEMA));
  let bad_subject = UsagePubRowKey {
    tenant_id: 42,
    period_ts: 202503,
    engine_id: EngineId::PG.get(),
    subject_kind: SUBJECT_DB.wrapping_add(1),
    subject_id: 77,
  };
  let bad_subject_key = tbl
    .row_key(&bad_subject.shard_key(), &bad_subject.to_handle())
    .expect("row_key")
    .into_vec();
  assert_eq!(parse_usage_pub_manifest_key(&bad_subject_key), None);

  let overflow_month = UsagePubRowKey {
    tenant_id: 42,
    period_ts: u64::from(u32::MAX) + 1,
    engine_id: EngineId::PG.get(),
    subject_kind: SUBJECT_DB,
    subject_id: 77,
  };
  let overflow_month_key = tbl
    .row_key(&overflow_month.shard_key(), &overflow_month.to_handle())
    .expect("row_key")
    .into_vec();
  assert_eq!(parse_usage_pub_manifest_key(&overflow_month_key), None);
}
