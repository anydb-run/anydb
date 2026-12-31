//! Regression tests for `EX2_04`: a tampered `dns_record` row fails the read with
//! `Error::Rel` instead of being skipped or mistaken for an absent record.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{DnsRecordCols, Error, read_dns_records_for_owner};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::WriteCond;
use anydb_spi_rel::{
  Handle, PutMode, RelErr, RelTxn, RowBuilder, RowBytes, RowKeyAad, ShardKey, StaticTable,
  TableSchema, static_row_aad_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, Datum, KeyspaceId, SchemaId, TenantId, TypeErr};
use anydb_store::{KvRelEngine, rel_table_range};
use rel_derive::RelTable;

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 17,
  name = "dns_record",
  shard_by = "tenant_id",
  pk = "record_id",
  cdc = "row"
)]
struct TestDnsRecordRow {
  record_id: u64,
  tenant_id: u64,
  zone_id: u64,
  owner_norm: String,
  rtype: u16,
  ttl: u32,
  rdata_wire: Vec<u8>,
  created_ms: u64,
  updated_ms: u64,
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

/// Stores a decodable `dns_record` row under `record_id` through the relational API.
///
/// `RelTxn::put` decodes every row it stores, so this path can only inject rows
/// whose columns drifted in type or went missing.
async fn store_row(rel: &KvRelEngine<MemKvStore>, tenant_id: TenantId, record_id: i64, val: &[u8]) {
  let mut txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::DNS_RECORD,
    )
    .await
    .expect("begin row");
  txn
    .put(
      sys_table_id::DNS_RECORD,
      &ShardKey::from_u64(tenant_id.get()),
      RowBytes::new(Handle::from_i64(record_id).as_slice(), val),
      PutMode::Upsert,
    )
    .await
    .expect("put row");
  txn.commit().await.expect("commit row");
}

/// Overwrites the stored primary row with bytes that bypass the typed codec.
async fn corrupt_row(
  rel: &KvRelEngine<MemKvStore>,
  tenant_id: TenantId,
  record_id: i64,
  val: &[u8],
) {
  let (mut key, _) = rel_table_range(
    true,
    ShardKey::from_u64(tenant_id.get()).as_slice(),
    sys_table_id::DNS_RECORD,
  )
  .expect("table range");
  key.push(b'r');
  key.extend_from_slice(Handle::from_i64(record_id).as_slice());
  let mut txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::DNS_RECORD,
    )
    .await
    .expect("begin raw");
  txn
    .put_raw_cond(key, val.to_vec(), WriteCond::None)
    .expect("raw put");
  txn.commit().await.expect("commit raw");
}

/// Encodes a `_spf.example.com` TXT `dns_record` row; `ttl` is passed in so a
/// drifted type or a missing column can be encoded.
fn dns_row_val(
  cols: &DnsRecordCols,
  record_id: u64,
  tenant_id: TenantId,
  ttl: Option<Datum<'_>>,
) -> Vec<u8> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle = Handle::from_i64(record_id as i64);
  let kv_key = static_row_aad_key(
    sys_table_id::DNS_RECORD,
    shard.as_slice(),
    handle.as_slice(),
  )
  .expect("dns record aad key");
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut b = RowBuilder::new_with_aad(&mut val, aad);
  b.start_row(6 + u32::from(ttl.is_some()));
  b.push_col(cols.record_id, Datum::Uint8(record_id))
    .expect("record_id");
  b.push_col(cols.tenant_id, Datum::Uint8(tenant_id.get()))
    .expect("tenant_id");
  b.push_col(cols.zone_id, Datum::Uint8(10)).expect("zone_id");
  b.push_col(cols.owner_norm, Datum::Text("_spf.example.com"))
    .expect("owner_norm");
  b.push_col(cols.rtype, Datum::Uint2(16)).expect("rtype");
  if let Some(ttl) = ttl {
    b.push_col(cols.ttl, ttl).expect("ttl");
  }
  b.push_col(cols.rdata_wire, Datum::Bytea(b"v=spf1 -all"))
    .expect("rdata_wire");
  val
}

#[test]
fn ex2_04_tampered_dns_record_row_fails_the_read() {
  block_on(Box::pin(async {
    const DNS_RECORD_SCHEMA: TableSchema = TestDnsRecordRow::SCHEMA;
    let rel = KvRelEngine::new(MemKvStore::new());
    rel.register_static_table(&DNS_RECORD_SCHEMA);
    rel.register_table(
      DNS_RECORD_SCHEMA
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
    let cols = DnsRecordCols::from_catalog(&rel).expect("dns cols");

    // Control: a healthy row is returned.
    let healthy = TenantId::new(2).expect("tenant 2");
    store_row(
      &rel,
      healthy,
      55,
      &dns_row_val(&cols, 55, healthy, Some(Datum::Uint4(300))),
    )
    .await;
    let recs = read_dns_records_for_owner(&rel, &cols, healthy, "_spf.example.com", Some(16))
      .await
      .expect("healthy read");
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].rdata_wire, b"v=spf1 -all");

    // An undecodable row stored below the typed codec aborts the scan instead of
    // being skipped, so the healthy row of the same shard is never returned partially.
    let undecodable = TenantId::new(3).expect("tenant 3");
    store_row(
      &rel,
      undecodable,
      55,
      &dns_row_val(&cols, 55, undecodable, Some(Datum::Uint4(300))),
    )
    .await;
    corrupt_row(&rel, undecodable, 56, b"SROW\x00\x00\x00\x07garbage").await;
    let err = read_dns_records_for_owner(&rel, &cols, undecodable, "_spf.example.com", Some(16))
      .await
      .expect_err("undecodable row must fail the read");
    assert!(matches!(err, Error::Rel(RelErr::TypeMismatch(_))));

    // A decodable row with a drifted column type is a type mismatch.
    let drifted = TenantId::new(4).expect("tenant 4");
    store_row(
      &rel,
      drifted,
      55,
      &dns_row_val(&cols, 55, drifted, Some(Datum::Text("300"))),
    )
    .await;
    let err = read_dns_records_for_owner(&rel, &cols, drifted, "_spf.example.com", Some(16))
      .await
      .expect_err("drifted row must fail the read");
    assert!(matches!(err, Error::Rel(RelErr::TypeMismatch(_))));

    // A required column that is absent is a schema error, not an absent record.
    let absent = TenantId::new(5).expect("tenant 5");
    store_row(&rel, absent, 55, &dns_row_val(&cols, 55, absent, None)).await;
    let err = read_dns_records_for_owner(&rel, &cols, absent, "_spf.example.com", Some(16))
      .await
      .expect_err("absent column must fail the read");
    assert!(matches!(
      err,
      Error::Rel(RelErr::Type(inner)) if matches!(&*inner, TypeErr::ColumnNotFound(_))
    ));
  }));
}
