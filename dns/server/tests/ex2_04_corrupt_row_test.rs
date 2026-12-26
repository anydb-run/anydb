//! Regression tests for `EX2_04`: a tampered mail row surfaces through
//! `SynthOutcome::err` instead of silently synthesizing "no record".

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::borrow::Cow;

use anydb_dns_core::cname_slug;
use anydb_dns_server::{DynamicZoneSpi, MailDynamic};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::WriteCond;
use anydb_spi_rel::{
  ColumnMeta, Handle, IndexMeta, PutMode, RelErr, RelKey, RelRow, RelStaticTable, RelTxn,
  RowBuilder, RowBytes, ShardKey, StaticTable, TableMeta, TableSchema,
};
use anydb_spi_type::{DatabaseId, Datum, OrgId, SchemaId, SchemaVer, TableId, TenantId};
use anydb_store::{KvRelEngine, rel_table_range};
use rel_derive::RelTable;

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 32,
  name = "mail_domain",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "row"
)]
struct TestMailDomainRow {
  domain_id: u64,
  tenant_id: u64,
  domain_norm: String,
  cname_base_id: u64,
  verify_token: Vec<u8>,
  ipv4_pool_id: u64,
  preferred_host_id: Option<u64>,
  user_send_enabled: bool,
  user_recv_enabled: bool,
  daily_send_quota: u32,
  created_ms: u64,
  updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 34,
  name = "mail_dkim_key",
  shard_by = "tenant_id",
  pk = ["domain_id", "slot"],
  cdc = "none"
)]
struct TestDkimKeyRow {
  domain_id: u64,
  slot: u8,
  tenant_id: u64,
  alg: u8,
  generation: u32,
  state: u8,
  enc_key_ver: u8,
  enc_secret: Vec<u8>,
  promoted_ms: u64,
  retire_until_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 40,
  name = "mail_host_ip",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
struct TestHostIpRow {
  host_id: u64,
  tenant_id: u64,
  host_name: String,
  role_mask: u16,
  ipv4_raw: Vec<u8>,
  v6_prefix: Option<Vec<u8>>,
  v6_ptr_delegated: bool,
  weight: u16,
  reported_ms: u64,
}

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn mail_rel() -> KvRelEngine<MemKvStore> {
  const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
  const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
  const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;
  let rel = KvRelEngine::new(MemKvStore::new());
  for schema in [&MAIL_DOMAIN_SCHEMA, &DKIM_KEY_SCHEMA, &HOST_IP_SCHEMA] {
    rel.register_static_table(schema);
    rel.register_table(schema_to_table_meta(schema));
  }
  rel
}

/// Overwrites the stored primary row with bytes that bypass the typed codec.
///
/// `RelTxn::put` decodes every row it stores, so undecodable payloads can only be
/// injected through the raw KV path; this is what storage corruption looks like.
async fn overwrite_raw(
  rel: &KvRelEngine<MemKvStore>,
  shard: &ShardKey,
  table: TableId,
  handle: &[u8],
  val: &[u8],
) {
  let (mut key, _) = rel_table_range(true, shard.as_slice(), table).expect("table range");
  key.push(b'r');
  key.extend_from_slice(handle);
  let mut txn = rel
    .begin(TenantId::ROOT, DatabaseId::new(1), SchemaId::new(1), table)
    .await
    .expect("begin raw");
  txn
    .put_raw_cond(key, val.to_vec(), WriteCond::None)
    .expect("raw put");
  txn.commit().await.expect("commit raw");
}

async fn put_host(rel: &KvRelEngine<MemKvStore>, row: &TestHostIpRow) {
  let mut txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestHostIpRow::TABLE,
    )
    .await
    .expect("begin host");
  TestHostIpRow::put(&mut txn, row).await.expect("put host");
  txn.commit().await.expect("commit host");
}

fn host_row(host_id: u64) -> TestHostIpRow {
  TestHostIpRow {
    host_id,
    tenant_id: TenantId::ROOT.get(),
    host_name: "edge1".to_owned(),
    role_mask: 1,
    ipv4_raw: vec![203, 0, 113, 10],
    v6_prefix: None,
    v6_ptr_delegated: false,
    weight: 10,
    reported_ms: 5,
  }
}

fn domain_row(domain_id: u64, tenant_id: TenantId) -> TestMailDomainRow {
  TestMailDomainRow {
    domain_id,
    tenant_id: tenant_id.get(),
    domain_norm: "example.com".to_owned(),
    cname_base_id: 0,
    verify_token: vec![1_u8; 16],
    ipv4_pool_id: 1,
    preferred_host_id: None,
    user_send_enabled: true,
    user_recv_enabled: true,
    daily_send_quota: 1000,
    created_ms: 2,
    updated_ms: 2,
  }
}

fn dkim_key_row(domain_id: u64, tenant_id: TenantId) -> TestDkimKeyRow {
  TestDkimKeyRow {
    domain_id,
    slot: 0,
    tenant_id: tenant_id.get(),
    alg: 1,
    generation: 1,
    state: 2,
    enc_key_ver: 1,
    enc_secret: Vec::new(),
    promoted_ms: 0,
    retire_until_ms: 0,
  }
}

/// Encodes a `mail_host_ip` row whose `host_name` column drifted from `text` to `u64`.
fn drifted_host_val() -> Vec<u8> {
  let col = |name: &str| {
    TestHostIpRow::SCHEMA
      .col_li
      .iter()
      .find(|col| col.name == name)
      .expect("host column")
      .col_id
  };
  let mut val = Vec::new();
  let mut b = RowBuilder::new(&mut val);
  b.start_row(4);
  b.push_col(col("host_id"), Datum::Uint8(10))
    .expect("host_id");
  b.push_col(col("host_name"), Datum::Uint8(10))
    .expect("drifted host_name");
  b.push_col(col("ipv4_raw"), Datum::Bytea(&[203, 0, 113, 10]))
    .expect("ipv4_raw");
  b.push_col(col("v6_prefix"), Datum::Null)
    .expect("v6_prefix");
  val
}

#[test]
fn ex2_04_corrupt_host_row_surfaces_through_synth_err() {
  block_on(async {
    let rel = mail_rel();
    let dynamic = MailDynamic::new(rel.clone(), "base.example").expect("dynamic");

    // Control: no host row is a true absence, not a failure.
    let absent = dynamic
      .synthesize(TenantId::ROOT, "_spf.example.com", 16)
      .await;
    assert!(absent.err.is_none());
    assert!(absent.records.is_empty());

    let host = host_row(9);
    put_host(&rel, &host).await;
    let healthy = dynamic
      .synthesize(TenantId::ROOT, "_spf.example.com", 16)
      .await;
    assert!(healthy.err.is_none());
    assert!(healthy.records.iter().any(|record| record.rtype == 16));

    // Undecodable payload written below the typed codec.
    let key = host.key();
    overwrite_raw(
      &rel,
      &key.shard_key(),
      TestHostIpRow::TABLE,
      key.to_handle().as_slice(),
      b"SROW\x00\x00\x00\x40garbage",
    )
    .await;
    let corrupt = dynamic
      .synthesize(TenantId::ROOT, "_spf.example.com", 16)
      .await;
    assert!(corrupt.records.is_empty());
    assert!(!corrupt.has_other_types);
    assert!(matches!(corrupt.err, Some(RelErr::TypeMismatch(_))));
  });
}

#[test]
fn ex2_04_drifted_host_column_surfaces_through_synth_err() {
  block_on(async {
    let rel = mail_rel();
    let shard = ShardKey::from_u64(TenantId::ROOT.get());
    let handle = Handle::from_i64(10);
    let mut txn = rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostIpRow::TABLE,
      )
      .await
      .expect("begin drifted");
    txn
      .put(
        TestHostIpRow::TABLE,
        &shard,
        RowBytes::new(handle.as_slice(), &drifted_host_val()),
        PutMode::Upsert,
      )
      .await
      .expect("put drifted");
    txn.commit().await.expect("commit drifted");

    let dynamic = MailDynamic::new(rel, "base.example").expect("dynamic");
    let drift = dynamic
      .synthesize(TenantId::ROOT, "_spf.example.com", 16)
      .await;
    assert!(drift.records.is_empty());
    assert!(!drift.has_other_types);
    let Some(RelErr::TypeMismatch(reason)) = drift.err.as_ref() else {
      panic!("expected type mismatch, got {:?}", drift.err);
    };
    assert!(reason.ends_with("holds u64, expected text"), "{reason}");
  });
}

#[test]
fn ex2_04_corrupt_dkim_key_row_surfaces_through_synth_err() {
  block_on(async {
    let tenant_id = TenantId::new(2).expect("tenant");
    let domain_id = 88_u64;
    let rel = mail_rel();
    let mut txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin domain");
    TestMailDomainRow::put(&mut txn, &domain_row(domain_id, tenant_id))
      .await
      .expect("put domain");
    txn.commit().await.expect("commit domain");

    let dynamic = MailDynamic::new(rel.clone(), "base.example").expect("dynamic");
    let owner = format!("s1.{}.dkim.example.com", cname_slug(domain_id));

    // Control: a missing key row is a true absence, not a failure.
    let absent = dynamic.synthesize(tenant_id, &owner, 16).await;
    assert!(absent.err.is_none());
    assert!(absent.records.is_empty());

    // Undecodable key row: the engine-side projection fails and the probe reports it.
    let key = dkim_key_row(domain_id, tenant_id).key();
    overwrite_raw(
      &rel,
      &key.shard_key(),
      TestDkimKeyRow::TABLE,
      key.to_handle().as_slice(),
      b"not-an-SROW-row",
    )
    .await;
    let corrupt = dynamic.synthesize(tenant_id, &owner, 16).await;
    assert!(corrupt.records.is_empty());
    assert!(matches!(corrupt.err, Some(RelErr::TypeMismatch(_))));
  });
}
