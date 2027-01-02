//! Regression tests for `EX2_04`: a tampered mail row surfaces through
//! `SynthOutcome::err` instead of silently synthesizing "no record".

use core::{future::Future, net::SocketAddr};
use std::rc::Rc;

use anydb_dns_core::DnsPlane;
use anydb_dns_server::{AuthorityService, DnsServerConfig, DynamicZoneSpi, Error, MailDynamic};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::WriteCond;
use anydb_spi_rel::{
  Handle, PutMode, RelErr, RelKey, RelRow, RelStaticTable, RelTxn, RowBuilder, RowBytes, RowKeyAad,
  ShardKey, StaticTable, TableSchema, static_row_aad_key,
};
use anydb_spi_type::{DatabaseId, Datum, KeyspaceId, SchemaId, TableId, TenantId, cname_slug};
use anydb_store::{KvRelEngine, rel_table_range};
use dns_wire::{QType, RCode, RData};
use hio_dns::{DnsQuery, DnsZoneSpi};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;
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
  enc_key_ver: u32,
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

fn block_on<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(fut)
}

fn mail_rel() -> KvRelEngine<MemKvStore> {
  const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
  const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
  const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;
  let rel = KvRelEngine::new(MemKvStore::new());
  for schema in [&MAIL_DOMAIN_SCHEMA, &DKIM_KEY_SCHEMA, &HOST_IP_SCHEMA] {
    rel.register_static_table(schema);
    rel.register_table(
      schema
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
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
  let shard = ShardKey::from_u64(TenantId::ROOT.get());
  let handle = Handle::from_i64(10);
  let kv_key = static_row_aad_key(TestHostIpRow::TABLE, shard.as_slice(), handle.as_slice())
    .expect("host aad key");
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut b = RowBuilder::new_with_aad(&mut val, aad);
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
  block_on(Box::pin(async {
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
    // The direct row write bypasses CDC, so drop the cached empty host snapshot.
    dynamic.invalidate_host_ip();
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
      b"\xA0\x40garbage",
    )
    .await;
    // The raw overwrite bypasses CDC as well, so the healthy snapshot must not be reused.
    dynamic.invalidate_host_ip();
    let corrupt = dynamic
      .synthesize(TenantId::ROOT, "_spf.example.com", 16)
      .await;
    assert!(corrupt.records.is_empty());
    assert!(!corrupt.has_other_types);
    assert!(matches!(corrupt.err, Some(RelErr::TypeMismatch(_))));
  }));
}

#[test]
fn ex2_04_drifted_host_column_surfaces_through_synth_err() {
  block_on(Box::pin(async {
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
  }));
}

#[test]
fn ex2_04_corrupt_dkim_key_row_surfaces_through_synth_err() {
  block_on(Box::pin(async {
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
      b"not-a-compact-row",
    )
    .await;
    let corrupt = dynamic.synthesize(tenant_id, &owner, 16).await;
    assert!(corrupt.records.is_empty());
    assert!(matches!(corrupt.err, Some(RelErr::TypeMismatch(_))));
  }));
}

fn query<'a>(name: &'a str, qtype: QType) -> DnsQuery<'a> {
  DnsQuery {
    name_norm: name,
    qname_raw: name,
    qtype,
    client: SocketAddr::from(([127, 0, 0, 1], 5300)),
    is_tcp: false,
  }
}

#[test]
fn ex2_04_authority_lookup_surfaces_corrupt_rows_without_caching_nxdomain() {
  block_on(Box::pin(async {
    let tenant_id = TenantId::new(2).expect("tenant");
    let domain_id = 88_u64;
    let rel = mail_rel();
    let host = host_row(9);
    put_host(&rel, &host).await;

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

    let dns = DnsPlane::new(MemKvStore::new()).expect("dns plane");
    dns
      .create_zone(tenant_id, "example.com", false, 6)
      .await
      .expect("zone");
    let dynamic = MailDynamic::new(rel.clone(), "base.example").expect("dynamic");
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());

    // Corrupt `mail_host_ip`: the SPF probe fails and the lookup surfaces a rel error.
    let host_key = host.key();
    overwrite_raw(
      &rel,
      &host_key.shard_key(),
      TestHostIpRow::TABLE,
      host_key.to_handle().as_slice(),
      b"\xA0\x40garbage",
    )
    .await;
    let spf_err = service
      .lookup(&query("_spf.example.com", QType::Txt))
      .await
      .expect_err("corrupt host row must surface");
    assert!(matches!(spf_err, Error::Rel(_)));
    assert_eq!(service.cache_stats().miss_cnt, 0);
    assert_eq!(service.cache_stats().hit_cnt, 0);

    // Repeating the probe must not be served a cached NxDomain.
    let spf_again = service
      .lookup(&query("_spf.example.com", QType::Txt))
      .await
      .expect_err("corrupt host row must surface again");
    assert!(matches!(spf_again, Error::Rel(_)));
    assert_eq!(service.cache_stats().miss_cnt, 0);

    // Corrupt `mail_dkim_key`: the DKIM probe fails and the lookup surfaces a rel error.
    let dkim_key = dkim_key_row(domain_id, tenant_id).key();
    overwrite_raw(
      &rel,
      &dkim_key.shard_key(),
      TestDkimKeyRow::TABLE,
      dkim_key.to_handle().as_slice(),
      b"not-a-compact-row",
    )
    .await;
    let owner = format!("s1.{}.dkim.example.com", cname_slug(domain_id));
    let dkim_err = service
      .lookup(&query(&owner, QType::Txt))
      .await
      .expect_err("corrupt dkim row must surface");
    assert!(matches!(dkim_err, Error::Rel(_)));
    assert_eq!(service.cache_stats().miss_cnt, 0);

    // Repairing the backing row lets the probe synthesize again instead of reusing a negative entry.
    let repaired_shard = host_key.shard_key();
    let repaired_handle = host_key.to_handle();
    let repaired_kv_key = static_row_aad_key(
      TestHostIpRow::TABLE,
      repaired_shard.as_slice(),
      repaired_handle.as_slice(),
    )
    .expect("repaired host aad key");
    let repaired_aad = RowKeyAad::new(KeyspaceId::default(), &repaired_kv_key);
    let mut repaired = Vec::new();
    let mut builder = RowBuilder::new_with_aad(&mut repaired, repaired_aad);
    host.encode(&mut builder).expect("encode host");
    overwrite_raw(
      &rel,
      &host_key.shard_key(),
      TestHostIpRow::TABLE,
      host_key.to_handle().as_slice(),
      &repaired,
    )
    .await;
    let spf = service
      .lookup(&query("_spf.example.com", QType::Txt))
      .await
      .expect("repaired spf");
    assert_eq!(spf.rcode, RCode::NoError);
    assert!(
      spf
        .answer_li
        .iter()
        .any(|rr| matches!(&rr.rdata, RData::Txt(_)))
    );
    assert_eq!(service.cache_stats().miss_cnt, 1);
  }));
}
