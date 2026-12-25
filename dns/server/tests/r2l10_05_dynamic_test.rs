//! Regression tests for `R2L10_05`: dual-active DKIM slot lookup (`s1` + `s2`),
//! `RowScratch`/rollback hygiene, and single-call `DynamicZoneSpi` negative routing.

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  net::SocketAddr,
  task::{Context, Poll, Waker},
};
use std::{borrow::Cow, rc::Rc};

use anydb_dns_core::DnsPlane;
use anydb_dns_server::{
  AuthorityService, DkimKeyring, DnsServerConfig, DynamicZoneSpi, MailDynamic, SynthOutcome,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelRow, RelStaticTable, RelTxn, StaticTable, TableMeta, TableSchema,
};
use anydb_spi_type::{DatabaseId, OrgId, SchemaId, SchemaVer, TenantId};
use anydb_store::KvRelEngine;
use dns_wire::{QType, RCode, RData};
use hio_dns::{DnsQuery, DnsZoneSpi};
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
fn r2l10_05_dual_active_dkim_serves_both_s1_and_s2() {
  block_on(async {
    const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
    const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
    const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;

    let mail_rel = KvRelEngine::new(MemKvStore::new());
    for schema in [&MAIL_DOMAIN_SCHEMA, &DKIM_KEY_SCHEMA, &HOST_IP_SCHEMA] {
      mail_rel.register_static_table(schema);
      mail_rel.register_table(schema_to_table_meta(schema));
    }

    let tenant_id = TenantId::new(2).expect("tenant");
    let domain_id = 88_u64;
    let keyring = DkimKeyring::with_key(1, [0x77_u8; 32]);

    let rsa_s1 = mail_auth_core::RsaKeyPair::generate().expect("rsa s1");
    let rsa_s2 = mail_auth_core::RsaKeyPair::generate().expect("rsa s2");
    let exp_s1 = rsa_s1.dkim_txt_value().expect("txt s1");
    let exp_s2 = rsa_s2.dkim_txt_value().expect("txt s2");
    assert_ne!(exp_s1, exp_s2);

    let aad0 = mail_auth_core::dkim_aad(tenant_id.get(), domain_id, 0, 1, 1);
    let aad1 = mail_auth_core::dkim_aad(tenant_id.get(), domain_id, 1, 2, 1);
    let sec0 =
      mail_auth_core::seal_dkim_secret(&keyring, 1, &aad0, &rsa_s1.to_pq_bytes().expect("pq0"))
        .expect("seal 0");
    let sec1 =
      mail_auth_core::seal_dkim_secret(&keyring, 1, &aad1, &rsa_s2.to_pq_bytes().expect("pq1"))
        .expect("seal 1");

    let mut txn = mail_rel
      .begin(
        tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin mail");
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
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
      },
    )
    .await
    .expect("put domain");
    TestDkimKeyRow::put(
      &mut txn,
      &TestDkimKeyRow {
        domain_id,
        slot: 0,
        tenant_id: tenant_id.get(),
        alg: 1,
        generation: 1,
        state: 2,
        enc_key_ver: 1,
        enc_secret: sec0,
        promoted_ms: 10,
        retire_until_ms: 0,
      },
    )
    .await
    .expect("put slot 0");
    TestDkimKeyRow::put(
      &mut txn,
      &TestDkimKeyRow {
        domain_id,
        slot: 1,
        tenant_id: tenant_id.get(),
        alg: 1,
        generation: 2,
        state: 2,
        enc_key_ver: 1,
        enc_secret: sec1,
        promoted_ms: 20,
        retire_until_ms: 0,
      },
    )
    .await
    .expect("put slot 1");
    txn.commit().await.expect("commit mail");

    let dns = DnsPlane::new(MemKvStore::new()).expect("dns plane");
    dns
      .create_zone(tenant_id, "example.com", false, 6)
      .await
      .expect("zone");
    let dynamic = MailDynamic::new(mail_rel, "base.example")
      .expect("dynamic")
      .with_dkim_keyring(keyring);
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());

    let slug = anydb_dns_core::cname_slug(domain_id);
    let s1_owner = format!("s1.{slug}.dkim.example.com");
    let s2_owner = format!("s2.{slug}.dkim.example.com");

    let rep_s1 = service
      .lookup(&query(&s1_owner, QType::Txt))
      .await
      .expect("lookup s1");
    assert_eq!(rep_s1.rcode, RCode::NoError);
    assert_eq!(rep_s1.answer_li.len(), 1);
    match &rep_s1.answer_li[0].rdata {
      RData::Txt(data) => assert_eq!(String::from_utf8_lossy(data), exp_s1),
      other => panic!("unexpected s1 rdata {other:?}"),
    }

    let rep_s2 = service
      .lookup(&query(&s2_owner, QType::Txt))
      .await
      .expect("lookup s2");
    assert_eq!(rep_s2.rcode, RCode::NoError);
    assert_eq!(rep_s2.answer_li.len(), 1);
    match &rep_s2.answer_li[0].rdata {
      RData::Txt(data) => assert_eq!(String::from_utf8_lossy(data), exp_s2),
      other => panic!("unexpected s2 rdata {other:?}"),
    }

    // Wrong RR type on an active dynamic owner yields NoData (NoError + SOA), not NxDomain.
    let rep_nodata = service
      .lookup(&query(&s2_owner, QType::A))
      .await
      .expect("lookup s2 A");
    assert_eq!(rep_nodata.rcode, RCode::NoError);
    assert!(rep_nodata.answer_li.is_empty());
    assert_eq!(rep_nodata.authority_li.len(), 1);
  });
}

struct CountingDynamic {
  calls: Rc<Cell<usize>>,
  nodata_owner: &'static str,
}

impl DynamicZoneSpi for CountingDynamic {
  async fn synthesize(
    &self,
    _tenant_id: TenantId,
    owner_norm: &str,
    _qtype_u16: u16,
  ) -> SynthOutcome {
    self.calls.set(self.calls.get() + 1);
    SynthOutcome {
      records: Vec::new(),
      has_other_types: owner_norm == self.nodata_owner,
    }
  }
}

#[test]
fn r2l10_05_missing_dynamic_record_calls_synthesize_once() {
  block_on(async {
    let dns = DnsPlane::new(MemKvStore::new()).expect("dns plane");
    let tenant_id = TenantId::new(3).expect("tenant");
    dns
      .create_zone(tenant_id, "example.com", false, 1)
      .await
      .expect("zone");

    let calls = Rc::new(Cell::new(0));
    let dynamic = CountingDynamic {
      calls: Rc::clone(&calls),
      nodata_owner: "onlytxt.example.com",
    };
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());

    let missing = service
      .lookup(&query("missing.example.com", QType::A))
      .await
      .expect("lookup missing");
    assert_eq!(missing.rcode, RCode::NxDomain);
    assert!(missing.answer_li.is_empty());
    assert_eq!(calls.get(), 1);

    let nodata = service
      .lookup(&query("onlytxt.example.com", QType::A))
      .await
      .expect("lookup nodata");
    assert_eq!(nodata.rcode, RCode::NoError);
    assert!(nodata.answer_li.is_empty());
    assert_eq!(nodata.authority_li.len(), 1);
    assert_eq!(calls.get(), 2);

    let missing2 = service
      .lookup(&query("missing2.example.com", QType::Txt))
      .await
      .expect("lookup missing2");
    assert_eq!(missing2.rcode, RCode::NxDomain);
    assert_eq!(calls.get(), 3);
    assert_eq!(service.cache_stats().miss_cnt, 3);

    // Repeat lookup is served from cache (0 additional synthesize calls).
    let cached = service
      .lookup(&query("missing2.example.com", QType::Txt))
      .await
      .expect("cached");
    assert_eq!(cached.rcode, RCode::NxDomain);
    assert_eq!(calls.get(), 3);
    assert_eq!(service.cache_stats().hit_cnt, 1);
  });
}
