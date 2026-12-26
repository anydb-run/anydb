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
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, CdcSource};
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelRow, RelStaticTable, RelTxn, StaticTable, TableMeta, TableSchema,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, OrgId, SchemaId, SchemaVer, TenantId};
use anydb_store::{KvRelEngine, decode_kv_key, rel_table_range};
use dns_wire::{QType, RCode, RData};
use hio_dns::{DnsQuery, DnsZoneSpi};
use hlc_clock::HlcTs;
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
      err: None,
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

#[test]
fn r3l10_03_cdc_invalidates_mail_dkim_domain_and_host_ip_cache() {
  block_on(async {
    const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
    const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
    const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;

    let kv = MemKvStore::new();
    let mail_rel = KvRelEngine::new(kv.clone());
    for schema in [&MAIL_DOMAIN_SCHEMA, &DKIM_KEY_SCHEMA, &HOST_IP_SCHEMA] {
      mail_rel.register_static_table(schema);
      mail_rel.register_table(schema_to_table_meta(schema));
    }

    let t2 = TenantId::new(2).expect("tenant 2");
    let t3 = TenantId::new(3).expect("tenant 3");
    let domain_id = 88_u64;
    let keyring = DkimKeyring::with_key(1, [0x77_u8; 32]);

    let rsa_v1 = mail_auth_core::RsaKeyPair::generate().expect("rsa v1");
    let rsa_v2 = mail_auth_core::RsaKeyPair::generate().expect("rsa v2");
    let exp_v1 = rsa_v1.dkim_txt_value().expect("txt v1");
    let exp_v2 = rsa_v2.dkim_txt_value().expect("txt v2");
    assert_ne!(exp_v1, exp_v2);

    let aad_v1 = mail_auth_core::dkim_aad(t2.get(), domain_id, 0, 1, 1);
    let sec_v1 =
      mail_auth_core::seal_dkim_secret(&keyring, 1, &aad_v1, &rsa_v1.to_pq_bytes().expect("pq v1"))
        .expect("seal v1");
    let aad_v2 = mail_auth_core::dkim_aad(t2.get(), domain_id, 0, 2, 1);
    let sec_v2 =
      mail_auth_core::seal_dkim_secret(&keyring, 1, &aad_v2, &rsa_v2.to_pq_bytes().expect("pq v2"))
        .expect("seal v2");

    let mut txn = mail_rel
      .begin(
        t2,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin t2");
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
        domain_id,
        tenant_id: t2.get(),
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
        tenant_id: t2.get(),
        alg: 1,
        generation: 1,
        state: 2,
        enc_key_ver: 1,
        enc_secret: sec_v1,
        promoted_ms: 10,
        retire_until_ms: 0,
      },
    )
    .await
    .expect("put dkim v1");
    txn.commit().await.expect("commit t2");

    let mut host_txn = mail_rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostIpRow::TABLE,
      )
      .await
      .expect("begin root");
    TestHostIpRow::put(
      &mut host_txn,
      &TestHostIpRow {
        host_id: 1,
        tenant_id: TenantId::ROOT.get(),
        host_name: "mx1".to_owned(),
        role_mask: 1,
        ipv4_raw: vec![198, 51, 100, 10],
        v6_prefix: None,
        v6_ptr_delegated: false,
        weight: 10,
        reported_ms: 5,
      },
    )
    .await
    .expect("put host v1");
    host_txn.commit().await.expect("commit host v1");

    let dns = DnsPlane::new(kv.clone()).expect("dns plane");
    dns
      .create_zone(t2, "example.com", false, 6)
      .await
      .expect("zone t2");
    dns
      .create_zone(t3, "other.example", false, 7)
      .await
      .expect("zone t3");
    let dynamic = MailDynamic::new(mail_rel.clone(), "base.example")
      .expect("dynamic")
      .with_dkim_keyring(keyring);
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());

    let mut cursor = kv
      .poll_cdc(CdcCursor::ZERO, 256, None)
      .await
      .expect("drain init")
      .next_cursor;

    let slug = anydb_dns_core::cname_slug(domain_id);
    let s1_owner = format!("s1.{slug}.dkim.example.com");
    let first_dkim = service
      .lookup(&query(&s1_owner, QType::Txt))
      .await
      .expect("s1 v1");
    assert!(
      matches!(&first_dkim.answer_li[0].rdata, RData::Txt(d) if String::from_utf8_lossy(d) == exp_v1)
    );
    let first_spf_t2 = service
      .lookup(&query("_spf.example.com", QType::Txt))
      .await
      .expect("spf t2 v1");
    assert!(
      matches!(&first_spf_t2.answer_li[0].rdata, RData::Txt(d) if String::from_utf8_lossy(d).contains("ip4:198.51.100.10"))
    );
    let first_spf_t3 = service
      .lookup(&query("_spf.other.example", QType::Txt))
      .await
      .expect("spf t3 v1");
    assert!(
      matches!(&first_spf_t3.answer_li[0].rdata, RData::Txt(d) if String::from_utf8_lossy(d).contains("ip4:198.51.100.10"))
    );

    // Warm caches so hit count climbs on repeat lookups.
    let _ = service
      .lookup(&query(&s1_owner, QType::Txt))
      .await
      .expect("cached s1");
    let _ = service
      .lookup(&query("_spf.other.example", QType::Txt))
      .await
      .expect("cached t3");
    let hits_before_dkim = service.cache_stats().hit_cnt;
    assert_eq!(hits_before_dkim, 2);

    // Rotate DKIM key (MAIL_DKIM_KEY) and verify tenant-scoped CDC invalidation.
    let mut rot_txn = mail_rel
      .begin(
        t2,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestDkimKeyRow::TABLE,
      )
      .await
      .expect("begin rot");
    TestDkimKeyRow::put(
      &mut rot_txn,
      &TestDkimKeyRow {
        domain_id,
        slot: 0,
        tenant_id: t2.get(),
        alg: 1,
        generation: 2,
        state: 2,
        enc_key_ver: 1,
        enc_secret: sec_v2,
        promoted_ms: 20,
        retire_until_ms: 0,
      },
    )
    .await
    .expect("put dkim v2");
    rot_txn.commit().await.expect("commit rot");

    let page_dkim = kv.poll_cdc(cursor, 64, None).await.expect("poll dkim cdc");
    cursor = page_dkim.next_cursor;
    let mut dkim_applied = 0usize;
    for ev in &page_dkim.event_li {
      if decode_kv_key(&ev.key)
        .ok()
        .flatten()
        .is_some_and(|k| k.table() == sys_table_id::MAIL_DKIM_KEY)
      {
        assert!(
          service.apply_cdc_event(ev),
          "MAIL_DKIM_KEY event must invalidate cache"
        );
        dkim_applied += 1;
      }
    }
    assert!(dkim_applied >= 1);

    let rotated = service
      .lookup(&query(&s1_owner, QType::Txt))
      .await
      .expect("s1 v2");
    assert!(
      matches!(&rotated.answer_li[0].rdata, RData::Txt(d) if String::from_utf8_lossy(d) == exp_v2)
    );

    // Unrelated tenant t3 stays cached after t2 DKIM update.
    let _ = service
      .lookup(&query("_spf.other.example", QType::Txt))
      .await
      .expect("t3 still cached");
    assert_eq!(service.cache_stats().hit_cnt, hits_before_dkim + 1);

    // Update MAIL_DOMAIN and verify CDC event invalidates t2 cache.
    let mut dom_txn = mail_rel
      .begin(
        t2,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin dom");
    TestMailDomainRow::put(
      &mut dom_txn,
      &TestMailDomainRow {
        domain_id,
        tenant_id: t2.get(),
        domain_norm: "example.com".to_owned(),
        cname_base_id: 0,
        verify_token: vec![2_u8; 16],
        ipv4_pool_id: 1,
        preferred_host_id: None,
        user_send_enabled: true,
        user_recv_enabled: true,
        daily_send_quota: 2000,
        created_ms: 2,
        updated_ms: 30,
      },
    )
    .await
    .expect("put domain v2");
    dom_txn.commit().await.expect("commit dom v2");

    let page_dom = kv.poll_cdc(cursor, 64, None).await.expect("poll dom cdc");
    cursor = page_dom.next_cursor;
    assert!(
      page_dom
        .event_li
        .iter()
        .filter(|ev| {
          decode_kv_key(&ev.key)
            .ok()
            .flatten()
            .is_some_and(|k| k.table() == sys_table_id::MAIL_DOMAIN)
        })
        .any(|ev| service.apply_cdc_event(ev)),
      "MAIL_DOMAIN event must invalidate cache"
    );

    // Update MAIL_HOST_IP under ROOT and verify global cache invalidation refreshes both t2 and t3.
    let mut hip_txn = mail_rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostIpRow::TABLE,
      )
      .await
      .expect("begin hip v2");
    TestHostIpRow::put(
      &mut hip_txn,
      &TestHostIpRow {
        host_id: 1,
        tenant_id: TenantId::ROOT.get(),
        host_name: "mx1".to_owned(),
        role_mask: 1,
        ipv4_raw: vec![203, 0, 113, 99],
        v6_prefix: None,
        v6_ptr_delegated: false,
        weight: 10,
        reported_ms: 40,
      },
    )
    .await
    .expect("put hip v2");
    hip_txn.commit().await.expect("commit hip v2");

    let page_hip = kv.poll_cdc(cursor, 64, None).await.expect("poll hip cdc");
    assert!(
      page_hip
        .event_li
        .iter()
        .filter(|ev| {
          decode_kv_key(&ev.key)
            .ok()
            .flatten()
            .is_some_and(|k| k.table() == sys_table_id::MAIL_HOST_IP)
        })
        .any(|ev| service.apply_cdc_event(ev)),
      "MAIL_HOST_IP event must globally invalidate cache"
    );

    let spf_t2_v2 = service
      .lookup(&query("_spf.example.com", QType::Txt))
      .await
      .expect("spf t2 v2");
    assert!(
      matches!(&spf_t2_v2.answer_li[0].rdata, RData::Txt(d) if String::from_utf8_lossy(d).contains("ip4:203.0.113.99"))
    );
    let spf_t3_v2 = service
      .lookup(&query("_spf.other.example", QType::Txt))
      .await
      .expect("spf t3 v2");
    assert!(
      matches!(&spf_t3_v2.answer_li[0].rdata, RData::Txt(d) if String::from_utf8_lossy(d).contains("ip4:203.0.113.99"))
    );

    // Unrelated table event must return false.
    let (mut unrelated_key, _) =
      rel_table_range(true, &t2.get().to_be_bytes(), sys_table_id::MAIL_ACCOUNT)
        .expect("unrelated range");
    unrelated_key.push(b'r');
    unrelated_key.extend_from_slice(b"acct1");
    let unrelated_ev = CdcEvent {
      commit_ts: HlcTs::new(50, 0),
      seq: 0,
      txn_source: 0,
      op: CdcOp::Put,
      key: unrelated_key,
      val: None,
    };
    assert!(!service.apply_cdc_event(&unrelated_ev));
  });
}
