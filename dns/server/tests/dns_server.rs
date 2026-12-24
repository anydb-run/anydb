//! Integration tests for the authoritative DNS pipeline, cache invalidation
//! and dynamic synthesis.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::{borrow::Cow, net::SocketAddr};

use anydb_dns_core::{DNS_SCHEMA_LI, DnsPlane, RecordReq, encode_name_wire};
use anydb_dns_server::{
  AuthorityService, DnsServerConfig, DnsServerModule, MailDynamic, NoDynamic, parse_dns_config,
  soa_rdata,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::CdcEvent;
use anydb_spi_proto::ServerModule;
use anydb_spi_rel::{
  ColumnMeta, Handle, IndexMeta, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey, StaticTable,
  TableMeta, TableSchema,
};
use anydb_spi_tenant::sys_table_id;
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

fn test_encrypt_dkim_rsa_secret(
  tenant_id: u64,
  domain_id: u64,
  slot: u8,
  generation: u32,
  enc_key_ver: u8,
  plain: &[u8],
) -> Vec<u8> {
  let mut aad = Vec::with_capacity(22);
  aad.extend_from_slice(&tenant_id.to_be_bytes());
  aad.extend_from_slice(&domain_id.to_be_bytes());
  aad.push(slot);
  aad.extend_from_slice(&generation.to_be_bytes());
  aad.push(enc_key_ver);

  let mut seed_input = b"anydb/mail/dkim/seed/v1".to_vec();
  seed_input.extend_from_slice(&aad);
  let key_seed = ihash::hash256(&seed_input);
  let nonce = [9u8; 12];

  let mut cipher = plain.to_vec();
  let mut counter = 0u64;
  let mut offset = 0usize;
  while offset < cipher.len() {
    let mut stream_in = b"anydb/mail/dkim/stream/v1".to_vec();
    stream_in.extend_from_slice(&key_seed);
    stream_in.extend_from_slice(&nonce);
    stream_in.extend_from_slice(&aad);
    stream_in.extend_from_slice(&counter.to_be_bytes());
    let block = ihash::hash256(&stream_in);
    let take = (cipher.len() - offset).min(block.len());
    for (dst, src) in cipher[offset..offset + take]
      .iter_mut()
      .zip(block[..take].iter())
    {
      *dst ^= *src;
    }
    offset += take;
    counter += 1;
  }

  let mut auth_in = b"anydb/mail/dkim/auth/v1".to_vec();
  auth_in.extend_from_slice(&key_seed);
  auth_in.extend_from_slice(&nonce);
  auth_in.extend_from_slice(&aad);
  auth_in.extend_from_slice(&cipher);
  let digest = ihash::hash256(&auth_in);

  let mut out = Vec::with_capacity(nonce.len() + cipher.len() + 16);
  out.extend_from_slice(&nonce);
  out.extend_from_slice(&cipher);
  out.extend_from_slice(&digest[..16]);
  out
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

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("tenant")
}

fn query<'a>(name: &'a str, qtype: QType) -> DnsQuery<'a> {
  DnsQuery {
    name_norm: name,
    qname_raw: name,
    qtype,
    client: SocketAddr::from(([127, 0, 0, 1], 53000)),
    is_tcp: false,
  }
}

fn txt_rdata(text: &str) -> Vec<u8> {
  let mut out = Vec::new();
  dns_wire::encode_txt(text.as_bytes(), &mut out).expect("txt");
  out
}

#[test]
fn explicit_records_wildcard_cname_and_negative_soa() {
  block_on(async {
    let cfg = parse_dns_config("listen_port: 5353\nsoa_minimum: 120\ncache_max_byte: 65536\n")
      .expect("cfg");
    assert_eq!(cfg.listen_port, 5353);
    assert_eq!(cfg.soa.minimum, 120);
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let tenant_id = tenant(2);
    let zone = plane
      .create_zone(tenant_id, "example.com", false, 1)
      .await
      .expect("zone");
    fn rec<'a>(
      tenant_id: TenantId,
      zone_id: u64,
      owner: &'a str,
      rtype: u16,
      rdata: &'a [u8],
      now_ms: u64,
    ) -> RecordReq<'a> {
      RecordReq {
        tenant_id,
        zone_id,
        owner_name: owner,
        rtype,
        ttl: 60,
        rdata_wire: rdata,
        now_ms,
      }
    }
    let rdata: [Vec<u8>; 8] = [
      vec![198, 51, 100, 7],
      [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9].to_vec(),
      txt_rdata(&"a".repeat(400)),
      {
        let mut out = vec![0, 10];
        out.extend(encode_name_wire("mx1.example.com").expect("name"));
        out
      },
      encode_name_wire("ns1.example.com").expect("name"),
      soa_rdata(&anydb_dns_server::SoaConfig {
        mname: "ns1.example.com".to_owned(),
        rname: "hostmaster.example.com".to_owned(),
        serial: 7,
        refresh: 3600,
        retry: 600,
        expire: 86_400,
        minimum: 120,
      })
      .expect("soa"),
      vec![198, 51, 100, 8],
      encode_name_wire("www.example.net").expect("cname"),
    ];
    let owner_li = [
      "www.example.com",
      "www.example.com",
      "txt.example.com",
      "mail.example.com",
      "example.com",
      "example.com",
      "www.example.net",
      "alias.example.com",
    ];
    let type_li = [1, 28, 16, 15, 2, 6, 1, 5];
    for index in 0..owner_li.len() {
      if index == 6 {
        continue;
      }
      plane
        .put_record(&rec(
          tenant_id,
          zone.zone_id,
          owner_li[index],
          type_li[index],
          &rdata[index],
          10 + index as u64,
        ))
        .await
        .expect("record");
    }
    let target_zone = plane
      .create_zone(tenant(3), "example.net", false, 19)
      .await
      .expect("target zone");
    plane
      .put_record(&rec(
        tenant(3),
        target_zone.zone_id,
        "www.example.net",
        1,
        &rdata[6],
        20,
      ))
      .await
      .expect("target record");
    plane
      .put_record(&rec(
        tenant_id,
        zone.zone_id,
        "*.wild.example.com",
        1,
        &rdata[0],
        21,
      ))
      .await
      .expect("wildcard");

    let service = AuthorityService::new(plane, NoDynamic, cfg);
    let a = service
      .lookup(&query("www.example.com", QType::A))
      .await
      .expect("a");
    assert_eq!(a.rcode, RCode::NoError);
    assert!(a.authoritative);
    assert_eq!(a.answer_li.len(), 1);
    assert_eq!(a.answer_li[0].rdata, RData::A([198, 51, 100, 7]));

    let aaaa = service
      .lookup(&query("www.example.com", QType::Aaaa))
      .await
      .expect("aaaa");
    assert!(matches!(aaaa.answer_li[0].rdata, RData::Aaaa(_)));

    let txt = service
      .lookup(&query("txt.example.com", QType::Txt))
      .await
      .expect("txt");
    match &txt.answer_li[0].rdata {
      RData::Txt(data) => assert_eq!(data.len(), 400),
      other => panic!("unexpected txt {other:?}"),
    }

    let mx = service
      .lookup(&query("mail.example.com", QType::Mx))
      .await
      .expect("mx");
    assert!(
      matches!(&mx.answer_li[0].rdata, RData::Mx { pref: 10, exchange } if exchange == "mx1.example.com")
    );

    let ns = service
      .lookup(&query("example.com", QType::Ns))
      .await
      .expect("ns");
    assert_eq!(
      ns.answer_li[0].rdata,
      RData::Ns("ns1.example.com".to_owned())
    );

    let soa = service
      .lookup(&query("example.com", QType::Soa))
      .await
      .expect("soa");
    assert!(matches!(
      &soa.answer_li[0].rdata,
      RData::Soa { serial: 7, .. }
    ));

    let wildcard = service
      .lookup(&query("foo.wild.example.com", QType::A))
      .await
      .expect("wildcard");
    assert_eq!(wildcard.answer_li[0].name, "foo.wild.example.com");
    assert_eq!(wildcard.answer_li[0].rdata, RData::A([198, 51, 100, 7]));

    let alias = service
      .lookup(&query("alias.example.com", QType::A))
      .await
      .expect("alias");
    assert_eq!(alias.answer_li.len(), 2);
    assert!(matches!(&alias.answer_li[0].rdata, RData::Cname(name) if name == "www.example.net"));
    assert_eq!(alias.answer_li[1].rdata, RData::A([198, 51, 100, 8]));

    let missing = service
      .lookup(&query("missing.example.com", QType::A))
      .await
      .expect("missing");
    assert_eq!(missing.rcode, RCode::NxDomain);
    assert!(missing.authoritative);
    assert_eq!(missing.authority_li.len(), 1);
    assert!(matches!(
      &missing.authority_li[0].rdata,
      RData::Soa { minimum: 120, .. }
    ));
    let outside = service
      .lookup(&query("example.org", QType::A))
      .await
      .expect("outside");
    assert_eq!(outside.rcode, RCode::Refused);
    assert!(!outside.authoritative);
  });
}

#[test]
fn cache_hits_and_cdc_precise_invalidation() {
  block_on(async {
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let tenant_id = tenant(2);
    let zone = plane
      .create_zone(tenant_id, "cache.example", false, 1)
      .await
      .expect("zone");
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id,
        zone_id: zone.zone_id,
        owner_name: "www.cache.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 1],
        now_ms: 2,
      })
      .await
      .expect("record 1");
    let first = service
      .lookup(&query("www.cache.example", QType::A))
      .await
      .expect("first");
    assert_eq!(first.answer_li[0].rdata, RData::A([198, 51, 100, 1]));
    assert_eq!(service.cache_stats().miss_cnt, 1);
    let negative = service
      .lookup(&query("www.cache.example", QType::Txt))
      .await
      .expect("negative");
    assert_eq!(negative.rcode, RCode::NxDomain);
    assert_eq!(service.cache_stats().miss_cnt, 2);

    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id,
        zone_id: zone.zone_id,
        owner_name: "www.cache.example",
        rtype: 16,
        ttl: 300,
        rdata_wire: &txt_rdata("after-invalidate"),
        now_ms: 3,
      })
      .await
      .expect("record 2");
    let cached = service
      .lookup(&query("www.cache.example", QType::Txt))
      .await
      .expect("cached negative");
    assert_eq!(cached.rcode, RCode::NxDomain);
    assert_eq!(service.cache_stats().hit_cnt, 1);

    service.invalidate_owner(zone.zone_id, "www.cache.example");
    let refreshed = service
      .lookup(&query("www.cache.example", QType::Txt))
      .await
      .expect("refreshed");
    assert!(
      matches!(&refreshed.answer_li[0].rdata, RData::Txt(data) if data == b"after-invalidate")
    );

    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id,
        zone_id: zone.zone_id,
        owner_name: "other.cache.example",
        rtype: 16,
        ttl: 300,
        rdata_wire: &txt_rdata("after-cdc"),
        now_ms: 4,
      })
      .await
      .expect("record 3");
    let key = service
      .dns_plane()
      .rel()
      .table_handle(sys_table_id::DNS_RECORD)
      .expect("table handle")
      .row_key(
        &ShardKey::from_u64(tenant_id.get()),
        &Handle::new(b"row".to_vec()),
      )
      .expect("row_key")
      .into_vec();
    let event = CdcEvent {
      commit_ts: hlc_clock::HlcTs::new(5, 0),
      seq: 1,
      txn_source: 0,
      op: anydb_spi_kv::CdcOp::Put,
      key,
      val: None,
    };
    assert!(service.apply_cdc_event(&event));
    assert_eq!(service.cache_stats().miss_cnt, 3);
    let after_cdc = service
      .lookup(&query("other.cache.example", QType::Txt))
      .await
      .expect("after cdc");
    assert!(matches!(&after_cdc.answer_li[0].rdata, RData::Txt(data) if data == b"after-cdc"));

    let mut cfg = DnsServerConfig::default();
    cfg.soa.minimum = 42;
    service.reload_config(cfg).expect("reload");
    assert_eq!(service.cfg().soa.minimum, 42);
    assert!(
      service
        .reload_config(DnsServerConfig {
          max_udp_payload: 64,
          ..DnsServerConfig::default()
        })
        .is_err()
    );
  });
}

#[test]
fn dynamic_spf_mx_dkim_and_fcrdns() {
  assert_eq!(DnsServerModule.static_schema_li().len(), DNS_SCHEMA_LI.len());
  block_on(async {
    const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
    const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
    const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;

    let mail_rel = KvRelEngine::new(MemKvStore::new());
    for schema in [&MAIL_DOMAIN_SCHEMA, &DKIM_KEY_SCHEMA, &HOST_IP_SCHEMA] {
      mail_rel.register_static_table(schema);
      mail_rel.register_table(schema_to_table_meta(schema));
    }

    let tenant_id = tenant(2);
    let domain_id = 77u64;
    let rsa = mail_auth_core::RsaKeyPair::generate().expect("rsa");
    let pq = rsa.to_pq_bytes().expect("pq");
    let enc_secret = test_encrypt_dkim_rsa_secret(tenant_id.get(), domain_id, 0, 1, 1, &pq);

    let mut txn = mail_rel
      .begin(
        tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin domain");
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
        domain_id,
        tenant_id: tenant_id.get(),
        domain_norm: "example.com".to_owned(),
        cname_base_id: 0,
        verify_token: vec![1u8; 16],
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
        enc_secret,
        promoted_ms: 4,
        retire_until_ms: 0,
      },
    )
    .await
    .expect("put dkim");
    txn.commit().await.expect("commit domain");

    let mut htxn = mail_rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostIpRow::TABLE,
      )
      .await
      .expect("begin host");
    TestHostIpRow::put(
      &mut htxn,
      &TestHostIpRow {
        host_id: 9,
        tenant_id: TenantId::ROOT.get(),
        host_name: "edge1".to_owned(),
        role_mask: 1,
        ipv4_raw: vec![203, 0, 113, 10],
        v6_prefix: Some(vec![0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]),
        v6_ptr_delegated: true,
        weight: 10,
        reported_ms: 5,
      },
    )
    .await
    .expect("put host");
    htxn.commit().await.expect("commit host");

    let dns = DnsPlane::new(MemKvStore::new()).expect("dns plane");
    let zone = dns
      .create_zone(tenant_id, "example.com", false, 6)
      .await
      .expect("zone");
    let base_zone = dns
      .create_zone(tenant_id, "base.example", false, 7)
      .await
      .expect("base zone");
    assert_ne!(zone.zone_id, base_zone.zone_id);
    dns
      .create_zone(TenantId::ROOT, "ip6.arpa", true, 8)
      .await
      .expect("system zone");
    let dynamic = MailDynamic::new(mail_rel, "base.example").expect("dynamic");
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());

    let spf = service
      .lookup(&query("_spf.example.com", QType::Txt))
      .await
      .expect("spf");
    match &spf.answer_li[0].rdata {
      RData::Txt(data) => assert!(String::from_utf8_lossy(data).contains("ip4:203.0.113.10")),
      other => panic!("unexpected spf {other:?}"),
    }

    let mx = service
      .lookup(&query("mx.example.com", QType::Mx))
      .await
      .expect("mx");
    assert!(
      matches!(&mx.answer_li[0].rdata, RData::Mx { pref: 10, exchange } if exchange == "edge1.example.com")
    );

    let slug = anydb_dns_core::cname_slug(domain_id);
    let dkim_owner = format!("s1.{slug}.dkim.example.com");
    let dkim = service
      .lookup(&query(&dkim_owner, QType::Txt))
      .await
      .expect("dkim");
    match &dkim.answer_li[0].rdata {
      RData::Txt(data) => assert!(String::from_utf8_lossy(data).starts_with("v=DKIM1;k=rsa;p=")),
      other => panic!("unexpected dkim {other:?}"),
    }

    let prefix = v6pool::Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]);
    let addr = prefix.compose(0x1122_3344_5566_7788);
    let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
    let arpa = v6pool::encode_ip6_arpa(addr, &mut buf).to_owned();
    let arpa_norm = dns_wire::normalize_name(&arpa).expect("arpa");
    let ptr = service
      .lookup(&query(&arpa_norm, QType::Ptr))
      .await
      .expect("ptr");
    assert_eq!(ptr.rcode, RCode::NoError);
    let fqdn = match &ptr.answer_li[0].rdata {
      RData::Ptr(name) => name.clone(),
      other => panic!("unexpected ptr {other:?}"),
    };
    let fqdn_norm = dns_wire::normalize_name(&fqdn).expect("fqdn");
    let aaaa = service
      .lookup(&query(&fqdn_norm, QType::Aaaa))
      .await
      .expect("fcrdns aaaa");
    assert_eq!(aaaa.answer_li[0].rdata, RData::Aaaa(addr.octets()));
  });
}
