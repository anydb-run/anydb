//! Integration tests for the authoritative DNS pipeline, cache invalidation
//! and dynamic synthesis.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::net::SocketAddr;

use anydb_spi_tenant::sys_table_id;
use anydb_dns_core::{DnsPlane, RecordReq, encode_name_wire};
use anydb_dns_server::{
  AuthorityService, DnsServerConfig, MailDynamic, NoDynamic, parse_dns_config, soa_rdata,
};
use anydb_mail_core::{HostIpRecord, MailPlane};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::CdcEvent;
use anydb_spi_type::TenantId;
use anydb_sys_table::tenant_row_key;
use dns_wire::{QType, RCode, RData};
use hio_dns::{DnsQuery, DnsZoneSpi};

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
    let key = tenant_row_key(tenant_id, sys_table_id::DNS_RECORD, b"row");
    let event = CdcEvent {
      commit_ts: hlc_clock::HlcTs::new(5, 0),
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
  block_on(async {
    let mail = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("mail plane");
    let tenant_id = tenant(2);
    let pool = mail
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = mail
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 2)
      .await
      .expect("domain");
    mail
      .verify_domain(tenant_id, domain.domain_id, 3)
      .await
      .expect("verify");
    let key = mail
      .dkim_rotate_immediate(tenant_id, domain.domain_id, 4)
      .await
      .expect("dkim");
    assert_eq!(key.slot, 0);
    let host = HostIpRecord {
      host_id: 9,
      host_name: "edge1".to_owned(),
      role_mask: 1,
      ipv4_li: vec![[203, 0, 113, 10]],
      v6_prefix: Some([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]),
      v6_ptr_delegated: true,
      weight: 10,
      reported_ms: 5,
    };
    mail
      .report_host_ip(TenantId::ROOT, &host)
      .await
      .expect("host ip");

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
    let dynamic = MailDynamic::new(mail, "base.example");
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

    let slug = anydb_dns_core::cname_slug(domain.domain_id);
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
