//! Regression tests for GV6_35 (ancestor wildcard deps), GV8_37 (monotonic TTL),
//! and FD2_26 (u32 DKIM enc_key_ver > 255).

use core::{
  future::Future,
  hint::spin_loop,
  net::SocketAddr,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use anydb_dns_core::{
  DKIM_ALG_ED25519, DkimOpenReq, DnsPlane, RecordReq, decrypt_dkim_txt_value, seal_dkim_secret,
};
use anydb_dns_server::{AuthorityService, DnsServerConfig, NoDynamic};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{CdcCursor, CdcSource};
use anydb_spi_type::TenantId;
use dns_wire::{QType, RCode, RData};
use hio_dns::{DnsQuery, DnsZoneSpi};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;
use mail_auth_core::{DkimKeyring, dkim_aad, ed25519_from_seed};

fn block_on<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(fut)
}

fn block_on_no_exec<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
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

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("tenant")
}

#[test]
fn gv6_35_nxdomain_and_broad_wildcard_cache_invalidate_on_intermediate_wildcard_cdc() {
  block_on(async {
    let kv = MemKvStore::new();
    let plane = DnsPlane::new(kv.clone()).expect("plane");
    let tid = tenant(7);
    let zone = plane
      .create_zone(tid, "example.com", false, 1)
      .await
      .expect("zone");
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let mut cursor = kv
      .poll_cdc(CdcCursor::ZERO, 256, None)
      .await
      .expect("cdc")
      .next_cursor;

    // 1. Neither a.b.example.com nor *.b.example.com nor *.example.com exists -> NxDomain cached.
    let miss_rep = service
      .lookup(&query("a.b.example.com", QType::A))
      .await
      .expect("nxdomain lookup");
    assert_eq!(miss_rep.rcode, RCode::NxDomain);
    assert_eq!(service.cache_stats().miss_cnt, 1);

    let cached_miss = service
      .lookup(&query("a.b.example.com", QType::A))
      .await
      .expect("cached nxdomain");
    assert_eq!(cached_miss.rcode, RCode::NxDomain);
    assert_eq!(service.cache_stats().hit_cnt, 1);

    // Add *.b.example.com and feed its CDC event -> cached NxDomain must be evicted immediately.
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "*.b.example.com",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[203, 0, 113, 10],
        now_ms: 10,
      })
      .await
      .expect("put *.b.example.com");
    let page1 = kv.poll_cdc(cursor, 64, None).await.expect("poll cdc 1");
    cursor = page1.next_cursor;
    assert!(
      page1.event_li.iter().any(|ev| service.apply_cdc_event(ev)),
      "*.b.example.com CDC event must invalidate cached NxDomain"
    );
    let fresh_wild = service
      .lookup(&query("a.b.example.com", QType::A))
      .await
      .expect("fresh wildcard");
    assert_eq!(fresh_wild.rcode, RCode::NoError);
    assert_eq!(fresh_wild.answer_li[0].rdata, RData::A([203, 0, 113, 10]));
    assert_eq!(service.cache_stats().miss_cnt, 2);

    // 2. Broad wildcard *.example.com exists while *.c.example.com does not yet exist.
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "*.example.com",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 1],
        now_ms: 20,
      })
      .await
      .expect("put *.example.com");
    let page2 = kv.poll_cdc(cursor, 64, None).await.expect("poll cdc 2");
    cursor = page2.next_cursor;
    for ev in &page2.event_li {
      service.apply_cdc_event(ev);
    }

    let broad_hit = service
      .lookup(&query("x.c.example.com", QType::A))
      .await
      .expect("broad wildcard");
    assert_eq!(broad_hit.answer_li[0].rdata, RData::A([198, 51, 100, 1]));

    // Now add more specific *.c.example.com -> intermediate wildcard dep must evict broad hit.
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "*.c.example.com",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[203, 0, 113, 20],
        now_ms: 30,
      })
      .await
      .expect("put *.c.example.com");
    let page3 = kv.poll_cdc(cursor, 64, None).await.expect("poll cdc 3");
    assert!(
      page3.event_li.iter().any(|ev| service.apply_cdc_event(ev)),
      "*.c.example.com CDC event must invalidate broader *.example.com hit"
    );
    let specific_hit = service
      .lookup(&query("x.c.example.com", QType::A))
      .await
      .expect("specific wildcard");
    assert_eq!(specific_hit.rcode, RCode::NoError);
    assert_eq!(specific_hit.answer_li[0].rdata, RData::A([203, 0, 113, 20]));
  });
}

#[test]
fn gv8_37_authority_cache_ttl_uses_monotonic_clock() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let kv = MemKvStore::new();
    let plane = DnsPlane::new(kv).expect("plane");
    let tid = tenant(9);
    let zone = plane
      .create_zone(tid, "ttl.example", false, 1)
      .await
      .expect("zone");
    plane
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "a.ttl.example",
        rtype: 1,
        ttl: 5,
        rdata_wire: &[192, 0, 2, 1],
        now_ms: 1,
      })
      .await
      .expect("put v1");

    let mut cfg = DnsServerConfig::default();
    cfg.soa.minimum = 4;
    let service = AuthorityService::new(plane, NoDynamic, cfg);

    let r1 = service
      .lookup(&query("a.ttl.example", QType::A))
      .await
      .expect("miss 1");
    assert_eq!(r1.answer_li[0].rdata, RData::A([192, 0, 2, 1]));
    assert_eq!(service.cache_stats().miss_cnt, 1);

    // Update KV behind the cache, advance monotonic clock by 4s (< 5s TTL): must still hit.
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "a.ttl.example",
        rtype: 1,
        ttl: 5,
        rdata_wire: &[192, 0, 2, 2],
        now_ms: 2,
      })
      .await
      .expect("put v2");
    driver.advance_clock(Duration::from_secs(4));
    let r2 = service
      .lookup(&query("a.ttl.example", QType::A))
      .await
      .expect("hit within ttl");
    assert_eq!(r2.answer_li.len(), 1);
    assert_eq!(service.cache_stats().hit_cnt, 1);

    // Advance monotonic clock past 5s TTL (+2s = 6s total): cached entry must expire.
    driver.advance_clock(Duration::from_secs(2));
    let r3 = service
      .lookup(&query("a.ttl.example", QType::A))
      .await
      .expect("miss after ttl");
    assert_eq!(service.cache_stats().miss_cnt, 2);
    assert_eq!(r3.answer_li.len(), 2);
  }));
}

#[test]
fn fd2_26_dkim_open_req_supports_u32_enc_key_ver_above_u8_max() {
  let ver = 300_u32;
  let secret_key = [0x5A_u8; 32];
  let keyring = DkimKeyring::with_key(ver, secret_key);
  let seed = [0x33_u8; 32];
  let aad = dkim_aad(7, 42, 0, 1, ver);
  let sealed = seal_dkim_secret(&keyring, 7, 0, ver, &aad, &seed).expect("seal");
  let txt = decrypt_dkim_txt_value(
    &keyring,
    &DkimOpenReq {
      tenant_id: 7,
      domain_id: 42,
      slot: 0,
      alg: DKIM_ALG_ED25519,
      generation: 1,
      enc_key_ver: ver,
      enc_secret: &sealed,
    },
  )
  .expect("decrypt u32 enc_key_ver");
  let expected = ed25519_from_seed(&seed).dkim_txt_value();
  assert_eq!(txt, expected);
}

#[test]
fn gv9_05_non_executor_lookup_skips_cache_without_foreign_clock() {
  let kv = MemKvStore::new();
  let plane = DnsPlane::new(kv).expect("plane");
  let tid = tenant(17);
  let service = block_on_no_exec(async {
    let zone = plane
      .create_zone(tid, "noexec.example", false, 1)
      .await
      .expect("zone");
    plane
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "a.noexec.example",
        rtype: 1,
        ttl: 60,
        rdata_wire: &[192, 0, 2, 17],
        now_ms: 1,
      })
      .await
      .expect("put record");
    AuthorityService::new(plane, NoDynamic, DnsServerConfig::default())
  });

  // Outside an hio_exec context, lookup skips cache without inserting a foreign-epoch expiry.
  let r1 = block_on_no_exec(service.lookup(&query("a.noexec.example", QType::A)))
    .expect("no-exec lookup 1");
  assert_eq!(r1.answer_li[0].rdata, RData::A([192, 0, 2, 17]));
  assert_eq!(service.cache_stats().hit_cnt, 0);
  assert_eq!(service.cache_stats().miss_cnt, 0);

  let r2 = block_on_no_exec(service.lookup(&query("a.noexec.example", QType::A)))
    .expect("no-exec lookup 2");
  assert_eq!(r2.answer_li[0].rdata, RData::A([192, 0, 2, 17]));
  assert_eq!(service.cache_stats().hit_cnt, 0);
  assert_eq!(service.cache_stats().miss_cnt, 0);

  // Inside hio_exec, caching uses the single monotonic executor clock cleanly.
  let r3 = block_on(service.lookup(&query("a.noexec.example", QType::A))).expect("exec miss");
  assert_eq!(r3.answer_li[0].rdata, RData::A([192, 0, 2, 17]));
  assert_eq!(service.cache_stats().miss_cnt, 1);
  let r4 = block_on(service.lookup(&query("a.noexec.example", QType::A))).expect("exec hit");
  assert_eq!(r4.answer_li[0].rdata, RData::A([192, 0, 2, 17]));
  assert_eq!(service.cache_stats().hit_cnt, 1);
}
