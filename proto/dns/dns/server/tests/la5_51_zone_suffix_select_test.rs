//! LA5_51 regression tests: a newly created child zone must invalidate cached
//! parent-zone selections, cached replies and CNAME target selections.

use core::future::Future;
use std::{net::SocketAddr, rc::Rc, thread::sleep, time::Duration};

use anydb_dns_core::{DnsPlane, RecordReq, encode_name_wire};
use anydb_dns_server::{AuthorityService, DnsServerConfig, NoDynamic};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{CdcCursor, CdcSource};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::TenantId;
use anydb_store::decode_kv_key;
use dns_wire::{QType, RData};
use hio_dns::{DnsQuery, DnsZoneReply, DnsZoneSpi};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

fn block_on<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(fut)
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("tenant")
}

fn query<'a>(name: &'a str, qtype: QType) -> DnsQuery<'a> {
  DnsQuery {
    name_norm: name,
    qname_raw: name,
    qtype,
    client: SocketAddr::from(([127, 0, 0, 1], 53001)),
    is_tcp: false,
  }
}

/// Drains every committed CDC event from `cursor`, applies it to `service`, and
/// returns the number of consumed zone and record events.
async fn drain_cdc(
  store: &MemKvStore,
  service: &AuthorityService<MemKvStore, NoDynamic>,
  cursor: &mut CdcCursor,
) -> (usize, usize) {
  let mut zone_cnt = 0usize;
  let mut record_cnt = 0usize;
  loop {
    let page = store.poll_cdc(*cursor, 128, None).await.expect("poll cdc");
    if page.event_li.is_empty() {
      break;
    }
    for event in &page.event_li {
      let table = decode_kv_key(&event.key)
        .ok()
        .flatten()
        .map(|key| key.table());
      if table == Some(sys_table_id::DNS_ZONE) {
        zone_cnt += 1;
      }
      if table == Some(sys_table_id::DNS_RECORD) {
        record_cnt += 1;
      }
      let _ = service.apply_cdc_event(event);
    }
    if page.next_cursor > *cursor {
      *cursor = page.next_cursor;
    }
    if !page.has_more {
      break;
    }
  }
  (zone_cnt, record_cnt)
}

async fn cold_lookup(kv: &MemKvStore, name: &str, qtype: QType) -> DnsZoneReply {
  let plane = DnsPlane::new(kv.clone()).expect("cold plane");
  let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
  service
    .lookup(&query(name, qtype))
    .await
    .expect("cold lookup")
}

async fn put_a(
  plane: &DnsPlane<MemKvStore>,
  tenant_id: TenantId,
  zone_id: u64,
  owner: &str,
  ip: [u8; 4],
  ttl: u32,
) {
  plane
    .put_record(&RecordReq {
      tenant_id,
      zone_id,
      owner_name: owner,
      rtype: 1,
      ttl,
      rdata_wire: &ip[..],
      now_ms: 1,
    })
    .await
    .expect("put a record");
}

fn answer_ip(reply: &DnsZoneReply) -> Vec<[u8; 4]> {
  reply
    .answer_li
    .iter()
    .filter_map(|rr| match &rr.rdata {
      RData::A(ip) => Some(*ip),
      _ => None,
    })
    .collect()
}

#[test]
fn la5_51_two_tenants_child_zone_reselected_immediately_and_after_expiry() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = DnsPlane::new(kv.clone()).expect("plane");
    let tenant_a = tenant(2);
    let tenant_b = tenant(3);
    let parent = plane
      .create_zone(tenant_a, "example.com", false, 1)
      .await
      .expect("parent zone");
    put_a(
      &plane,
      tenant_a,
      parent.zone_id,
      "www.eu.example.com",
      [198, 51, 100, 1],
      1,
    )
    .await;
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let mut cursor = CdcCursor::ZERO;
    let _ = drain_cdc(&kv, &service, &mut cursor).await;

    let warm = service
      .lookup(&query("www.eu.example.com", QType::A))
      .await
      .expect("warm parent");
    assert_eq!(answer_ip(&warm), vec![[198, 51, 100, 1]]);
    assert_eq!(service.cache_stats().miss_cnt, 1);

    let child = service
      .dns_plane()
      .create_zone(tenant_b, "eu.example.com", false, 10)
      .await
      .expect("child zone");
    put_a(
      service.dns_plane(),
      tenant_b,
      child.zone_id,
      "www.eu.example.com",
      [198, 51, 100, 2],
      1,
    )
    .await;
    let (zone_cnt, record_cnt) = drain_cdc(&kv, &service, &mut cursor).await;
    assert!(zone_cnt >= 1, "child zone change must be consumed");
    assert!(record_cnt >= 1, "child record change must be consumed");

    let immediate = service
      .lookup(&query("www.eu.example.com", QType::A))
      .await
      .expect("immediate child");
    let cold = cold_lookup(&kv, "www.eu.example.com", QType::A).await;
    assert_eq!(immediate, cold);
    assert_eq!(answer_ip(&immediate), vec![[198, 51, 100, 2]]);

    sleep(Duration::from_millis(1100));
    let expired = service
      .lookup(&query("www.eu.example.com", QType::A))
      .await
      .expect("expired reply");
    let cold_after = cold_lookup(&kv, "www.eu.example.com", QType::A).await;
    assert_eq!(expired, cold_after);
    assert_eq!(answer_ip(&expired), vec![[198, 51, 100, 2]]);
  }));
}

#[test]
fn la5_51_same_tenant_child_zone_reselected() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = DnsPlane::new(kv.clone()).expect("plane");
    let tenant_a = tenant(4);
    let parent = plane
      .create_zone(tenant_a, "same.example", false, 1)
      .await
      .expect("parent zone");
    put_a(
      &plane,
      tenant_a,
      parent.zone_id,
      "www.eu.same.example",
      [198, 51, 100, 10],
      300,
    )
    .await;
    put_a(
      &plane,
      tenant_a,
      parent.zone_id,
      "keep.same.example",
      [198, 51, 100, 20],
      300,
    )
    .await;
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let mut cursor = CdcCursor::ZERO;
    let _ = drain_cdc(&kv, &service, &mut cursor).await;

    let warm = service
      .lookup(&query("www.eu.same.example", QType::A))
      .await
      .expect("warm parent");
    assert_eq!(answer_ip(&warm), vec![[198, 51, 100, 10]]);

    let child = service
      .dns_plane()
      .create_zone(tenant_a, "eu.same.example", false, 10)
      .await
      .expect("child zone");
    put_a(
      service.dns_plane(),
      tenant_a,
      child.zone_id,
      "www.eu.same.example",
      [198, 51, 100, 11],
      300,
    )
    .await;
    let _ = drain_cdc(&kv, &service, &mut cursor).await;

    let immediate = service
      .lookup(&query("www.eu.same.example", QType::A))
      .await
      .expect("immediate child");
    let cold = cold_lookup(&kv, "www.eu.same.example", QType::A).await;
    assert_eq!(immediate, cold);
    assert_eq!(answer_ip(&immediate), vec![[198, 51, 100, 11]]);

    let kept = service
      .lookup(&query("keep.same.example", QType::A))
      .await
      .expect("parent sibling");
    assert_eq!(answer_ip(&kept), vec![[198, 51, 100, 20]]);
  }));
}

#[test]
fn la5_51_alias_target_reselects_new_child_zone() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = DnsPlane::new(kv.clone()).expect("plane");
    let tenant_a = tenant(5);
    let tenant_b = tenant(6);
    let parent = plane
      .create_zone(tenant_a, "alias.example", false, 1)
      .await
      .expect("parent zone");
    let cname_wire = encode_name_wire("target.eu.alias.example").expect("cname wire");
    plane
      .put_record(&RecordReq {
        tenant_id: tenant_a,
        zone_id: parent.zone_id,
        owner_name: "www.alias.example",
        rtype: 5,
        ttl: 300,
        rdata_wire: &cname_wire,
        now_ms: 2,
      })
      .await
      .expect("put cname");
    put_a(
      &plane,
      tenant_a,
      parent.zone_id,
      "target.eu.alias.example",
      [198, 51, 100, 30],
      300,
    )
    .await;
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let mut cursor = CdcCursor::ZERO;
    let _ = drain_cdc(&kv, &service, &mut cursor).await;

    let warm = service
      .lookup(&query("www.alias.example", QType::A))
      .await
      .expect("warm alias");
    assert_eq!(warm.answer_li.len(), 2);
    assert_eq!(answer_ip(&warm), vec![[198, 51, 100, 30]]);

    let child = service
      .dns_plane()
      .create_zone(tenant_b, "eu.alias.example", false, 20)
      .await
      .expect("child zone");
    put_a(
      service.dns_plane(),
      tenant_b,
      child.zone_id,
      "target.eu.alias.example",
      [198, 51, 100, 31],
      300,
    )
    .await;
    let (zone_cnt, record_cnt) = drain_cdc(&kv, &service, &mut cursor).await;
    assert!(zone_cnt >= 1);
    assert!(record_cnt >= 1);

    let immediate = service
      .lookup(&query("www.alias.example", QType::A))
      .await
      .expect("immediate alias");
    let cold = cold_lookup(&kv, "www.alias.example", QType::A).await;
    assert_eq!(immediate, cold);
    assert_eq!(answer_ip(&immediate), vec![[198, 51, 100, 31]]);
  }));
}

#[test]
fn la5_51_unrelated_zone_keeps_cached_hits_without_scanning() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = DnsPlane::new(kv.clone()).expect("plane");
    let tenant_a = tenant(7);
    let tenant_b = tenant(8);
    let parent = plane
      .create_zone(tenant_a, "cache.example", false, 1)
      .await
      .expect("parent zone");
    put_a(
      &plane,
      tenant_a,
      parent.zone_id,
      "www.eu.cache.example",
      [198, 51, 100, 40],
      300,
    )
    .await;
    let other = plane
      .create_zone(tenant_a, "keep.example", false, 3)
      .await
      .expect("keep zone");
    put_a(
      &plane,
      tenant_a,
      other.zone_id,
      "www.keep.example",
      [198, 51, 100, 41],
      300,
    )
    .await;
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let mut cursor = CdcCursor::ZERO;
    let _ = drain_cdc(&kv, &service, &mut cursor).await;

    let warm_eu = service
      .lookup(&query("www.eu.cache.example", QType::A))
      .await
      .expect("warm eu");
    assert_eq!(answer_ip(&warm_eu), vec![[198, 51, 100, 40]]);
    let warm_keep = service
      .lookup(&query("www.keep.example", QType::A))
      .await
      .expect("warm keep");
    assert_eq!(answer_ip(&warm_keep), vec![[198, 51, 100, 41]]);
    assert_eq!(service.cache_stats().miss_cnt, 2);

    let gen_before = service.cache_stats().gen_entries;
    let scan_before = kv.scan_call_cnt();
    let _unrelated = service
      .dns_plane()
      .create_zone(tenant_b, "other.cache.example", false, 10)
      .await
      .expect("unrelated zone");
    let _ = drain_cdc(&kv, &service, &mut cursor).await;
    assert!(
      service.cache_stats().gen_entries <= gen_before + 2,
      "creating one zone must advance bounded generations only"
    );
    assert_eq!(
      kv.scan_call_cnt(),
      scan_before,
      "new zone CDC consumption must not scan domains"
    );

    let lookups_before = kv.lookup_cnt();
    let hit_eu = service
      .lookup(&query("www.eu.cache.example", QType::A))
      .await
      .expect("cached eu");
    assert_eq!(answer_ip(&hit_eu), vec![[198, 51, 100, 40]]);
    assert_eq!(
      kv.lookup_cnt(),
      lookups_before,
      "unrelated cached name must not probe zones again"
    );
    let hit_keep = service
      .lookup(&query("www.keep.example", QType::A))
      .await
      .expect("cached keep");
    assert_eq!(answer_ip(&hit_keep), vec![[198, 51, 100, 41]]);
    assert_eq!(service.cache_stats().hit_cnt, 2);
  }));
}

#[test]
fn la5_51_alias_target_without_zone_then_created_invalidates_cached_reply() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = DnsPlane::new(kv.clone()).expect("plane");
    let tenant_a = tenant(9);
    let tenant_b = tenant(10);
    let parent = plane
      .create_zone(tenant_a, "late-alias.example", false, 1)
      .await
      .expect("parent zone");
    let cname_wire = encode_name_wire("host.late.example").expect("cname wire");
    plane
      .put_record(&RecordReq {
        tenant_id: tenant_a,
        zone_id: parent.zone_id,
        owner_name: "www.late-alias.example",
        rtype: 5,
        ttl: 300,
        rdata_wire: &cname_wire,
        now_ms: 2,
      })
      .await
      .expect("put cname");
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let mut cursor = CdcCursor::ZERO;
    let _ = drain_cdc(&kv, &service, &mut cursor).await;

    let warm = service
      .lookup(&query("www.late-alias.example", QType::A))
      .await
      .expect("warm alias");
    assert_eq!(warm.answer_li.len(), 1);
    assert!(answer_ip(&warm).is_empty());
    assert_eq!(service.cache_stats().miss_cnt, 1);

    let late = service
      .dns_plane()
      .create_zone(tenant_b, "late.example", false, 10)
      .await
      .expect("late zone");
    put_a(
      service.dns_plane(),
      tenant_b,
      late.zone_id,
      "host.late.example",
      [198, 51, 100, 50],
      300,
    )
    .await;
    let _ = drain_cdc(&kv, &service, &mut cursor).await;

    let immediate = service
      .lookup(&query("www.late-alias.example", QType::A))
      .await
      .expect("immediate late alias");
    let cold = cold_lookup(&kv, "www.late-alias.example", QType::A).await;
    assert_eq!(immediate, cold);
    assert_eq!(answer_ip(&immediate), vec![[198, 51, 100, 50]]);
  }));
}
