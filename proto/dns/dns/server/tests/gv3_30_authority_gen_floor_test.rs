//! GV3_30 regression tests: eviction floors preserve generation monotonicity and
//! single-tenant CDC invalidation keeps unrelated tenant cache entries warm.

use core::future::Future;
use std::{net::SocketAddr, rc::Rc};

use anydb_dns_core::{DnsPlane, RecordRecord, RecordReq};
use anydb_dns_server::{AuthorityService, DnsServerConfig, NoDynamic};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{CdcEvent, CdcOp};
use anydb_spi_rel::{Handle, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use dns_wire::{QType, RData};
use hio_dns::{DnsQuery, DnsZoneSpi};
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;
use hlc_clock::HlcTs;

fn block_on<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(fut)
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("tenant")
}

/// Removes one stored record so a later `put_record` for the same owner is not
/// shadowed by the older `record_id` that owner lookups return first.
async fn remove_record(plane: &DnsPlane<MemKvStore>, record: &RecordRecord) {
  let mut txn = plane
    .rel()
    .begin(
      TenantId::new(record.tenant_id).expect("tenant"),
      DatabaseId::new(1),
      SchemaId::new(1),
      RecordRecord::TABLE,
    )
    .await
    .expect("begin record");
  RecordRecord::remove(&mut txn, &record.key())
    .await
    .expect("remove record");
  txn.commit().await.expect("commit record");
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

fn cdc_event(key: Vec<u8>) -> CdcEvent {
  CdcEvent {
    start_ts: HlcTs::new(90, 0),
    commit_ts: HlcTs::new(90, 0),
    seq: 1,
    txn_source: 0,
    op: CdcOp::Put,
    key,
    val: None,
  }
}

#[test]
fn gv3_30_evicted_floor_blocks_stale_tenant_cache() {
  block_on(Box::pin(async {
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let tenant_a = tenant(2);
    let zone = plane
      .create_zone(tenant_a, "floor.example", false, 1)
      .await
      .expect("zone");
    let old = plane
      .put_record(&RecordReq {
        tenant_id: tenant_a,
        zone_id: zone.zone_id,
        owner_name: "www.floor.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 1],
        now_ms: 2,
      })
      .await
      .expect("put v1");
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let first = service
      .lookup(&query("www.floor.example", QType::A))
      .await
      .expect("first");
    assert_eq!(first.answer_li[0].rdata, RData::A([198, 51, 100, 1]));

    service.invalidate_tenant(tenant_a);
    remove_record(service.dns_plane(), &old).await;
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: tenant_a,
        zone_id: zone.zone_id,
        owner_name: "www.floor.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 2],
        now_ms: 3,
      })
      .await
      .expect("put v2");
    for i in 0..5000_u64 {
      service.invalidate_tenant(tenant(10_000 + i));
    }
    assert!(service.cache_stats().gen_entries <= 4096);

    let refreshed = service
      .lookup(&query("www.floor.example", QType::A))
      .await
      .expect("refreshed");
    assert_eq!(refreshed.answer_li[0].rdata, RData::A([198, 51, 100, 2]));
    assert_eq!(service.cache_stats().hit_cnt, 0);
  }));
}

#[test]
fn gv3_30_single_tenant_cdc_keeps_unrelated_tenant_cached() {
  block_on(Box::pin(async {
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let tenant_a = tenant(2);
    let tenant_b = tenant(3);
    let zone_a = plane
      .create_zone(tenant_a, "a.example", false, 1)
      .await
      .expect("zone a");
    let zone_b = plane
      .create_zone(tenant_b, "b.example", false, 2)
      .await
      .expect("zone b");
    let old_a = plane
      .put_record(&RecordReq {
        tenant_id: tenant_a,
        zone_id: zone_a.zone_id,
        owner_name: "www.a.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 1],
        now_ms: 2,
      })
      .await
      .expect("put a");
    plane
      .put_record(&RecordReq {
        tenant_id: tenant_b,
        zone_id: zone_b.zone_id,
        owner_name: "www.b.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 9],
        now_ms: 2,
      })
      .await
      .expect("put b");
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let _ = service
      .lookup(&query("www.a.example", QType::A))
      .await
      .expect("warm a");
    let _ = service
      .lookup(&query("www.b.example", QType::A))
      .await
      .expect("warm b");
    assert_eq!(service.cache_stats().miss_cnt, 2);

    remove_record(service.dns_plane(), &old_a).await;
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: tenant_a,
        zone_id: zone_a.zone_id,
        owner_name: "www.a.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 2],
        now_ms: 3,
      })
      .await
      .expect("put a v2");
    let record_key = service
      .dns_plane()
      .rel()
      .table_handle(sys_table_id::DNS_RECORD)
      .expect("record table")
      .row_key(&ShardKey::from_u64(tenant_a.get()), &Handle::from_i64(7))
      .expect("record key")
      .into_vec();
    assert!(service.apply_cdc_event(&cdc_event(record_key)));
    let cached_b = service
      .lookup(&query("www.b.example", QType::A))
      .await
      .expect("cached b");
    assert_eq!(cached_b.answer_li[0].rdata, RData::A([198, 51, 100, 9]));
    assert_eq!(service.cache_stats().hit_cnt, 1);
    let refreshed_a = service
      .lookup(&query("www.a.example", QType::A))
      .await
      .expect("refreshed a");
    assert_eq!(refreshed_a.answer_li[0].rdata, RData::A([198, 51, 100, 2]));

    let zone_key = service
      .dns_plane()
      .rel()
      .table_handle(sys_table_id::DNS_ZONE)
      .expect("zone table")
      .row_key(
        &ShardKey::from_u64(tenant_a.get()),
        &Handle::from_i64(zone_a.zone_id as i64),
      )
      .expect("zone key")
      .into_vec();
    assert!(service.apply_cdc_event(&cdc_event(zone_key)));
    let cached_b_after_zone = service
      .lookup(&query("www.b.example", QType::A))
      .await
      .expect("cached b after zone cdc");
    assert_eq!(
      cached_b_after_zone.answer_li[0].rdata,
      RData::A([198, 51, 100, 9])
    );
    assert_eq!(service.cache_stats().hit_cnt, 2);
    let refreshed_a_zone = service
      .lookup(&query("www.a.example", QType::A))
      .await
      .expect("refreshed a after zone cdc");
    assert_eq!(
      refreshed_a_zone.answer_li[0].rdata,
      RData::A([198, 51, 100, 2])
    );
  }));
}

#[test]
fn gv3_30_eviction_rotation_keeps_tombstone_order_bounded() {
  block_on(Box::pin(async {
    let plane = DnsPlane::new(MemKvStore::new()).expect("plane");
    let tenant_a = tenant(2);
    let zone = plane
      .create_zone(tenant_a, "rotate.example", false, 1)
      .await
      .expect("zone");
    let old = plane
      .put_record(&RecordReq {
        tenant_id: tenant_a,
        zone_id: zone.zone_id,
        owner_name: "www.rotate.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 1],
        now_ms: 2,
      })
      .await
      .expect("put v1");
    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let first = service
      .lookup(&query("www.rotate.example", QType::A))
      .await
      .expect("first");
    assert_eq!(first.answer_li[0].rdata, RData::A([198, 51, 100, 1]));
    service.invalidate_tenant(tenant_a);
    remove_record(service.dns_plane(), &old).await;
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: tenant_a,
        zone_id: zone.zone_id,
        owner_name: "www.rotate.example",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 2],
        now_ms: 3,
      })
      .await
      .expect("put v2");

    // Rotate more than MAX_GEN_ENTRIES keys across multiple passes so evicted
    // keys re-enter the table and leave stale tombstones in grave_order.
    let keys: Vec<TenantId> = (0..5000_u64).map(|i| tenant(100_000 + i)).collect();
    for _ in 0..3 {
      for key in &keys {
        service.invalidate_tenant(*key);
      }
      assert!(service.cache_stats().gen_entries <= 4096);
    }

    // Re-bumping every key once more forces repeated eviction while the table
    // stays full; a stale grave_order entry would trip the bounded assertion.
    for key in &keys {
      service.invalidate_tenant(*key);
    }
    assert!(service.cache_stats().gen_entries <= 4096);

    let refreshed = service
      .lookup(&query("www.rotate.example", QType::A))
      .await
      .expect("refreshed");
    assert_eq!(refreshed.answer_li[0].rdata, RData::A([198, 51, 100, 2]));
    assert_eq!(service.cache_stats().hit_cnt, 0);
  }));
}
