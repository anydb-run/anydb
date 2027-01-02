//! Regression tests for fail-closed dynamic synthesis and CDC cache invalidation.

mod common;

use anydb_dns_core::{DnsPlane, RecordReq};
use anydb_dns_server::{
  AuthorityService, DnsServerConfig, DynamicZoneSpi, Error, MailDynamic, NoDynamic,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{CdcEvent, CdcOp};
use anydb_spi_rel::{
  Handle, RelErr, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey, StaticTable, TableSchema,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use common::{TestHostIpRow, block_on, query, register_mail_schemas};
use dns_wire::{QType, RData};
use hio_dns::DnsZoneSpi;
use hlc_clock::HlcTs;
use rel_derive::RelTable;

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("tenant")
}

#[test]
fn synth_spf_overflow_propagates_rel_internal_instead_of_nxdomain() {
  block_on(Box::pin(async {
    let mail_rel = KvRelEngine::new(MemKvStore::new());
    register_mail_schemas(&mail_rel, false);

    // 180 IPv4 entries exceed the 9-fragment SPF split limit, forcing `synth_spf` to fail.
    let mut ipv4_raw = Vec::with_capacity(180 * 4);
    for idx in 0_u16..180 {
      ipv4_raw.extend_from_slice(&[198, 51, (idx / 250) as u8, (idx % 250) as u8]);
    }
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
        host_id: 1,
        tenant_id: TenantId::ROOT.get(),
        host_name: "edge1".to_owned(),
        role_mask: 1,
        ipv4_raw,
        v6_prefix: None,
        v6_ptr_delegated: false,
        weight: 10,
        reported_ms: 1,
      },
    )
    .await
    .expect("put host");
    htxn.commit().await.expect("commit host");

    let dynamic = MailDynamic::new(mail_rel.clone(), "base.example").expect("dynamic");
    let direct = dynamic
      .synthesize(TenantId::ROOT, "_spf.example.com", 16)
      .await;
    assert!(direct.records.is_empty());
    assert!(!direct.has_other_types);
    assert!(matches!(direct.err, Some(RelErr::Internal(_))));

    let dns = DnsPlane::new(MemKvStore::new()).expect("dns plane");
    dns
      .create_zone(tenant(2), "example.com", false, 1)
      .await
      .expect("zone");
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());
    let err = service
      .lookup(&query("_spf.example.com", QType::Txt))
      .await
      .expect_err("synth_spf failure must surface instead of NxDomain");
    assert!(matches!(err, Error::Rel(RelErr::Internal(_))));
    assert_eq!(service.cache_stats().miss_cnt, 0);
  }));
}

#[test]
fn synth_fcrdns_error_propagates_rel_internal_instead_of_nxdomain() {
  block_on(Box::pin(async {
    let mail_rel = KvRelEngine::new(MemKvStore::new());
    register_mail_schemas(&mail_rel, false);

    let prefix_octets = [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1];
    let mut htxn = mail_rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostIpRow::TABLE,
      )
      .await
      .expect("begin host");
    // Invalid label `bad..host` forces `synth_fcrdns` to return an error on matching prefix.
    TestHostIpRow::put(
      &mut htxn,
      &TestHostIpRow {
        host_id: 7,
        tenant_id: TenantId::ROOT.get(),
        host_name: "bad..host".to_owned(),
        role_mask: 1,
        ipv4_raw: vec![198, 51, 100, 10],
        v6_prefix: Some(prefix_octets.to_vec()),
        v6_ptr_delegated: true,
        weight: 10,
        reported_ms: 1,
      },
    )
    .await
    .expect("put host");
    htxn.commit().await.expect("commit host");

    let addr = v6pool::Prefix64::from_octets(prefix_octets).compose(42);
    let mut buf = [0_u8; v6pool::IP6_ARPA_MAX_LEN];
    let arpa = dns_wire::normalize_name(v6pool::encode_ip6_arpa(addr, &mut buf)).expect("arpa");

    let dynamic = MailDynamic::new(mail_rel, "base.example").expect("dynamic");
    let direct = dynamic.synthesize(TenantId::ROOT, &arpa, 12).await;
    assert!(direct.records.is_empty());
    assert!(!direct.has_other_types);
    assert!(matches!(direct.err, Some(RelErr::Internal(_))));

    let dns = DnsPlane::new(MemKvStore::new()).expect("dns plane");
    dns
      .create_zone(TenantId::ROOT, "ip6.arpa", true, 1)
      .await
      .expect("arpa zone");
    let service = AuthorityService::new(dns, dynamic, DnsServerConfig::default());
    let err = service
      .lookup(&query(&arpa, QType::Ptr))
      .await
      .expect_err("synth_fcrdns failure must surface instead of NxDomain");
    assert!(matches!(err, Error::Rel(RelErr::Internal(_))));
    assert_eq!(service.cache_stats().miss_cnt, 0);
  }));
}

#[test]
fn apply_cdc_event_fails_closed_on_corrupt_key_and_corrupt_zone_payload() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = DnsPlane::new(kv).expect("plane");
    let t_parent = tenant(2);
    let t_child = tenant(3);
    let parent = plane
      .create_zone(t_parent, "example.com", false, 1)
      .await
      .expect("parent zone");
    plane
      .put_record(&RecordReq {
        tenant_id: t_parent,
        zone_id: parent.zone_id,
        owner_name: "www.eu.example.com",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 1],
        now_ms: 2,
      })
      .await
      .expect("put parent record");

    let service = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
    let warm = service
      .lookup(&query("www.eu.example.com", QType::A))
      .await
      .expect("warm lookup");
    assert_eq!(warm.answer_li[0].rdata, RData::A([198, 51, 100, 1]));
    assert_eq!(service.cache_stats().miss_cnt, 1);

    // Non-relational key is ignored (returns false) and preserves cached hit.
    assert!(!service.apply_cdc_event(&CdcEvent {
      start_ts: HlcTs::new(5, 0),
      commit_ts: HlcTs::new(5, 0),
      seq: 1,
      txn_source: 0,
      op: CdcOp::Put,
      key: b"non-rel-key".to_vec(),
      val: None,
    }));
    let still_hit = service
      .lookup(&query("www.eu.example.com", QType::A))
      .await
      .expect("hit lookup");
    assert_eq!(still_hit.answer_li[0].rdata, RData::A([198, 51, 100, 1]));
    assert_eq!(service.cache_stats().hit_cnt, 1);

    // Corrupt relational key (`b's'` prefix truncated) must fail closed and clear cache.
    assert!(service.apply_cdc_event(&CdcEvent {
      start_ts: HlcTs::new(6, 0),
      commit_ts: HlcTs::new(6, 0),
      seq: 2,
      txn_source: 0,
      op: CdcOp::Put,
      key: vec![b's', 8, 1, 2],
      val: None,
    }));
    let rewarm = service
      .lookup(&query("www.eu.example.com", QType::A))
      .await
      .expect("rewarm after corrupt key");
    assert_eq!(rewarm.answer_li[0].rdata, RData::A([198, 51, 100, 1]));
    assert_eq!(service.cache_stats().miss_cnt, 2);

    // Create child zone and send a zone CDC event with corrupt ZoneRecord payload:
    // fail closed must drop stale `suffix_gen` / `owner_zone` / `cache` so the new child zone wins.
    let child = service
      .dns_plane()
      .create_zone(t_child, "eu.example.com", false, 10)
      .await
      .expect("child zone");
    service
      .dns_plane()
      .put_record(&RecordReq {
        tenant_id: t_child,
        zone_id: child.zone_id,
        owner_name: "www.eu.example.com",
        rtype: 1,
        ttl: 300,
        rdata_wire: &[198, 51, 100, 2],
        now_ms: 11,
      })
      .await
      .expect("put child record");

    let child_zone_key = service
      .dns_plane()
      .rel()
      .table_handle(sys_table_id::DNS_ZONE)
      .expect("zone table")
      .row_key(
        &ShardKey::from_u64(t_child.get()),
        &Handle::from_i64(child.zone_id as i64),
      )
      .expect("child zone key")
      .into_vec();
    assert!(service.apply_cdc_event(&CdcEvent {
      start_ts: HlcTs::new(12, 0),
      commit_ts: HlcTs::new(12, 0),
      seq: 3,
      txn_source: 0,
      op: CdcOp::Put,
      key: child_zone_key,
      val: Some(b"corrupt-zone-record-payload".to_vec()),
    }));

    let after_corrupt_zone = service
      .lookup(&query("www.eu.example.com", QType::A))
      .await
      .expect("child zone after corrupt zone cdc");
    assert_eq!(
      after_corrupt_zone.answer_li[0].rdata,
      RData::A([198, 51, 100, 2])
    );
  }));
}

#[test]
fn gv10_36_mail_dynamic_requires_cname_base_scope_col() {
  #[derive(Debug, Clone, RelTable)]
  #[rel_table(
    id = 18,
    name = "mail_cname_base",
    shard_by = "tenant_id",
    pk = "base_id",
    cdc = "row"
  )]
  struct CnameBaseMissingScopeRow {
    base_id: u64,
    tenant_id: u64,
    base_domain_norm: String,
    is_root_ptr_base: bool,
    ns_verified: bool,
    created_ms: u64,
    updated_ms: u64,
  }

  let kv = MemKvStore::new();
  let mail_rel = KvRelEngine::new(kv);
  register_mail_schemas(&mail_rel, false);
  const MISSING_SCOPE_SCHEMA: TableSchema = CnameBaseMissingScopeRow::SCHEMA;
  mail_rel.register_static_table(&MISSING_SCOPE_SCHEMA);
  mail_rel.register_table(
    MISSING_SCOPE_SCHEMA
      .to_table_meta()
      .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
  );
  assert!(matches!(
    MailDynamic::new(mail_rel, "root.example"),
    Err(Error::Config(_))
  ));
}
