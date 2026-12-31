//! Integration tests for the authoritative DNS control plane over `rel` static tables.

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  pin::pin,
  ptr::from_ref,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::net::Ipv6Addr;

use anydb_dns_core::{
  DNS_ALLOC_SCHEMA, DNS_ALLOC_TABLE, DNS_SCHEMA_LI, DnsAllocCategory, DnsAllocRow, DnsAllocRowKey,
  DnsEngineAdapter, DnsPlane, Error, RecordRecord, RecordReq, SynthRecord, ZONE_SYSTEM, ZoneRecord,
  conflict_backoff_wait, explicit_first, load_tenant_row, synth_dkim_txt, synth_fcrdns, synth_mx,
  synth_spf,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_rel::{
  RelCatalog, RelErr, RelStaticTable, RelTxn, StaticTable, TableSchema, TenantRow,
};
use anydb_spi_tenant::{EngineAdapterSpi, EngineHub, sys_table_id};
use anydb_spi_type::{
  DatabaseId, EngineId, SchemaId, SqlType, TableId, TenantId, cname_slug, parse_cname_slug,
};
use anydb_store::KvRelEngine;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn plane() -> DnsPlane<MemKvStore> {
  DnsPlane::new(MemKvStore::new()).expect("dns plane")
}

fn decode_wire_name(raw: &[u8]) -> String {
  let mut labels = Vec::new();
  let mut pos = 0usize;
  while pos < raw.len() {
    let len = raw[pos] as usize;
    pos += 1;
    if len == 0 {
      break;
    }
    labels.push(String::from_utf8(raw[pos..pos + len].to_vec()).expect("utf8"));
    pos += len;
  }
  labels.join(".")
}

#[test]
fn zone_global_conflict_and_ancestor_management() {
  block_on(Box::pin(async {
    let plane = plane();
    let tenant_a = tenant(10);
    let tenant_b = tenant(20);
    let zone_a = plane
      .create_zone(tenant_a, "Example.COM.", false, 1)
      .await
      .expect("zone a");
    assert_eq!(zone_a.zone_norm, "example.com");
    let found = plane
      .zone_by_name(tenant_a, "example.com")
      .await
      .expect("zone by name")
      .expect("exists");
    assert_eq!(found.zone_id, zone_a.zone_id);
    assert_eq!(
      plane.find_zone_global("example.com").await.expect("global"),
      Some((tenant_a, zone_a.zone_id))
    );
    let dup = plane.create_zone(tenant_b, "example.com", false, 2).await;
    assert!(matches!(dup, Err(Error::Conflict)));

    let root = tenant(1);
    let parent = tenant(2);
    let child = tenant(3);
    let sibling = tenant(4);
    let path = [root, parent, child];
    let child_zone = plane
      .create_zone(child, "child.example", false, 3)
      .await
      .expect("child zone");
    let denied = plane
      .delete_zone_managed(sibling, &path, child, child_zone.zone_id)
      .await;
    assert!(matches!(denied, Err(Error::PermissionDenied)));
    let deleted = plane
      .delete_zone_managed(parent, &path, child, child_zone.zone_id)
      .await
      .expect("parent manages child");
    assert!(deleted);
    let reclaimed = plane
      .create_zone(tenant(30), "child.example", false, 4)
      .await
      .expect("reclaim zone");
    assert_eq!(reclaimed.zone_norm, "child.example");
  }));
}

#[test]
fn system_zone_is_root_only_and_records_are_explicit_first() {
  block_on(Box::pin(async {
    let plane = plane();
    let non_root = tenant(2);
    let denied = plane.create_zone(non_root, "ip6.arpa", true, 1).await;
    assert!(matches!(denied, Err(Error::PermissionDenied)));
    let root = tenant(1);
    let system_zone = plane
      .create_zone(root, "ip6.arpa", true, 2)
      .await
      .expect("root system zone");
    assert_eq!(system_zone.zone_kind, ZONE_SYSTEM);
    let record = plane
      .put_record(&RecordReq {
        tenant_id: root,
        zone_id: system_zone.zone_id,
        owner_name: "Host.Ip6.Arpa.",
        rtype: 16,
        ttl: 60,
        rdata_wire: b"\x02hi",
        now_ms: 3,
      })
      .await
      .expect("root record");
    assert_eq!(record.owner_norm, "host.ip6.arpa");
    let found = plane
      .lookup_explicit(root, system_zone.zone_id, "host.ip6.arpa", Some(16))
      .await
      .expect("lookup");
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].record_id, record.record_id);
    let found_any = plane
      .lookup_explicit(root, system_zone.zone_id, "host.ip6.arpa", None)
      .await
      .expect("lookup any");
    assert_eq!(found_any.len(), 1);

    let bad_type = plane
      .put_record(&RecordReq {
        tenant_id: root,
        zone_id: system_zone.zone_id,
        owner_name: "host.ip6.arpa",
        rtype: 99,
        ttl: 60,
        rdata_wire: b"x",
        now_ms: 4,
      })
      .await;
    assert!(matches!(bad_type, Err(Error::InvalidArgument(_))));

    let dynamic = vec![SynthRecord {
      owner_norm: "www.example.com".to_owned(),
      rtype: 1,
      ttl: 300,
      rdata_wire: vec![198, 51, 100, 9],
    }];
    let merged = explicit_first(&found, &dynamic, "www.example.com", 1);
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0].rdata_wire, vec![198, 51, 100, 9]);
    let explicit = vec![RecordRecord {
      record_id: 7,
      tenant_id: root.get(),
      zone_id: system_zone.zone_id,
      owner_norm: "www.example.com".to_owned(),
      rtype: 1,
      ttl: 60,
      rdata_wire: vec![198, 51, 100, 10],
      created_ms: 1,
      updated_ms: 1,
    }];
    let merged = explicit_first(&explicit, &dynamic, "www.example.com", 1);
    assert_eq!(merged[0].rdata_wire, vec![198, 51, 100, 10]);
  }));
}

#[test]
fn spf_split_depth_and_mx_dkim_synthesis() {
  let single = synth_spf("base.example", &[[198, 51, 100, 10]], &[]).expect("single spf");
  assert!(single.split_li.is_empty());
  assert_eq!(single.max_lookup_depth, 1);
  let text = dns_wire::decode_txt(&single.top.rdata_wire).expect("txt");
  assert!(
    String::from_utf8(text)
      .expect("utf8")
      .contains("ip4:198.51.100.10")
  );
  let ipv4_li: Vec<[u8; 4]> = (10..40u8).map(|last| [198, 51, 100, last]).collect();
  let v6_li = vec![
    [0x20, 0x01, 0x0d, 0xb8, 0, 1, 0, 0],
    [0x20, 0x01, 0x0d, 0xb8, 0, 2, 0, 0],
  ];
  let split = synth_spf("base.example", &ipv4_li, &v6_li).expect("split spf");
  assert!(!split.split_li.is_empty());
  assert_eq!(split.max_lookup_depth, 1 + split.split_li.len() as u8);
  assert!(split.max_lookup_depth <= 10);
  let top_text = dns_wire::decode_txt(&split.top.rdata_wire).expect("top txt");
  let top_text = String::from_utf8(top_text).expect("utf8");
  assert!(top_text.len() <= 255);
  assert!(top_text.contains("include:_spf1.base.example"));
  for (index, frag) in split.split_li.iter().enumerate() {
    assert_eq!(frag.owner_norm, format!("_spf{}.base.example", index + 1));
    let frag_text = dns_wire::decode_txt(&frag.rdata_wire).expect("frag txt");
    let frag_text = String::from_utf8(frag_text).expect("utf8");
    assert!(frag_text.len() <= 255);
    assert!(frag_text.starts_with("v=spf1 "));
    assert!(frag_text.ends_with(" -all"));
  }
  let mx = synth_mx(
    "base.example",
    &[
      (10, "mx1.base.example".to_owned()),
      (20, "mx2.base.example".to_owned()),
    ],
  )
  .expect("mx");
  assert_eq!(mx.len(), 2);
  assert_eq!(mx[0].owner_norm, "mx.base.example");
  assert_eq!(mx[0].rtype, 15);
  assert_eq!(
    u16::from_be_bytes([mx[0].rdata_wire[0], mx[0].rdata_wire[1]]),
    10
  );
  assert_eq!(decode_wire_name(&mx[0].rdata_wire[2..]), "mx1.base.example");
  let dkim = synth_dkim_txt("base.example", &cname_slug(42), 1, &[1, 2, 3]).expect("dkim");
  assert_eq!(dkim.owner_norm, "s1.c2a.dkim.base.example");
  assert_eq!(parse_cname_slug("c2a"), Some(42));
  assert_eq!(parse_cname_slug("bad"), None);
  let dkim_text =
    String::from_utf8(dns_wire::decode_txt(&dkim.rdata_wire).expect("txt")).expect("utf8");
  assert_eq!(dkim_text, "v=DKIM1; k=rsa; p=AQID");
  for key in [
    [0x01_u8].as_slice(),
    [0x01, 0x02].as_slice(),
    [0x01, 0x02, 0x03].as_slice(),
    [0x01, 0x02, 0x03, 0x04].as_slice(),
    &[0xab_u8; 32],
    &[0xcd_u8; 64],
  ] {
    let rec = synth_dkim_txt("base.example", "c2a", 2, key).expect("dkim key");
    let rec_txt =
      String::from_utf8(dns_wire::decode_txt(&rec.rdata_wire).expect("txt")).expect("utf8");
    assert_eq!(
      rec_txt,
      format!("v=DKIM1; k=rsa; p={}", byte_b64::encode(key))
    );
  }
  assert!(matches!(
    synth_dkim_txt("base.example", "c2a", 0, &[1]),
    Err(Error::InvalidArgument(_))
  ));
}

#[test]
fn ptr_and_aaaa_fcrdns_round_trip_is_strictly_bidirectional() {
  let prefix = v6pool::Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 1, 0, 0]);
  let iid = v6pool::derive_iid(42, 1);
  let synth = synth_fcrdns(prefix, iid, "c-us-01", "base.example").expect("fcrdns");
  let addr = prefix.compose(iid);
  assert_eq!(
    synth.aaaa.owner_norm,
    v6pool::encode_fcrdns(iid, "c-us-01", "base.example").expect("fqdn")
  );
  assert_eq!(
    v6pool::decode_fcrdns(&synth.aaaa.owner_norm, "base.example"),
    Some(("c-us-01".to_owned(), iid))
  );
  let ptr_addr = v6pool::decode_ip6_arpa(&synth.ptr.owner_norm).expect("arpa decode");
  assert_eq!(ptr_addr, addr);
  assert!(prefix.contains(ptr_addr));
  assert_eq!(synth.ptr.rtype, 12);
  assert_eq!(synth.aaaa.rtype, 28);
  assert_eq!(
    decode_wire_name(&synth.ptr.rdata_wire),
    synth.aaaa.owner_norm
  );
  assert_eq!(synth.aaaa.rdata_wire, addr.octets().to_vec());
  let octets: [u8; 16] = synth
    .aaaa
    .rdata_wire
    .as_slice()
    .try_into()
    .expect("16 bytes");
  assert_eq!(Ipv6Addr::from(octets), addr);
  let random = Ipv6Addr::new(0x2001, 0xdb8, 1, 0, 0xaaaa, 0xbbbb, 0xcccc, 0xdddd);
  let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
  let arpa = v6pool::encode_ip6_arpa(random, &mut buf);
  assert_eq!(v6pool::decode_ip6_arpa(arpa), Some(random));
}

#[test]
fn cascade_purge_releases_global_keys_and_mounts_static_schemas() {
  block_on(Box::pin(async {
    let plane = plane();
    assert_eq!(DNS_SCHEMA_LI.len(), 3);
    assert_eq!(DNS_ALLOC_TABLE, sys_table_id::DNS_ALLOC);
    for id in [
      sys_table_id::DNS_ZONE,
      sys_table_id::DNS_RECORD,
      sys_table_id::DNS_ALLOC,
    ] {
      let schema = plane
        .rel()
        .static_schema(id)
        .expect("dns schema registered");
      assert!(schema.table_id.is_static());
    }
    assert!(plane.rel().static_schema(sys_table_id::PRINCIPAL).is_none());

    let tenant_id = tenant(5);
    let zone = plane
      .create_zone(tenant_id, "retire.example", false, 1)
      .await
      .expect("zone");
    plane
      .put_record(&RecordReq {
        tenant_id,
        zone_id: zone.zone_id,
        owner_name: "www.retire.example",
        rtype: 1,
        ttl: 60,
        rdata_wire: &[198, 51, 100, 1],
        now_ms: 2,
      })
      .await
      .expect("record");

    let removed = plane
      .cascade_purge_tenant(tenant_id)
      .await
      .expect("cascade purge");
    assert!(removed >= 3);
    assert!(
      plane
        .get_zone(tenant_id, zone.zone_id)
        .await
        .expect("get zone")
        .is_none()
    );
    let next = tenant(6);
    plane
      .create_zone(next, "retire.example", false, 3)
      .await
      .expect("zone after purge");
    let _: TableId = ZoneRecord::SCHEMA.table_id;
  }));
}

#[test]
fn dns_engine_adapter_validates_and_registers() {
  use anydb_spi_tenant::TenantErr;

  assert_eq!(EngineId::DNS.get(), 8);
  assert_eq!(
    <DnsEngineAdapter as EngineAdapterSpi>::validate_resource_name("zone.example"),
    Ok(())
  );
  assert!(matches!(
    <DnsEngineAdapter as EngineAdapterSpi>::validate_resource_name(""),
    Err(TenantErr::InvalidResourceName(_))
  ));
  assert!(matches!(
    <DnsEngineAdapter as EngineAdapterSpi>::parse_config(b""),
    Err(TenantErr::InvalidConfig(_))
  ));
  assert_eq!(
    <DnsEngineAdapter as EngineAdapterSpi>::parse_config(b"v1"),
    Ok(b"v1".to_vec())
  );
  let hub = EngineHub::new(DnsEngineAdapter);
  assert!(hub.is_registered(EngineId::DNS));
  let _ = plane();
}

#[test]
fn dns_alloc_uses_single_byte_u8_primary_key() {
  block_on(Box::pin(async {
    let plane = plane();
    assert_eq!(DnsAllocRow::SCHEMA.col_li[0].ty, SqlType::Uint1);
    for (idx, category) in [DnsAllocCategory::Zone, DnsAllocCategory::Record]
      .into_iter()
      .enumerate()
    {
      assert_eq!(category.code() as usize, idx + 1);
      assert_eq!(DnsAllocCategory::from_code(category.code()), Some(category));
      let id1 = plane.alloc_id(category).await.expect("first dns alloc");
      let id2 = plane.alloc_id(category).await.expect("second dns alloc");
      assert_eq!(id1, 1);
      assert_eq!(id2, 2);

      let txn = plane
        .rel()
        .begin(
          TenantId::ROOT,
          DatabaseId::new(1),
          SchemaId::new(1),
          DNS_ALLOC_TABLE,
        )
        .await
        .expect("begin dns alloc read");
      let key = DnsAllocRowKey {
        category: category.code(),
      };
      let row = DnsAllocRow::get(&txn, &key)
        .await
        .expect("get dns alloc row")
        .expect("dns alloc row exists");
      assert_eq!(row.category, category.code());
      assert_eq!(row.next_id, 2);
    }
    assert_eq!(DnsAllocCategory::from_code(0), None);
    assert_eq!(DnsAllocCategory::from_code(3), None);
  }));
}

#[test]
fn tenant_schema_registered_and_load_reads_through_txn() {
  block_on(Box::pin(async {
    let plane = plane();
    assert_eq!(
      plane
        .rel()
        .static_schema(sys_table_id::TENANT)
        .expect("tenant schema registered")
        .table_id,
      sys_table_id::TENANT
    );

    let tenant_raw = 77u64;
    let row = TenantRow {
      tenant_id: tenant_raw,
      parent_id: TenantId::ROOT.get(),
      depth: 1,
      ancestor_path: vec![TenantId::ROOT.get(), tenant_raw],
      name: "tenant-77".to_owned(),
      ..TenantRow::default()
    };
    let mut txn = plane
      .rel()
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::TENANT,
      )
      .await
      .expect("begin tenant write");
    TenantRow::put(&mut txn, &row).await.expect("put tenant");
    txn.commit().await.expect("commit tenant");

    let txn = plane
      .rel()
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::TENANT,
      )
      .await
      .expect("begin tenant read");
    let loaded = load_tenant_row(plane.rel(), &txn, tenant(tenant_raw))
      .await
      .expect("load tenant")
      .expect("tenant row exists");
    assert_eq!(loaded.tenant_id, tenant_raw);
    assert_eq!(loaded.name, "tenant-77");
    assert_eq!(loaded.ancestor_path, vec![TenantId::ROOT.get(), tenant_raw]);
  }));
}

#[test]
fn load_tenant_row_rejects_missing_tenant_schema() {
  block_on(Box::pin(async {
    const ALLOC_SCHEMA: TableSchema = DNS_ALLOC_SCHEMA;
    let rel = KvRelEngine::new(MemKvStore::new());
    rel.register_static_table(&ALLOC_SCHEMA);
    rel.register_table(
      ALLOC_SCHEMA
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
    let txn = rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        DNS_ALLOC_TABLE,
      )
      .await
      .expect("begin alloc txn");
    let err = load_tenant_row(&rel, &txn, tenant(77))
      .await
      .expect_err("missing tenant schema must fail");
    assert!(matches!(err, RelErr::Internal(_)));
  }));
}

fn counting_waker(wake_cnt: &Cell<usize>) -> Waker {
  unsafe fn clone(ptr: *const ()) -> RawWaker {
    RawWaker::new(ptr, &VTABLE)
  }

  unsafe fn wake(ptr: *const ()) {
    // SAFETY: `ptr` comes from `from_ref(wake_cnt)` and `wake_cnt`
    // stays alive on the test stack until the waker is dropped.
    let cnt = unsafe { &*ptr.cast::<Cell<usize>>() };
    cnt.set(cnt.get() + 1);
  }

  unsafe fn drop(_ptr: *const ()) {}

  static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake, drop);
  let raw = RawWaker::new(from_ref(wake_cnt).cast::<()>(), &VTABLE);
  // SAFETY: `VTABLE` upholds the `RawWakerVTable` contract for a borrowed
  // `Cell<usize>` that outlives the returned waker.
  unsafe { Waker::from_raw(raw) }
}

#[test]
fn conflict_backoff_wait_wakes_after_pending_without_executor_context() {
  let wake_cnt = Cell::new(0);
  let waker = counting_waker(&wake_cnt);
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(conflict_backoff_wait(0));
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  assert_eq!(wake_cnt.get(), 1);
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(())));
  assert_eq!(wake_cnt.get(), 1);
}

#[test]
fn dkim_txt_encodes_rfc6376_base64_spki_and_padding_cases() {
  assert_eq!(parse_cname_slug("c0"), Some(0));
  assert_eq!(parse_cname_slug("c"), None);
  assert_eq!(parse_cname_slug("d1"), None);

  type DkimCase<'a> = (u8, u64, &'a [u8], &'a str, &'a [u8]);
  let cases: [DkimCase<'_>; 3] = [
    (
      1,
      0,
      &[0x01],
      "s1.c0.dkim.base.example",
      b"v=DKIM1; k=rsa; p=AQ==",
    ),
    (
      2,
      15,
      &[0x01, 0x02],
      "s2.cf.dkim.base.example",
      b"v=DKIM1; k=rsa; p=AQI=",
    ),
    (
      1,
      42,
      &[0x30, 0x82, 0x01, 0x22, 0x30, 0x0d],
      "s1.c2a.dkim.base.example",
      b"v=DKIM1; k=rsa; p=MIIBIjAN",
    ),
  ];

  for (slot, domain_id, key_bytes, expected_owner, expected_txt) in cases {
    let slug = cname_slug(domain_id);
    let rec = match synth_dkim_txt("base.example", &slug, slot, key_bytes) {
      Ok(rec) => rec,
      Err(err) => {
        assert_eq!(format!("{err:?}"), "");
        return;
      }
    };
    assert_eq!(rec.owner_norm, expected_owner);
    assert_eq!(rec.rtype, 16);
    assert_eq!(
      dns_wire::decode_txt(&rec.rdata_wire).as_deref(),
      Ok(expected_txt)
    );
  }

  assert!(matches!(
    synth_dkim_txt("base.example", "c2a", 3, &[0x30]),
    Err(Error::InvalidArgument(_))
  ));
}

#[test]
fn create_zone_and_put_record_enforce_row_validation() {
  block_on(Box::pin(async {
    let plane = plane();
    let tid = tenant(9);
    for bad_zone in ["*.bad.example", "_dmarc.bad.example", "-bad.example"] {
      assert!(
        matches!(
          plane.create_zone(tid, bad_zone, false, 1).await,
          Err(Error::InvalidRow(_))
        ),
        "bad zone {bad_zone} must be rejected"
      );
    }

    let zone = plane
      .create_zone(tid, "valid.example", false, 2)
      .await
      .expect("valid zone");
    assert!(matches!(
      plane
        .put_record(&RecordReq {
          tenant_id: tid,
          zone_id: zone.zone_id,
          owner_name: "outside.other.example",
          rtype: 1,
          ttl: 60,
          rdata_wire: &[198, 51, 100, 1],
          now_ms: 3,
        })
        .await,
      Err(Error::InvalidRow(_))
    ));
    assert!(matches!(
      plane
        .put_record(&RecordReq {
          tenant_id: tid,
          zone_id: zone.zone_id,
          owner_name: "www.valid.example",
          rtype: 1,
          ttl: (i32::MAX as u32).saturating_add(1),
          rdata_wire: &[198, 51, 100, 1],
          now_ms: 4,
        })
        .await,
      Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
      plane
        .put_record(&RecordReq {
          tenant_id: tid,
          zone_id: zone.zone_id,
          owner_name: "www.valid.example",
          rtype: 1,
          ttl: 60,
          rdata_wire: &[198, 51, 100],
          now_ms: 5,
        })
        .await,
      Err(Error::InvalidArgument(_))
    ));
  }));
}
