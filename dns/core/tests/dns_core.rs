//! Integration tests for the authoritative DNS control plane.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::net::Ipv6Addr;

use anydb_dns_core::{
  BASE_SCOPE_PRIVATE, BASE_SCOPE_SUBTREE, DnsEngineAdapter, DnsPlane, Error, RecordReq,
  SynthRecord, cname_slug, explicit_first, synth_dkim_txt, synth_fcrdns, synth_mx, synth_spf,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_type::{EngineId, TableId, TenantId};
use anydb_spi_tenant::{EngineAdapterSpi, EngineHub, SysRowCursor, SysScanReq, SysTableSpi, TableError, sys_table_id};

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
  block_on(async {
    let plane = plane();
    let tenant_a = tenant(10);
    let tenant_b = tenant(20);
    let zone_a = plane
      .create_zone(tenant_a, "Example.COM.", false, 1)
      .await
      .expect("zone a");
    assert_eq!(zone_a.zone_norm, "example.com");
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
  });
}

#[test]
fn system_zone_is_root_only_and_records_are_explicit_first() {
  block_on(async {
    let plane = plane();
    let non_root = tenant(2);
    let denied = plane.create_zone(non_root, "ip6.arpa", true, 1).await;
    assert!(matches!(denied, Err(Error::PermissionDenied)));
    let root = tenant(1);
    let system_zone = plane
      .create_zone(root, "ip6.arpa", true, 2)
      .await
      .expect("root system zone");
    assert_eq!(system_zone.zone_kind, anydb_dns_core::ZONE_SYSTEM);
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
    let explicit = vec![anydb_dns_core::RecordRecord {
      record_id: 7,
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
  });
}

#[test]
fn cname_base_multi_level_inheritance_and_locking() {
  block_on(async {
    let plane = plane();
    let root = tenant(1);
    let parent = tenant(2);
    let child = tenant(3);
    let grandchild = tenant(4);
    let root_base = plane
      .init_root_cname_base("base.example", 1)
      .await
      .expect("root base");
    assert_eq!(root_base.base_id, 1);
    assert!(root_base.is_root_ptr_base);
    assert!(root_base.ns_verified);
    let again = plane
      .init_root_cname_base("base.example", 2)
      .await
      .expect("idempotent root base");
    assert_eq!(again.base_id, 1);
    let parent_base = plane
      .create_cname_base(parent, "brand.example", BASE_SCOPE_SUBTREE, false, 3)
      .await
      .expect("parent base");
    assert!(!parent_base.ns_verified);
    let before_verified = plane
      .resolve_cname_base(grandchild, &[root, parent, child, grandchild], None)
      .await
      .expect("resolve");
    assert_eq!(before_verified.expect("root inherited").base_id, 1);
    let parent_base = plane
      .verify_cname_base(parent, parent_base.base_id, 4)
      .await
      .expect("verify parent base");
    assert!(parent_base.inheritable());
    let child_base = plane
      .create_cname_base(child, "child.example", BASE_SCOPE_PRIVATE, false, 5)
      .await
      .expect("child base");
    let child_base = plane
      .verify_cname_base(child, child_base.base_id, 6)
      .await
      .expect("verify child base");
    let own = plane
      .resolve_cname_base(child, &[root, parent, child], None)
      .await
      .expect("resolve child")
      .expect("own base");
    assert_eq!(own.base_id, child_base.base_id);
    let inherited = plane
      .resolve_cname_base(grandchild, &[root, parent, child, grandchild], None)
      .await
      .expect("resolve grandchild")
      .expect("parent base");
    assert_eq!(inherited.base_id, parent_base.base_id);
    let parent_base2 = plane
      .create_cname_base(parent, "brand2.example", BASE_SCOPE_SUBTREE, false, 7)
      .await
      .expect("second parent base");
    let parent_base2 = plane
      .verify_cname_base(parent, parent_base2.base_id, 8)
      .await
      .expect("verify second base");
    let locked = plane
      .resolve_cname_base(
        grandchild,
        &[root, parent, child, grandchild],
        Some(parent_base.base_id),
      )
      .await
      .expect("explicit locked base")
      .expect("pinned base");
    assert_eq!(locked.base_id, parent_base.base_id);
    assert_ne!(locked.base_id, parent_base2.base_id);
    let dup = plane
      .create_cname_base(tenant(9), "brand.example", BASE_SCOPE_SUBTREE, false, 9)
      .await;
    assert!(matches!(dup, Err(Error::Conflict)));
    let root_base_denied = plane
      .create_cname_base(parent, "other-root.example", BASE_SCOPE_SUBTREE, true, 10)
      .await;
    assert!(matches!(root_base_denied, Err(Error::PermissionDenied)));
    let deleted = plane
      .delete_cname_base(parent, parent_base.base_id)
      .await
      .expect("delete base");
    assert!(deleted);
    let recreated = plane
      .create_cname_base(tenant(9), "brand.example", BASE_SCOPE_SUBTREE, false, 11)
      .await
      .expect("recreate after release");
    assert_eq!(recreated.base_domain_norm, "brand.example");
  });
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
  let dkim_text =
    String::from_utf8(dns_wire::decode_txt(&dkim.rdata_wire).expect("txt")).expect("utf8");
  assert!(dkim_text.contains("v=DKIM1"));
  assert!(dkim_text.contains("p=010203"));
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
fn cascade_purge_releases_global_keys_and_projection_registers_tables() {
  block_on(async {
    let plane = plane();
    let tenant_id = tenant(5);
    let zone = plane
      .create_zone(tenant_id, "retire.example", false, 1)
      .await
      .expect("zone");
    let base = plane
      .create_cname_base(
        tenant_id,
        "retire-base.example",
        BASE_SCOPE_SUBTREE,
        false,
        1,
      )
      .await
      .expect("base");
    let removed = plane
      .cascade_purge_tenant(tenant_id)
      .await
      .expect("cascade purge");
    assert!(removed >= 4);
    assert!(
      plane
        .get_zone(tenant_id, zone.zone_id)
        .await
        .expect("get zone")
        .is_none()
    );
    assert!(
      plane
        .get_cname_base(tenant_id, base.base_id)
        .await
        .expect("get base")
        .is_none()
    );
    let next = tenant(6);
    plane
      .create_zone(next, "retire.example", false, 2)
      .await
      .expect("zone after purge");
    plane
      .create_cname_base(next, "retire-base.example", BASE_SCOPE_SUBTREE, false, 2)
      .await
      .expect("base after purge");
    for table_raw in [16u16, 17, 18] {
      let table = TableId::new(u64::from(table_raw));
      let mut cursor = plane
        .scan_stream(SysScanReq::new(table, tenant_id))
        .await
        .expect("dns table registered");
      let _ = cursor.next().await.expect("next");
    }
    let missing = plane
      .scan_stream(SysScanReq::new(sys_table_id::PRINCIPAL, tenant_id))
      .await;
    assert!(matches!(missing, Err(TableError::TableNotFound)));
  });
}

#[test]
fn dns_engine_adapter_validates_and_registers() {
  assert_eq!(EngineId::DNS.get(), 8);
  assert!(<DnsEngineAdapter as EngineAdapterSpi>::validate_resource_name("zone.example").is_ok());
  assert!(<DnsEngineAdapter as EngineAdapterSpi>::validate_resource_name("").is_err());
  assert!(<DnsEngineAdapter as EngineAdapterSpi>::parse_config(b"").is_err());
  assert!(<DnsEngineAdapter as EngineAdapterSpi>::parse_config(b"v1").is_ok());
  let hub = EngineHub::new(DnsEngineAdapter);
  assert!(hub.is_registered(EngineId::DNS));
  let _ = plane();
}
