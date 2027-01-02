//! Unit and contract tests for `FD2_08` (ADSF v2 two-level virtual buckets) and `FD2_16` (dual-stack IPv6 endpoints).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6};

use anydb_cluster_topo::{
  ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP, ADSF_V2_HEADER_LEN, ADSF_V2_MAX_SHARDS, AdsfV2Header,
  DEFAULT_VIRTUAL_SHARD_CNT, DUAL_STACK_ENDPOINT_LEN, DualStackEndpoint, HashAlgId,
  ROUTE_ALG_ADSF_V2, ROUTE_ALG_MEMENTO_V1, TOPO_WITNESS_BLOB_MAGIC, TopoDrainMember,
  TopoDrainPhase, TopoDrainSnapshot, TopoErr, TopoIncarnationHwm, TopoWitnessBlob,
  VirtualBucketMap, WireEndpoint, WireIp, WireTopoSnapshot, decode_endpoint_set_v2,
  encode_endpoint_set_v2, from_dual_stack_endpoint_li, from_wire_endpoint_li,
  normalize_socket_addr, to_dual_stack_endpoint_li, validate_shard_format,
};
use anydb_spi_type::{
  MAX_NODE_ENDPOINTS, NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask, ShardId,
};

#[test]
fn fd2_08_adsf_v2_header_roundtrip_and_strict_rejections() {
  let hdr = AdsfV2Header::new_two_level(DEFAULT_VIRTUAL_SHARD_CNT, 0xDEAD_BEEF_1234_5678).unwrap();
  assert_eq!(hdr.route_alg_ver, ROUTE_ALG_ADSF_V2);
  assert_eq!(hdr.bucket_bits, 12);
  assert_eq!(hdr.hash_alg, HashAlgId::Ihash64);
  assert_eq!(hdr.incompat_flags, ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP);

  let raw = hdr.encode().unwrap();
  assert_eq!(raw.len(), ADSF_V2_HEADER_LEN);
  assert_eq!(&raw[0..4], b"ADSF");
  assert_eq!(AdsfV2Header::decode(&raw).unwrap(), hdr);

  // Unknown compat_flags are ignored cleanly by readers.
  let compat_hdr = AdsfV2Header {
    compat_flags: 0x00FF_0000,
    ..hdr
  };
  let compat_raw = compat_hdr.encode().unwrap();
  assert_eq!(AdsfV2Header::decode(&compat_raw).unwrap(), compat_hdr);

  // Unknown incompat_flags must fail closed.
  let bad_incompat = AdsfV2Header {
    incompat_flags: ADSF_INCOMPAT_TWO_LEVEL_BUCKET_MAP | (1 << 31),
    ..hdr
  };
  assert_eq!(
    bad_incompat.encode().unwrap_err(),
    TopoErr::Codec("unsupported ADSF v2 incompat_flags")
  );

  // Corrupt magic, version, checksum, reserved bytes, and truncated buffer must fail closed.
  assert_eq!(
    AdsfV2Header::decode(&raw[..47]).unwrap_err(),
    TopoErr::Codec("invalid ADSF v2 header length")
  );
  let mut bad_magic = raw;
  bad_magic[0] = b'X';
  assert_eq!(
    AdsfV2Header::decode(&bad_magic).unwrap_err(),
    TopoErr::Codec("invalid ADSF v2 magic")
  );
  let mut bad_ver = raw;
  bad_ver[4..6].copy_from_slice(&1_u16.to_le_bytes());
  assert_eq!(
    AdsfV2Header::decode(&bad_ver).unwrap_err(),
    TopoErr::Codec("unsupported ADSF format version")
  );
  let mut bad_res = raw;
  bad_res[10] = 1;
  assert_eq!(
    AdsfV2Header::decode(&bad_res).unwrap_err(),
    TopoErr::Codec("non-zero reserved bytes in ADSF v2 header")
  );
  let mut bad_crc = raw;
  bad_crc[20] ^= 0x55;
  assert_eq!(
    AdsfV2Header::decode(&bad_crc).unwrap_err(),
    TopoErr::Codec("ADSF v2 header checksum mismatch")
  );
  assert_eq!(
    AdsfV2Header {
      route_alg_ver: ROUTE_ALG_MEMENTO_V1,
      ..hdr
    }
    .validate()
    .unwrap_err(),
    TopoErr::Codec("ADSF v2 two-level bit requires ROUTE_ALG_ADSF_V2")
  );
  assert_eq!(
    AdsfV2Header::new_two_level(0, 1).unwrap_err(),
    TopoErr::Codec("ADSF v2 shard_count exceeds virtual buckets")
  );
  assert_eq!(
    AdsfV2Header::new_two_level(4097, 1).unwrap_err(),
    TopoErr::Codec("ADSF v2 shard_count exceeds virtual buckets")
  );
}

#[test]
fn fd2_08_virtual_bucket_map_folding_and_1_to_2_split_locality() {
  let mut map = VirtualBucketMap::default_folded(64, 0xCAFE_BABE_0000_0001).unwrap();
  assert_eq!(map.bucket_count(), 4096);
  assert_eq!(map.shard_count(), 64);

  // Every folded physical shard starts with exactly 4096 / 64 = 64 virtual buckets.
  let mut counts = [0_usize; 64];
  for b in 0..map.bucket_count() {
    let sid = map.shard_for_bucket(b).unwrap().0 as usize;
    counts[sid] += 1;
  }
  assert!(counts.iter().all(|&c| c == 64));

  // Colocation keys route identically to their shard slice.
  let row_a = b"s\x08tenant_1\x01tbl_a";
  let row_b = b"s\x08tenant_1\x02idx_b";
  assert_eq!(
    map.shard_for_key(row_a).unwrap(),
    map.shard_for_key(b"tenant_1").unwrap()
  );
  assert_eq!(
    map.shard_for_key(row_b).unwrap(),
    map.shard_for_key(b"tenant_1").unwrap()
  );

  // Snapshot bucket owners before splitting shard 3 -> shard 64.
  let before: Vec<ShardId> = (0..map.bucket_count())
    .map(|b| map.shard_for_bucket(b).unwrap())
    .collect();
  let moved = map.split_shard(ShardId(3), ShardId(64)).unwrap();
  assert_eq!(moved, 32);
  assert_eq!(map.shard_count(), 65);
  assert_eq!(map.header().generation, 2);

  let mut moved_from_3 = 0_usize;
  for (b, &old_sid) in before.iter().enumerate() {
    let new_sid = map.shard_for_bucket(b as u32).unwrap();
    if old_sid == ShardId(3) {
      if new_sid == ShardId(64) {
        moved_from_3 += 1;
      } else {
        assert_eq!(new_sid, ShardId(3));
      }
    } else {
      assert_eq!(
        new_sid, old_sid,
        "unrelated bucket {b} migrated during shard 3 split"
      );
    }
  }
  assert_eq!(moved_from_3, 32);

  let encoded = map.encode().unwrap();
  assert_eq!(encoded.len(), ADSF_V2_HEADER_LEN + 4096 * 2);
  assert_eq!(VirtualBucketMap::decode(&encoded).unwrap(), map);

  // Corrupting a bucket entry past bucket_count or truncating fails closed.
  let mut bad_entry = encoded.clone();
  bad_entry[ADSF_V2_HEADER_LEN..ADSF_V2_HEADER_LEN + 2].copy_from_slice(&5000_u16.to_le_bytes());
  assert_eq!(
    VirtualBucketMap::decode(&bad_entry).unwrap_err(),
    TopoErr::Codec("ADSF v2 bucket entry exceeds bucket space")
  );
  assert_eq!(
    VirtualBucketMap::decode(&encoded[..encoded.len() - 2]).unwrap_err(),
    TopoErr::Codec("invalid ADSF v2 bucket map length")
  );

  // Header with route_alg_ver=MEMENTO_V1 and incompat_flags=0 must be rejected by VirtualBucketMap::decode.
  let legacy_hdr = AdsfV2Header {
    route_alg_ver: ROUTE_ALG_MEMENTO_V1,
    incompat_flags: 0,
    ..*map.header()
  };
  let mut bad_map_hdr = encoded;
  bad_map_hdr[..ADSF_V2_HEADER_LEN].copy_from_slice(&legacy_hdr.encode().unwrap());
  assert_eq!(
    VirtualBucketMap::decode(&bad_map_hdr).unwrap_err(),
    TopoErr::Codec("ADSF v2 bucket map requires ROUTE_ALG_ADSF_V2 and two-level incompat flag")
  );
}

#[test]
fn fd2_16_dual_stack_endpoint_v2_canonical_roundtrip_and_rejects() {
  let ep_v4 = NodeEndpoint::new(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 20, 30, 40)), 9001),
    NetClass::Private,
    PlaneMask::CONTROL | PlaneMask::DATA,
    1,
    150,
  )
  .unwrap();
  let ep_v6 = NodeEndpoint::new(
    SocketAddr::V6(SocketAddrV6::new(
      Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 0, 0, 0, 9),
      9002,
      7,
      3,
    )),
    NetClass::Public,
    PlaneMask::BULK,
    2,
    250,
  )
  .unwrap();
  let set = NodeEndpointSet::new([ep_v4, ep_v6]).unwrap();

  let encoded = encode_endpoint_set_v2(&set);
  assert_eq!(encoded.len(), 1 + 2 * DUAL_STACK_ENDPOINT_LEN);
  let decoded = decode_endpoint_set_v2(&encoded).unwrap();
  assert_eq!(decoded, set);

  // IPv4-mapped IPv6 (`::ffff:10.20.30.40`) canonicalizes to IPv4 and collides with raw IPv4.
  let mapped_ep = NodeEndpoint::new(
    SocketAddr::new(
      IpAddr::V6(Ipv4Addr::new(10, 20, 30, 40).to_ipv6_mapped()),
      9001,
    ),
    NetClass::Public,
    PlaneMask::BULK,
    0,
    100,
  )
  .unwrap();
  let mut dup_raw = Vec::with_capacity(1 + 2 * DUAL_STACK_ENDPOINT_LEN);
  dup_raw.push(2);
  let mut buf = [0_u8; DUAL_STACK_ENDPOINT_LEN];
  DualStackEndpoint::from_node_endpoint(&ep_v4).encode_into(&mut buf);
  dup_raw.extend_from_slice(&buf);
  DualStackEndpoint::from_node_endpoint(&mapped_ep).encode_into(&mut buf);
  dup_raw.extend_from_slice(&buf);
  assert_eq!(
    decode_endpoint_set_v2(&dup_raw).unwrap_err(),
    TopoErr::Codec("invalid endpoint set")
  );

  // Non-zero flags or non-zero scope_id on IPv4-mapped endpoint must fail closed.
  let mut bad_flags = DualStackEndpoint::from_node_endpoint(&ep_v4);
  bad_flags.flags = 1;
  assert_eq!(
    bad_flags.to_node_endpoint().unwrap_err(),
    TopoErr::Codec("unknown dual-stack endpoint flags")
  );
  let mut bad_scope = DualStackEndpoint::from_node_endpoint(&ep_v4);
  bad_scope.scope_id = 4;
  assert_eq!(
    bad_scope.to_node_endpoint().unwrap_err(),
    TopoErr::Codec("non-zero flowinfo or scope_id on IPv4-mapped endpoint")
  );

  // Empty, > MAX_NODE_ENDPOINTS, and trailing bytes are rejected.
  assert_eq!(
    decode_endpoint_set_v2(&[]).unwrap_err(),
    TopoErr::Codec("empty DualStackEndpointSet buffer")
  );
  assert_eq!(
    decode_endpoint_set_v2(&[(MAX_NODE_ENDPOINTS + 1) as u8]).unwrap_err(),
    TopoErr::Codec("invalid DualStackEndpointSet count")
  );
  let mut trailing = encoded;
  trailing.push(0);
  assert_eq!(
    decode_endpoint_set_v2(&trailing).unwrap_err(),
    TopoErr::Codec("invalid DualStackEndpointSet length")
  );

  // Lowered TopoWitnessBlob encodes and decodes cleanly without ANYDRAIN sniffing.
  let blob = TopoWitnessBlob {
    shard_count: DEFAULT_VIRTUAL_SHARD_CNT,
    route_alg_ver: ROUTE_ALG_ADSF_V2,
    snap: WireTopoSnapshot::default(),
    hwm_li: vec![TopoIncarnationHwm { node_id: 1, hwm: 9 }],
    retired_li: vec![(3, 1, 5)],
    drain: Some(TopoDrainSnapshot {
      batch_id: 42,
      deadline_ms: 99_000,
      phase: TopoDrainPhase::Pending,
      fail_reason: String::new(),
      member_li: vec![TopoDrainMember {
        node_id: 1,
        incarnation: 9,
        acked: true,
        flushed_ok: true,
        err: String::new(),
      }],
    }),
  };
  let blob_bytes = icode::encode(&blob);
  assert_eq!(icode::decode::<TopoWitnessBlob>(&blob_bytes).unwrap(), blob);

  let framed = blob.encode_frame().unwrap();
  assert_eq!(&framed[..4], b"TOPO");
  assert_eq!(TopoWitnessBlob::decode_frame(&framed).unwrap(), blob);

  let mut bad_hdr = framed.clone();
  bad_hdr[20] ^= 0x01;
  assert!(TopoWitnessBlob::decode_frame(&bad_hdr).is_err());

  let mut bad_body = framed.clone();
  let last = bad_body.len() - 1;
  bad_body[last] ^= 0x01;
  assert!(TopoWitnessBlob::decode_frame(&bad_body).is_err());

  let mut with_tail = framed;
  with_tail.push(0);
  assert!(TopoWitnessBlob::decode_frame(&with_tail).is_err());
}

#[test]
fn fd2_08_validate_shard_format_and_witness_blob_bounds() {
  assert!(validate_shard_format(1, ROUTE_ALG_MEMENTO_V1).is_ok());
  assert!(validate_shard_format(ADSF_V2_MAX_SHARDS, ROUTE_ALG_ADSF_V2).is_ok());
  assert!(validate_shard_format(ADSF_V2_MAX_SHARDS + 1, ROUTE_ALG_MEMENTO_V1).is_ok());
  assert_eq!(
    validate_shard_format(0, ROUTE_ALG_ADSF_V2).unwrap_err(),
    TopoErr::Codec("shard_count must be greater than zero")
  );
  assert_eq!(
    validate_shard_format(ADSF_V2_MAX_SHARDS + 1, ROUTE_ALG_ADSF_V2).unwrap_err(),
    TopoErr::Codec("ADSF v2 shard_count exceeds max virtual buckets")
  );
  assert_eq!(
    validate_shard_format(64, 99).unwrap_err(),
    TopoErr::Codec("unsupported route_alg_ver")
  );

  let bad_alg_blob = TopoWitnessBlob {
    shard_count: DEFAULT_VIRTUAL_SHARD_CNT,
    route_alg_ver: 99,
    snap: WireTopoSnapshot::default(),
    hwm_li: Vec::new(),
    retired_li: Vec::new(),
    drain: None,
  };
  assert_eq!(
    bad_alg_blob.encode_frame().unwrap_err(),
    TopoErr::Codec("unsupported route_alg_ver")
  );
  let valid_blob = TopoWitnessBlob {
    route_alg_ver: ROUTE_ALG_ADSF_V2,
    ..bad_alg_blob
  };
  let framed = valid_blob.encode_frame().unwrap();
  assert_eq!(&framed[..4], &TOPO_WITNESS_BLOB_MAGIC);
  // Flip unknown incompat bit (bit 15) in AnyFrame header; decode_frame must fail closed.
  let mut bad_incompat = framed;
  bad_incompat[10] ^= 0x80;
  assert!(TopoWitnessBlob::decode_frame(&bad_incompat).is_err());
}

#[test]
fn fd2_16_dual_stack_ipv6_normalization_and_wire_endpoint_canonicalization() {
  let v4_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 10)), 8080);
  let mapped_v6_addr = SocketAddr::new(
    IpAddr::V6(Ipv4Addr::new(192, 0, 2, 10).to_ipv6_mapped()),
    8080,
  );
  let native_v6_addr = SocketAddr::V6(SocketAddrV6::new(
    Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0x42),
    8443,
    0,
    0,
  ));
  assert_eq!(normalize_socket_addr(mapped_v6_addr), v4_addr);
  assert_eq!(normalize_socket_addr(native_v6_addr), native_v6_addr);

  assert_eq!(
    DualStackEndpoint::parse_dual_stack_addr("[::ffff:192.0.2.10]:8080").unwrap(),
    v4_addr
  );
  assert_eq!(
    DualStackEndpoint::parse_dual_stack_addr("192.0.2.10:8080").unwrap(),
    v4_addr
  );
  assert_eq!(
    DualStackEndpoint::parse_dual_stack_addr("[2001:db8::42]:8443").unwrap(),
    native_v6_addr
  );
  assert!(DualStackEndpoint::parse_dual_stack_addr("not-an-endpoint").is_err());

  let ep_v4 = NodeEndpoint::new(
    v4_addr,
    NetClass::Private,
    PlaneMask::CONTROL | PlaneMask::DATA,
    0,
    100,
  )
  .unwrap();
  let ep_v6 = NodeEndpoint::new(native_v6_addr, NetClass::Public, PlaneMask::BULK, 1, 200).unwrap();
  let set = NodeEndpointSet::new([ep_v4, ep_v6]).unwrap();

  let ds_li = to_dual_stack_endpoint_li(&set);
  assert_eq!(ds_li.len(), 2);
  assert_eq!(ds_li[0].format_dual_stack(), "[::ffff:192.0.2.10]:8080");
  assert_eq!(ds_li[1].format_dual_stack(), "[2001:db8::42]:8443");
  assert_eq!(from_dual_stack_endpoint_li(ds_li).unwrap(), set);

  // Legacy WireEndpoint with IPv4-mapped IPv6 must normalize identically and reject bad scope_id.
  let wire_mapped = WireEndpoint {
    addr: WireIp::V6 {
      ip: Ipv4Addr::new(192, 0, 2, 10).to_ipv6_mapped().octets(),
      port: 8080,
      flowinfo: 0,
      scope_id: 0,
    },
    net_class: NetClass::Private.raw(),
    plane: (PlaneMask::CONTROL | PlaneMask::DATA).raw(),
    nic_group: 0,
    weight: 100,
  };
  let restored = from_wire_endpoint_li(vec![wire_mapped]).unwrap();
  assert_eq!(restored.as_slice()[0].addr, v4_addr);

  let bad_wire_mapped = WireEndpoint {
    addr: WireIp::V6 {
      ip: Ipv4Addr::new(192, 0, 2, 10).to_ipv6_mapped().octets(),
      port: 8080,
      flowinfo: 0,
      scope_id: 9,
    },
    ..wire_mapped
  };
  assert_eq!(
    from_wire_endpoint_li(vec![bad_wire_mapped]).unwrap_err(),
    TopoErr::Codec("non-zero flowinfo or scope_id on IPv4-mapped endpoint")
  );
}

#[test]
fn gv9_37_virtual_bucket_map_rejects_non_contiguous_split_and_sparse_decode() {
  let mut map = VirtualBucketMap::default_folded(8, 0xDEAD_BEEF_0000_0002).unwrap();

  // Non-contiguous split targets and out-of-range source shards must fail closed.
  assert_eq!(
    map.split_shard(ShardId(0), ShardId(10)).unwrap_err(),
    TopoErr::InvalidOverride("split destination shard must equal current shard_count")
  );
  assert_eq!(
    map.split_shard(ShardId(0), ShardId(7)).unwrap_err(),
    TopoErr::InvalidOverride("split destination shard must equal current shard_count")
  );
  assert_eq!(
    map.split_shard(ShardId(8), ShardId(8)).unwrap_err(),
    TopoErr::InvalidOverride("split source shard does not exist")
  );
  assert_eq!(map.shard_count(), 8);

  // Hand-crafted wire map with shard_count=4 containing {0, 1, 2, 10} (sparse gap, 10 < 4096)
  // must be rejected by decode instead of bypassing dense BucketTable bounds.
  let sparse_src = VirtualBucketMap::default_folded(4, 0xDEAD_BEEF_0000_0003).unwrap();
  let mut raw = sparse_src.encode().unwrap();
  let mut replaced = false;
  for chunk in raw[ADSF_V2_HEADER_LEN..].as_chunks_mut::<2>().0 {
    if u16::from_le_bytes(*chunk) == 3 {
      *chunk = 10_u16.to_le_bytes();
      replaced = true;
    }
  }
  assert!(replaced);
  assert_eq!(
    VirtualBucketMap::decode(&raw).unwrap_err(),
    TopoErr::Codec("ADSF v2 bucket entry exceeds shard_count")
  );
}
