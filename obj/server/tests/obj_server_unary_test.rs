mod support;

use core::ptr::eq as ptr_eq;
use std::{
  cell::Cell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use anydb_mock_obj::{
  MemObjStore,
  conformance::{verify_obj_store, verify_obj_stream_store, verify_small_obj_limit},
};
use anydb_obj_server::{
  ERR_CORRUPT, ERR_PAYLOAD_TOO_LARGE, ERR_STALE_EPOCH, ERR_VERSION_CONFLICT, FreshGroup, M_PUT,
  OBJ_WIRE_VERSION, ObjRpcServer, PeerObjClient, PutReq, SVC_OBJ, decode_obj_err,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, DeleteCond, ListCursor, ListPageReq, MAX_INFLIGHT_CHUNKS,
  MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPageReq,
  StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{RpcClient, RpcErr};
use support::bulk_peer;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[hio::test]
async fn remote_only_peer_client_passes_conformance() {
  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 4)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = ObjRpcServer::new(ep, backing);
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 5)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let remote_only: PeerObjClient<PlatDriver> = bulk_peer(conn, 0, Duration::from_secs(2));
  verify_obj_store(&remote_only).await.unwrap();
  verify_small_obj_limit(&remote_only).await.unwrap();
  verify_obj_stream_store(&remote_only).await.unwrap();
}

#[hio::test]
async fn remote_rpc_and_local_short_circuit() {
  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = ObjRpcServer::new(ep, backing.clone());
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  // Remote client over hio_quic_plain + hio_rpc.
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let remote: PeerObjClient<PlatDriver, MemObjStore> = bulk_peer(conn, 0, Duration::from_secs(2));

  let key = ObjKey::parse("sst/1/0001.asst").unwrap();
  let meta = remote
    .put(&key, b"0123456789abcdef", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(meta.size_byte, 16);
  // Duplicate IfAbsent rejected with structured ObjErr::AlreadyExists.
  assert!(matches!(
    remote.put(&key, b"dup", PutCond::if_absent()).await,
    Err(ObjErr::AlreadyExists)
  ));
  assert_eq!(remote.get(&key).await.unwrap().data, b"0123456789abcdef");
  assert_eq!(
    remote
      .range_read(&key, RangeSpec { off: 4, len: 6 })
      .await
      .unwrap(),
    b"456789"
  );
  assert_eq!(remote.head(&key).await.unwrap().size_byte, 16);
  assert_eq!(
    remote
      .list_page(&ListPageReq::prefix("sst/1/", 10))
      .await
      .unwrap()
      .item_li
      .len(),
    1
  );
  let before = remote.remote_rpc_cnt();
  let scan = ListPageReq::prefix("sst/1/", 16);
  let page = remote.read_page(ReadPageReq::Scan(&scan)).await.unwrap();
  assert_eq!(page.item_li.len(), 1);
  assert_eq!(page.item_li[0].meta, meta);
  assert_eq!(page.item_li[0].data, b"0123456789abcdef");
  assert!(page.next_cursor.is_none());
  let keys = [ObjKey::parse("sst/1/missing").unwrap(), key.clone()];
  let batch = remote.read_page(ReadPageReq::KeyList(&keys)).await.unwrap();
  assert_eq!(batch.item_li, page.item_li);
  assert_eq!(remote.remote_rpc_cnt() - before, 2);
  assert!(!remote.prefix_empty("sst/1/", None).await.unwrap());
  let cursor = ListCursor::new(key.as_str());
  assert!(remote.prefix_empty("sst/1/", Some(&cursor)).await.unwrap());
  assert_eq!(remote.remote_rpc_cnt() - before, 4);
  assert_eq!(
    remote.fence_epoch("shard-1", Epoch(5)).await.unwrap(),
    Epoch(5)
  );
  assert!(matches!(
    remote.fence_epoch("shard-1", Epoch(3)).await,
    Err(ObjErr::StaleEpoch {
      expected: Epoch(6),
      actual: Epoch(3)
    })
  ));
  assert!(remote.delete(&key, DeleteCond::any()).await.unwrap());
  assert!(remote.prefix_empty("sst/1/", None).await.unwrap());
  assert!(matches!(remote.get(&key).await, Err(ObjErr::NotFound)));
  assert!(remote.remote_rpc_cnt() >= 10);
  assert_eq!(remote.short_circuit_cnt(), 0);

  // Small-object limit enforced on unary put.
  let big_key = ObjKey::parse("sst/big").unwrap();
  let oversized = vec![0xCD_u8; MAX_SMALL_OBJ_BYTE + 1];
  assert!(matches!(
    remote.put(&big_key, &oversized, PutCond::overwrite()).await,
    Err(ObjErr::PayloadTooLarge { .. })
  ));
  assert!(matches!(
    backing.head(&big_key).await,
    Err(ObjErr::NotFound)
  ));

  // Remote client passes full ObjStore + stream conformance (including CAS IfVersion & fence).
  verify_obj_store(&remote).await.unwrap();
  verify_small_obj_limit(&remote).await.unwrap();
  verify_obj_stream_store(&remote).await.unwrap();

  // Local short-circuit bypasses RPC and icode completely.
  let local: PeerObjClient<PlatDriver, MemObjStore> = PeerObjClient::local(backing);
  let k2 = ObjKey::parse("sst/2/local.asst").unwrap();
  let m2 = local
    .put(&k2, b"direct-mem", PutCond::overwrite())
    .await
    .unwrap();
  assert_eq!(local.get(&k2).await.unwrap().data, b"direct-mem");
  assert!(
    !local
      .delete(&k2, DeleteCond::if_version(m2.version.saturating_add(1)))
      .await
      .unwrap()
  );
  assert!(
    local
      .delete(&k2, DeleteCond::if_version(m2.version))
      .await
      .unwrap()
  );
  assert_eq!(local.short_circuit_cnt(), 4);
  assert_eq!(local.remote_rpc_cnt(), 0);
}

#[hio::test]
async fn unknown_put_mode_tags_and_malformed_errors_rejected() {
  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 10)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = ObjRpcServer::new(ep, backing.clone());
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 11)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn);

  for bad_tag in [3_u8, 42, 255] {
    let payload = b"must-not-write";
    let digest = Checksum::crc32c(payload);
    let req = PutReq {
      drive_id: 0,
      wire_ver: OBJ_WIRE_VERSION,
      key: format!("bad/tag-{bad_tag}"),
      data: payload.to_vec(),
      mode: bad_tag,
      expected_version: 0,
      has_fence: false,
      fence_scope: String::new(),
      fence_epoch: 0,
      codec: 0,
      high_entropy_hint: false,
      stream_class: 1,
      checksum_alg: digest.alg.tag(),
      checksum_val: digest.value,
    };
    let res: Result<anydb_obj_server::MetaMsg, RpcErr> = rpc
      .unary(SVC_OBJ, M_PUT, &req, Some(Duration::from_secs(2)))
      .await;
    match res {
      Err(RpcErr::Status { code, msg }) => {
        assert!(
          matches!(decode_obj_err(code, &msg), ObjErr::Protocol(_)),
          "expected Protocol error for tag {bad_tag}"
        );
      }
      other => panic!("expected RpcErr::Status for tag {bad_tag}, got {other:?}"),
    }
  }
  assert!(
    backing
      .list_page(&ListPageReq::prefix("", 100))
      .await
      .unwrap()
      .item_li
      .is_empty()
  );

  // Malformed status payloads must never decode silently to zero.
  for (code, msg) in [
    (ERR_VERSION_CONFLICT, ""),
    (ERR_VERSION_CONFLICT, "abc:2"),
    (ERR_STALE_EPOCH, ""),
    (ERR_STALE_EPOCH, "10"),
    (ERR_STALE_EPOCH, "abc:2"),
    (ERR_STALE_EPOCH, "1:xyz"),
    (ERR_CORRUPT, ""),
    (ERR_CORRUPT, "123"),
    (ERR_CORRUPT, "999999999999:1"),
    (ERR_PAYLOAD_TOO_LARGE, "bad"),
    (9999, "unknown"),
    (0, "zero"),
  ] {
    assert!(
      matches!(decode_obj_err(code, msg), ObjErr::Protocol(_)),
      "code={code} msg={msg:?} must decode to Protocol"
    );
  }
}

#[hio::test]
async fn remote_pagination_and_bounded_streaming_roundtrip() {
  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 20)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = ObjRpcServer::new(ep, backing.clone());
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 21)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let remote: PeerObjClient<PlatDriver, MemObjStore> = bulk_peer(conn, 0, Duration::from_secs(5));
  let local: PeerObjClient<PlatDriver, MemObjStore> = PeerObjClient::local(backing.clone());

  let mut expected = Vec::new();
  for i in 0..17_u32 {
    let name = format!("page/{i:02}");
    remote
      .put(
        &ObjKey::parse(&name).unwrap(),
        name.as_bytes(),
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    expected.push(name);
  }
  for page_size in [1, 2, 5, 17, 64] {
    for (label, cli) in [("remote", &remote), ("local", &local)] {
      let mut got = Vec::new();
      let mut cursor = None;
      loop {
        let page = cli
          .list_page(&ListPageReq {
            prefix: "page/".into(),
            start_after: cursor.clone(),
            limit: page_size,
          })
          .await
          .unwrap();
        got.extend(page.item_li.into_iter().map(|m| m.key.as_str().to_owned()));
        if !page.truncated {
          assert!(page.next_cursor.is_none());
          break;
        }
        cursor = page.next_cursor;
      }
      assert_eq!(got, expected, "{label} page_size={page_size}");
    }
  }

  // Stream 32 chunks (4 MiB total) over hio_rpc with window 8.
  let stream_key = ObjKey::parse("stream/remote.bin").unwrap();
  const CHUNK_LEN: usize = 128 * 1024;
  const CHUNK_CNT: u32 = 32;
  let sent = Cell::new(0_u32);
  let meta = remote
    .put_stream(
      StreamPutInit {
        key: stream_key.clone(),
        cond: PutCond::if_absent(),
        chunk_byte: CHUNK_LEN,
        max_inflight: MAX_INFLIGHT_CHUNKS,
        checksum_alg: ChecksumAlg::Crc32c,
      },
      || {
        let idx = sent.get();
        let next = if idx >= CHUNK_CNT {
          None
        } else {
          sent.set(idx + 1);
          Some(vec![(idx & 0xff) as u8; CHUNK_LEN])
        };
        async move { Ok(next) }
      },
    )
    .await
    .unwrap();
  assert_eq!(meta.size_byte, (CHUNK_LEN as u64) * (CHUNK_CNT as u64));
  assert!(remote.peak_inflight() > 0 && remote.peak_inflight() <= MAX_INFLIGHT_CHUNKS);

  let mut received = 0_u64;
  let mut idx = 0_u32;
  let total = remote
    .get_stream(
      StreamGetReq {
        key: stream_key.clone(),
        range: None,
        chunk_byte: CHUNK_LEN,
        max_inflight: MAX_INFLIGHT_CHUNKS,
      },
      |chunk| {
        assert_eq!(chunk.len(), CHUNK_LEN);
        assert!(chunk.iter().all(|&b| b == (idx & 0xff) as u8));
        received += chunk.len() as u64;
        idx += 1;
        async { Ok(()) }
      },
    )
    .await
    .unwrap();
  assert_eq!(total, (CHUNK_LEN as u64) * (CHUNK_CNT as u64));
  assert_eq!(received, total);

  // Mid-stream cancellation leaves zero committed object.
  let cancel_key = ObjKey::parse("stream/remote-cancel").unwrap();
  let cstep = Cell::new(0_u32);
  let err = remote
    .put_stream(
      StreamPutInit {
        key: cancel_key.clone(),
        cond: PutCond::if_absent(),
        chunk_byte: 1024,
        max_inflight: 4,
        checksum_alg: ChecksumAlg::Crc32c,
      },
      || {
        let s = cstep.get();
        cstep.set(s + 1);
        async move {
          if s < 2 {
            Ok(Some(vec![7_u8; 1024]))
          } else {
            Err(ObjErr::Cancelled)
          }
        }
      },
    )
    .await;
  assert!(matches!(err, Err(ObjErr::Cancelled)));
  assert!(matches!(
    backing.head(&cancel_key).await,
    Err(ObjErr::NotFound)
  ));
}

#[hio::test]
async fn multi_drive_multiplex_and_idem_isolation() {
  let d0 = MemObjStore::new();
  let d1 = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = ObjRpcServer::new_multi(ep, vec![d0.clone(), d1.clone()]).unwrap();
  assert_eq!(srv.drive_cnt(), 2);
  let t0 = srv.drive_idem_table(0).unwrap();
  let t1 = srv.drive_idem_table(1).unwrap();
  assert!(!ptr_eq(t0, t1));
  assert!(srv.drive_idem_table(2).is_none());
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let c0: PeerObjClient<PlatDriver, MemObjStore> =
    bulk_peer(conn.clone(), 0, Duration::from_secs(2));
  let c1: PeerObjClient<PlatDriver, MemObjStore> =
    bulk_peer(conn.clone(), 1, Duration::from_secs(2));
  let c2: PeerObjClient<PlatDriver, MemObjStore> = bulk_peer(conn, 2, Duration::from_secs(2));
  assert_eq!(c0.drive_id(), Some(0));
  assert_eq!(c1.drive_id(), Some(1));
  assert_eq!(c2.drive_id(), Some(2));

  let k = ObjKey::parse("shared/slot-key").unwrap();
  c0.put(&k, b"payload-drive-0", PutCond::if_absent())
    .await
    .unwrap();
  // Same key and IfAbsent on drive 1 must succeed independently and not collide with drive 0 idem/store.
  c1.put(&k, b"payload-drive-1", PutCond::if_absent())
    .await
    .unwrap();

  assert_eq!(c0.get(&k).await.unwrap().data, b"payload-drive-0");
  assert_eq!(c1.get(&k).await.unwrap().data, b"payload-drive-1");
  assert_eq!(d0.get(&k).await.unwrap().data, b"payload-drive-0");
  assert_eq!(d1.get(&k).await.unwrap().data, b"payload-drive-1");

  // Unknown drive_id returns structured error instead of silently hitting drive 0.
  let missing_drive_err = c2.get(&k).await.unwrap_err();
  assert!(
    matches!(missing_drive_err, ObjErr::InvalidArg(ref msg) if msg.contains("unknown obj drive_id 2")),
    "unexpected error for unmounted drive_id 2: {missing_drive_err:?}"
  );

  // Streaming put/get also routes independently by drive_id over the shared connection.
  let sk = ObjKey::parse("stream/drive-test.bin").unwrap();
  for (drive_id, client, byte) in [(0_u16, &c0, 0x11_u8), (1_u16, &c1, 0x22_u8)] {
    let sent = Cell::new(0_u8);
    let meta = client
      .put_stream(
        StreamPutInit {
          key: sk.clone(),
          cond: PutCond::if_absent(),
          chunk_byte: 4096,
          max_inflight: 4,
          checksum_alg: ChecksumAlg::Crc32c,
        },
        || {
          let n = sent.get();
          sent.set(n + 1);
          async move {
            if n < 3 {
              Ok(Some(vec![byte; 4096]))
            } else {
              Ok(None)
            }
          }
        },
      )
      .await
      .unwrap();
    assert_eq!(meta.size_byte, 12288, "drive {drive_id}");
  }
  let mut got0 = Vec::new();
  c0.get_stream(
    StreamGetReq {
      key: sk.clone(),
      range: None,
      chunk_byte: 4096,
      max_inflight: 4,
    },
    |chunk| {
      got0.extend_from_slice(&chunk);
      async { Ok(()) }
    },
  )
  .await
  .unwrap();
  assert_eq!(got0, vec![0x11_u8; 12288]);

  let mut got1 = Vec::new();
  c1.get_stream(
    StreamGetReq {
      key: sk,
      range: None,
      chunk_byte: 4096,
      max_inflight: 4,
    },
    |chunk| {
      got1.extend_from_slice(&chunk);
      async { Ok(()) }
    },
  )
  .await
  .unwrap();
  assert_eq!(got1, vec![0x22_u8; 12288]);
}

#[hio::test]
async fn multi_client_same_drive_idem_keys_do_not_collide() {
  let d0 = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = ObjRpcServer::new(ep, d0.clone());
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let client_a: PeerObjClient<PlatDriver, MemObjStore> =
    bulk_peer(conn.clone(), 0, Duration::from_secs(2));
  let client_b: PeerObjClient<PlatDriver, MemObjStore> = bulk_peer(conn, 0, Duration::from_secs(2));

  let ka = ObjKey::parse("clients/a").unwrap();
  let kb = ObjKey::parse("clients/b").unwrap();
  client_a
    .put(&ka, b"from-a", PutCond::if_absent())
    .await
    .unwrap();
  client_b
    .put(&kb, b"from-b", PutCond::if_absent())
    .await
    .unwrap();

  assert_eq!(d0.get(&ka).await.unwrap().data, b"from-a");
  assert_eq!(d0.get(&kb).await.unwrap().data, b"from-b");
}

#[hio::test]
async fn deferred_pool_slot_and_describe_drives_route_cleanly() {
  use anydb_obj_server::{POOL_DRIVE_ID, PoolSlotHandle};

  let d0 = MemObjStore::new();
  let d1 = MemObjStore::new();
  let pool_store = MemObjStore::new();
  let u0 = [0x10_u8; 16];
  let u1 = [0x20_u8; 16];
  let pool_handle = PoolSlotHandle::new();

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let group = FreshGroup {
    ec_k: 3,
    ec_m: 3,
    members: vec![
      "127.0.0.1:1".into(),
      "127.0.0.1:2".into(),
      "127.0.0.1:3".into(),
    ],
  };
  let srv = ObjRpcServer::new_multi_with_pool_handle(
    ep,
    vec![(d0.clone(), u0), (d1.clone(), u1)],
    pool_handle.clone(),
  )
  .unwrap()
  .with_fresh_mount(Some(group.clone()));
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let pool_cli: PeerObjClient<PlatDriver, MemObjStore> =
    bulk_peer(conn.clone(), POOL_DRIVE_ID, Duration::from_secs(2));
  assert_eq!(pool_cli.drive_id(), Some(POOL_DRIVE_ID));
  let c0: PeerObjClient<PlatDriver, MemObjStore> =
    bulk_peer(conn.clone(), 0, Duration::from_secs(2));
  let c1: PeerObjClient<PlatDriver, MemObjStore> = bulk_peer(conn, 1, Duration::from_secs(2));

  // Before pool publication: describe_drives reports mounted UUIDs with pool_ready=false,
  // pool requests fail cleanly, while physical drives 0/1 are already reachable.
  assert_eq!(c0.freshly_mounted_volumes(&group).await.unwrap(), [u0, u1]);
  let mut changed = group.clone();
  changed.ec_k = 4;
  changed.ec_m = 2;
  assert!(
    c0.freshly_mounted_volumes(&changed)
      .await
      .unwrap()
      .is_empty()
  );
  changed = group.clone();
  changed.members[2] = "127.0.0.1:4".into();
  assert!(
    c0.freshly_mounted_volumes(&changed)
      .await
      .unwrap()
      .is_empty()
  );
  let desc_before = pool_cli.describe_drives().await.unwrap();
  assert!(!desc_before.pool_ready);
  assert_eq!(desc_before.drive_li.len(), 2);
  assert_eq!(desc_before.drive_li[0].drive_id, 0);
  assert_eq!(desc_before.drive_li[0].vol_uuid, u0);
  assert_eq!(desc_before.drive_li[1].drive_id, 1);
  assert_eq!(desc_before.drive_li[1].vol_uuid, u1);

  let k = ObjKey::parse("pool/key").unwrap();
  assert!(matches!(
    pool_cli.put(&k, b"early", PutCond::overwrite()).await,
    Err(ObjErr::Backend(_))
  ));
  c0.put(&k, b"raw-0", PutCond::overwrite()).await.unwrap();
  c1.put(&k, b"raw-1", PutCond::overwrite()).await.unwrap();

  // After pool publication: pool_cli routes to pool_store without touching drives 0/1.
  pool_handle.set_pool(pool_store.clone());
  assert!(c0.freshly_mounted_volumes(&group).await.unwrap().is_empty());
  let desc_after = pool_cli.describe_drives().await.unwrap();
  assert!(desc_after.pool_ready);

  pool_cli
    .put(&k, b"pool-val", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(pool_store.get(&k).await.unwrap().data, b"pool-val");
  assert_eq!(d0.get(&k).await.unwrap().data, b"raw-0");
  assert_eq!(d1.get(&k).await.unwrap().data, b"raw-1");
}

#[hio::test]
async fn r2l5_08_removes_list_prefix_and_rejects_limit_overflow() {
  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = ObjRpcServer::new(ep, backing);
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn.clone());
  let raw_err = rpc
    .unary::<_, Vec<u8>>(
      SVC_OBJ,
      6,
      &(0_u16, String::new(), 10_u32),
      Some(Duration::from_secs(2)),
    )
    .await
    .unwrap_err();
  assert!(format!("{raw_err:?}").contains("unknown obj method 6"));

  let remote: PeerObjClient<PlatDriver> = bulk_peer(conn, 0, Duration::from_secs(2));
  let overflow = ListPageReq::prefix("p/", (u32::MAX as usize) + 1);
  assert!(matches!(
    remote.list_page(&overflow).await,
    Err(ObjErr::InvalidArg(_))
  ));
}
