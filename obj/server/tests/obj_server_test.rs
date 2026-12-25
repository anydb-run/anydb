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
  ERR_CORRUPT, ERR_PAYLOAD_TOO_LARGE, ERR_STALE_EPOCH, ERR_VERSION_CONFLICT, M_PUT,
  OBJ_WIRE_VERSION, ObjRpcServer, PeerObjClient, PutReq, SVC_OBJ, decode_obj_err,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ListPageReq, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{RpcClient, RpcErr};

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
  let remote_only: PeerObjClient<PlatDriver> =
    PeerObjClient::remote(RpcClient::new(conn), Duration::from_secs(2));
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
  let remote: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote(RpcClient::new(conn), Duration::from_secs(2));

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
      .list_page(&anydb_spi_obj::ListPageReq::prefix("sst/1/", 10))
      .await
      .unwrap()
      .item_li
      .len(),
    1
  );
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
  assert!(remote.delete(&key).await.unwrap());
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
  local
    .put(&k2, b"direct-mem", PutCond::overwrite())
    .await
    .unwrap();
  assert_eq!(local.get(&k2).await.unwrap().data, b"direct-mem");
  assert_eq!(local.short_circuit_cnt(), 2);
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
      .list_page(&anydb_spi_obj::ListPageReq::prefix("", 100))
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
  let remote: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote(RpcClient::new(conn), Duration::from_secs(5));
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
  assert!(srv.drive_idem_table(0).is_some());
  assert!(srv.drive_idem_table(1).is_some());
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
  let rpc = RpcClient::new(conn);
  let c0: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote_drive(rpc.clone(), 0, Duration::from_secs(2));
  let c1: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote_drive(rpc.clone(), 1, Duration::from_secs(2));
  let c2: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote_drive(rpc, 2, Duration::from_secs(2));
  assert_eq!(c0.drive_id(), 0);
  assert_eq!(c1.drive_id(), 1);
  assert_eq!(c2.drive_id(), 2);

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
  let rpc = RpcClient::new(conn);
  let client_a: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote_drive(rpc.clone(), 0, Duration::from_secs(2));
  let client_b: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote_drive(rpc, 0, Duration::from_secs(2));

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
  let srv = ObjRpcServer::new_multi_with_pool_handle(
    ep,
    vec![(d0.clone(), u0), (d1.clone(), u1)],
    pool_handle.clone(),
  )
  .unwrap();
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
  let rpc = RpcClient::new(conn);
  let pool_cli: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote_pool(rpc.clone(), Duration::from_secs(2));
  assert_eq!(pool_cli.drive_id(), POOL_DRIVE_ID);
  let c0: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote_drive(rpc.clone(), 0, Duration::from_secs(2));
  let c1: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote_drive(rpc, 1, Duration::from_secs(2));

  // Before pool publication: describe_drives reports mounted UUIDs with pool_ready=false,
  // pool requests fail cleanly, while physical drives 0/1 are already reachable.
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
async fn put_stream_server_exits_on_stalled_client_deadline() {
  use std::rc::Rc;

  use anydb_obj_server::{M_PUT_STREAM, PutStreamInitMsg};
  use hio::time::sleep;
  use hio_rpc::{MsgKind, RpcFrame, encode_msg, read_frame, write_frame};

  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = Rc::new(ObjRpcServer::new(ep, backing.clone()));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn);
  let mut stream = rpc.open_stream().unwrap();

  let key = ObjKey::parse("stall/server-drop").unwrap();
  let init_msg =
    PutStreamInitMsg::from_drive_args(0, &key, &PutCond::if_absent(), 4096, 4, ChecksumAlg::Crc32c);
  let payload = encode_msg(&init_msg).unwrap();
  write_frame(
    &mut stream,
    &RpcFrame::new(MsgKind::StreamItem, SVC_OBJ, M_PUT_STREAM, payload).with_timeout_ms(Some(80)),
    false,
  )
  .await
  .unwrap();

  // Receive initial credit grant so server enters `handle_put_stream` read loop.
  let credit = read_frame(&mut stream).await.unwrap().unwrap();
  assert_eq!(credit.kind, MsgKind::StreamItem);
  assert_eq!(srv.metrics().inflight_streams, 1);

  // Stall client writes past deadline (80ms) without sending any chunks orFIN.
  sleep(Duration::from_millis(220)).await;
  assert_eq!(
    srv.metrics().inflight_streams,
    0,
    "server stream handler must release inflight slot on stalled client deadline"
  );
  let err_frame = read_frame(&mut stream).await.unwrap().unwrap();
  assert_eq!(err_frame.kind, MsgKind::RespErr);
  assert!(matches!(backing.head(&key).await, Err(ObjErr::NotFound)));
}

#[hio::test]
async fn get_stream_server_exits_on_stalled_client_deadline() {
  use std::rc::Rc;

  use anydb_obj_server::M_GET_STREAM;
  use hio::time::sleep;
  use hio_rpc::{MsgKind, RpcFrame, encode_msg, read_frame, write_frame};

  #[derive(icode::Encode)]
  struct WireGetInit {
    drive_id: u16,
    key: String,
    has_range: bool,
    off: u64,
    len: u32,
    chunk_byte: u32,
    max_inflight: u8,
  }

  let backing = MemObjStore::new();
  let key = ObjKey::parse("stall/get-server-drop").unwrap();
  backing
    .put(&key, &[0x5A_u8; 256], PutCond::if_absent())
    .await
    .unwrap();

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 40)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = Rc::new(ObjRpcServer::new(ep, backing));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 41)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn);
  let mut stream = rpc.open_stream().unwrap();

  let init = WireGetInit {
    drive_id: 0,
    key: key.as_str().to_owned(),
    has_range: false,
    off: 0,
    len: 0,
    chunk_byte: 64,
    max_inflight: 1,
  };
  write_frame(
    &mut stream,
    &RpcFrame::new(
      MsgKind::StreamItem,
      SVC_OBJ,
      M_GET_STREAM,
      encode_msg(&init).unwrap(),
    )
    .with_timeout_ms(Some(80)),
    false,
  )
  .await
  .unwrap();

  // Receive first chunk (exhausting window=1) so server parks awaiting credit.
  let chunk0 = read_frame(&mut stream).await.unwrap().unwrap();
  assert_eq!(chunk0.kind, MsgKind::StreamItem);
  assert_eq!(srv.metrics().inflight_streams, 1);

  // Stall client credit past server deadline (80ms).
  sleep(Duration::from_millis(220)).await;
  assert_eq!(
    srv.metrics().inflight_streams,
    0,
    "get_stream server handler must release inflight slot on stalled client credit"
  );
  let err_frame = read_frame(&mut stream).await.unwrap().unwrap();
  assert_eq!(err_frame.kind, MsgKind::RespErr);
}

#[hio::test]
async fn streaming_client_times_out_on_stalled_server_and_invalidates_conn() {
  use std::{future::Future, rc::Rc, time::Instant};

  use anydb_obj_server::{M_PUT_STREAM, ObjPeerConn};
  use anydb_spi_obj::{ListPage, ObjData, ObjMeta, ObjResult};
  use hio::time::sleep;
  use hio_quic_plain::PlainStream;
  use hio_rpc::{
    CallCtx, MsgKind, RpcFrame, RpcHandler, RpcResult, RpcServer, encode_msg, read_frame,
    write_frame,
  };

  #[derive(icode::Encode)]
  struct WireCredit {
    grant: u32,
  }

  #[derive(Clone)]
  struct StallPutHandler {
    grant_first_credit: bool,
  }

  impl RpcHandler<PlatDriver> for StallPutHandler {
    async fn handle(
      &self,
      _ctx: CallCtx,
      _first: RpcFrame,
      mut stream: PlainStream<PlatDriver>,
    ) -> RpcResult<()> {
      if self.grant_first_credit {
        let credit = encode_msg(&WireCredit { grant: 1 }).unwrap();
        let _ = write_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::StreamItem, SVC_OBJ, M_PUT_STREAM, credit),
          false,
        )
        .await;
        // Read first PutChunkMsg so client reaches `while credit == 0` waiting for next credit.
        let _ = read_frame(&mut stream).await;
      }
      sleep(Duration::from_secs(5)).await;
      Ok(())
    }
  }

  #[derive(Clone)]
  struct StallAfterStreamStore {
    inner: MemObjStore,
    saw_stream_end: Rc<Cell<bool>>,
    stall_put_commit: bool,
    stall_get_mid: bool,
  }

  impl ObjStore for StallAfterStreamStore {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      self.inner.put(key, data, cond).await
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      self.inner.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.inner.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
      self.inner.delete(key).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.inner.list_page(req).await
    }
  }

  impl ObjStreamStore for StallAfterStreamStore {
    async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
    where
      F: FnMut() -> Fut,
      Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
    {
      if !self.stall_put_commit {
        return self.inner.put_stream(init, next_chunk).await;
      }
      while next_chunk().await?.is_some() {}
      self.saw_stream_end.set(true);
      sleep(Duration::from_secs(5)).await;
      Err(ObjErr::Backend("stalled".into()))
    }

    async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
    where
      F: FnMut(Vec<u8>) -> Fut,
      Fut: Future<Output = ObjResult<()>>,
    {
      if !self.stall_get_mid {
        return self.inner.get_stream(req, on_chunk).await;
      }
      on_chunk(vec![0x7E_u8; 64]).await?;
      sleep(Duration::from_secs(5)).await;
      Ok(64)
    }
  }

  let cli_ep = Rc::new(
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 50)).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
  );

  // 1) Stall awaiting initial credit + 2) stall awaiting mid-stream credit.
  for (route_id, grant_first_credit, chunk_cnt) in [(51_u8, false, 1_u8), (52_u8, true, 2_u8)] {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, route_id)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    let srv = RpcServer::new(ep);
    let _srv_task = spawn_local(async move {
      let _ = srv.serve(StallPutHandler { grant_first_credit }).await;
    });

    let peer_conn = Rc::new(ObjPeerConn::disconnected(Rc::clone(&cli_ep), addr));
    let client: PeerObjClient<PlatDriver> =
      PeerObjClient::remote_reconnect(Rc::clone(&peer_conn), 0, Duration::from_millis(80));

    let sent = Cell::new(0_u8);
    let t0 = Instant::now();
    let err = client
      .put_stream(
        StreamPutInit {
          key: ObjKey::parse("stall/credit").unwrap(),
          cond: PutCond::if_absent(),
          chunk_byte: 64,
          max_inflight: 1,
          checksum_alg: ChecksumAlg::Crc32c,
        },
        || {
          let idx = sent.get();
          let out = if idx < chunk_cnt {
            sent.set(idx + 1);
            Some(vec![0xAB_u8; 64])
          } else {
            None
          };
          async move { Ok(out) }
        },
      )
      .await
      .unwrap_err();
    let elapsed = t0.elapsed();
    assert!(
      elapsed < Duration::from_millis(500),
      "put_stream stall (grant_first={grant_first_credit}) took {elapsed:?}"
    );
    assert!(
      matches!(err, ObjErr::Backend(ref msg) if msg.contains("rpc timeout")),
      "expected rpc timeout, got {err:?}"
    );
    assert!(peer_conn.needs_reconnect());
  }

  // 3) Stall awaiting final commit ack after StreamEnd.
  let saw_end = Rc::new(Cell::new(false));
  let commit_store = StallAfterStreamStore {
    inner: MemObjStore::new(),
    saw_stream_end: Rc::clone(&saw_end),
    stall_put_commit: true,
    stall_get_mid: false,
  };
  let ep_commit = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 53)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_commit = ep_commit.local_addr().unwrap();
  let srv_commit = ObjRpcServer::new(ep_commit, commit_store);
  let _commit_task = spawn_local(async move {
    let _ = srv_commit.serve().await;
  });

  let commit_conn = Rc::new(ObjPeerConn::disconnected(Rc::clone(&cli_ep), addr_commit));
  let commit_cli: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_reconnect(Rc::clone(&commit_conn), 0, Duration::from_millis(80));
  let sent_commit = Cell::new(0_u8);
  let t1 = Instant::now();
  let commit_err = commit_cli
    .put_stream(
      StreamPutInit {
        key: ObjKey::parse("stall/commit-ack").unwrap(),
        cond: PutCond::if_absent(),
        chunk_byte: 64,
        max_inflight: 2,
        checksum_alg: ChecksumAlg::Crc32c,
      },
      || {
        let idx = sent_commit.get();
        let out = if idx < 2 {
          sent_commit.set(idx + 1);
          Some(vec![0xCD_u8; 64])
        } else {
          None
        };
        async move { Ok(out) }
      },
    )
    .await
    .unwrap_err();
  let elapsed_commit = t1.elapsed();
  assert!(
    saw_end.get(),
    "client must have sent StreamEnd before stalling"
  );
  assert!(
    elapsed_commit < Duration::from_millis(500),
    "commit ack stall took {elapsed_commit:?}"
  );
  assert!(
    matches!(commit_err, ObjErr::Backend(ref msg) if msg.contains("rpc timeout")),
    "expected rpc timeout on commit ack stall, got {commit_err:?}"
  );
  assert!(commit_conn.needs_reconnect());

  // 4) Stall mid-transfer on M_GET_STREAM after chunk 0.
  let get_store = StallAfterStreamStore {
    inner: MemObjStore::new(),
    saw_stream_end: Rc::new(Cell::new(false)),
    stall_put_commit: false,
    stall_get_mid: true,
  };
  let ep_get = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 54)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_get = ep_get.local_addr().unwrap();
  let srv_get = ObjRpcServer::new(ep_get, get_store);
  let _get_task = spawn_local(async move {
    let _ = srv_get.serve().await;
  });

  let get_conn = Rc::new(ObjPeerConn::disconnected(Rc::clone(&cli_ep), addr_get));
  let get_cli: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_reconnect(Rc::clone(&get_conn), 0, Duration::from_millis(80));
  let got_chunks = Cell::new(0_u32);
  let t2 = Instant::now();
  let get_err = get_cli
    .get_stream(
      StreamGetReq {
        key: ObjKey::parse("stall/get-mid").unwrap(),
        range: None,
        chunk_byte: 64,
        max_inflight: 2,
      },
      |chunk| {
        assert_eq!(chunk, vec![0x7E_u8; 64]);
        got_chunks.set(got_chunks.get() + 1);
        async { Ok(()) }
      },
    )
    .await
    .unwrap_err();
  let elapsed_get = t2.elapsed();
  assert_eq!(got_chunks.get(), 1);
  assert!(
    elapsed_get < Duration::from_millis(500),
    "get_stream stall took {elapsed_get:?}"
  );
  assert!(
    matches!(get_err, ObjErr::Backend(ref msg) if msg.contains("rpc timeout")),
    "expected rpc timeout on get_stream stall, got {get_err:?}"
  );
  assert!(get_conn.needs_reconnect());
}
