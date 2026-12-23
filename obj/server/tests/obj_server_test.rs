use std::{
  cell::Cell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use anydb_mock_obj::{MemObjStore, conformance::verify_obj_store};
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
  assert_eq!(remote.get(&key).await.unwrap(), b"0123456789abcdef");
  assert_eq!(
    remote
      .range_read(&key, RangeSpec { off: 4, len: 6 })
      .await
      .unwrap(),
    b"456789"
  );
  assert_eq!(remote.head(&key).await.unwrap().size_byte, 16);
  assert_eq!(remote.list_page(&anydb_spi_obj::ListPageReq::prefix("sst/1/", 10)).await.unwrap().item_li.len(), 1);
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

  // Remote client passes full ObjStore conformance (including CAS IfVersion & fence).
  verify_obj_store(&remote).await.unwrap();

  // Local short-circuit bypasses RPC and icode completely.
  let local: PeerObjClient<PlatDriver, MemObjStore> = PeerObjClient::local(backing);
  let k2 = ObjKey::parse("sst/2/local.asst").unwrap();
  local
    .put(&k2, b"direct-mem", PutCond::overwrite())
    .await
    .unwrap();
  assert_eq!(local.get(&k2).await.unwrap(), b"direct-mem");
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
  assert!(backing.list_page(&anydb_spi_obj::ListPageReq::prefix("", 100)).await.unwrap().item_li.is_empty());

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
