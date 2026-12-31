//! O09 RPC server tests: CRC32/CRC32C vectors, tag-swap rejection, and legacy wire rejection.

mod support;

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{
  ERR_CHECKSUM_ALG_MISMATCH, ERR_UNKNOWN_CHECKSUM_ALG, M_PUT, M_PUT_STREAM, MetaMsg,
  OBJ_WIRE_VERSION, ObjRpcServer, PeerObjClient, PutCommitMsg, PutReq, PutStreamInitMsg, SVC_OBJ,
  decode_obj_err, encode_obj_err,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamPutInit,
};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{MsgKind, RpcClient, RpcErr, RpcFrame, encode_msg, read_frame, write_frame};
use support::bulk_peer;

const STD_VEC: &[u8] = b"123456789";
const EXPECTED_CRC32: u32 = 0xcbf4_3926;
const EXPECTED_CRC32C: u32 = 0xe306_9283;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[hio::test]
async fn server_rejects_swapped_checksums_and_legacy_wire_versions() {
  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 30)).with_mode(PlainMode::Crc32c),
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
    PlainCfg::new(DcidRoute::new(0, 31)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let rpc = RpcClient::new(conn.clone());
  let remote: PeerObjClient<PlatDriver, MemObjStore> =
    bulk_peer(conn.clone(), 0, Duration::from_secs(2));

  // Valid unary put computes CRC32C = 0xe306_9283.
  let ok_key = ObjKey::parse("vec/ok").unwrap();
  let meta = remote
    .put(&ok_key, STD_VEC, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(
    meta.checksum,
    Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32C)
  );

  // Unary swapped tags, unknown tags, and legacy wire_ver=1 must fail with zero publish.
  let cases = [
    (
      "vec/swap-32-as-32c",
      OBJ_WIRE_VERSION,
      ChecksumAlg::Crc32c.tag(),
      EXPECTED_CRC32,
    ),
    (
      "vec/swap-32c-as-32",
      OBJ_WIRE_VERSION,
      ChecksumAlg::Crc32.tag(),
      EXPECTED_CRC32C,
    ),
    ("vec/unknown-0", OBJ_WIRE_VERSION, 0, EXPECTED_CRC32C),
    ("vec/unknown-3", OBJ_WIRE_VERSION, 3, EXPECTED_CRC32C),
    (
      "vec/legacy-v1",
      OBJ_WIRE_VERSION - 1,
      ChecksumAlg::Crc32c.tag(),
      EXPECTED_CRC32C,
    ),
  ];
  for (name, wire_ver, alg_tag, val) in cases {
    let req = PutReq {
      drive_id: 0,
      wire_ver,
      key: name.to_owned(),
      data: STD_VEC.to_vec(),
      mode: 1,
      expected_version: 0,
      has_fence: false,
      fence_scope: String::new(),
      fence_epoch: 0,
      codec: 0,
      high_entropy_hint: false,
      stream_class: 1,
      checksum_alg: alg_tag,
      checksum_val: val,
    };
    let res: Result<MetaMsg, RpcErr> = rpc
      .unary(SVC_OBJ, M_PUT, &req, Some(Duration::from_secs(2)))
      .await;
    match res {
      Err(RpcErr::Status { code, msg }) => {
        let decoded = decode_obj_err(code, &msg);
        assert!(
          matches!(
            decoded,
            ObjErr::Corrupt { .. } | ObjErr::UnknownChecksumAlg { .. } | ObjErr::Protocol(_)
          ),
          "unexpected error for {name}: {decoded:?}"
        );
      }
      other => panic!("expected status error for {name}, got {other:?}"),
    }
    assert!(matches!(
      backing.head(&ObjKey::parse(name).unwrap()).await,
      Err(ObjErr::NotFound)
    ));
  }

  // Streaming upload supports both CRC32 and CRC32C explicitly.
  for (name, alg, want) in [
    ("stream/crc32", ChecksumAlg::Crc32, EXPECTED_CRC32),
    ("stream/crc32c", ChecksumAlg::Crc32c, EXPECTED_CRC32C),
  ] {
    let key = ObjKey::parse(name).unwrap();
    let mut done = false;
    let m = remote
      .put_stream(
        StreamPutInit::new(key, PutCond::if_absent()).with_checksum_alg(alg),
        || {
          let out = if done {
            None
          } else {
            done = true;
            Some(STD_VEC.to_vec())
          };
          async move { Ok(out) }
        },
      )
      .await
      .unwrap();
    assert_eq!(m.checksum, Checksum::new(alg, want));
  }

  // Streaming commit with swapped alg tag must fail with ChecksumAlgMismatch and publish nothing.
  let swap_stream_key = ObjKey::parse("stream/swap").unwrap();
  let mut s = conn.open_bidi().unwrap();
  let init_msg = PutStreamInitMsg::from_args(
    &swap_stream_key,
    &PutCond::if_absent(),
    64,
    2,
    ChecksumAlg::Crc32c,
  );
  write_frame(
    &mut s,
    &RpcFrame::new(
      MsgKind::StreamItem,
      SVC_OBJ,
      M_PUT_STREAM,
      encode_msg(&init_msg).unwrap(),
    ),
    false,
  )
  .await
  .unwrap();
  let _credit = read_frame(&mut s).await.unwrap().unwrap();
  let commit = PutCommitMsg {
    wire_ver: OBJ_WIRE_VERSION,
    total_bytes: 0,
    chunk_cnt: 0,
    checksum_alg: ChecksumAlg::Crc32.tag(),
    checksum_val: 0,
  };
  write_frame(
    &mut s,
    &RpcFrame::new(
      MsgKind::StreamEnd,
      SVC_OBJ,
      M_PUT_STREAM,
      encode_msg(&commit).unwrap(),
    ),
    true,
  )
  .await
  .unwrap();
  let resp = read_frame(&mut s).await.unwrap().unwrap();
  assert_eq!(resp.kind, MsgKind::RespErr);
  assert!(matches!(
    decode_obj_err(resp.err_code, &String::from_utf8_lossy(&resp.payload)),
    ObjErr::ChecksumAlgMismatch {
      expected: ChecksumAlg::Crc32c,
      actual: ChecksumAlg::Crc32,
    }
  ));
  assert!(matches!(
    backing.head(&swap_stream_key).await,
    Err(ObjErr::NotFound)
  ));

  // Streaming init with legacy wire_ver=1 must be rejected.
  let legacy_key = ObjKey::parse("stream/legacy").unwrap();
  let mut s2 = conn.open_bidi().unwrap();
  let mut legacy_init = PutStreamInitMsg::from_args(
    &legacy_key,
    &PutCond::if_absent(),
    64,
    2,
    ChecksumAlg::Crc32c,
  );
  legacy_init.wire_ver = OBJ_WIRE_VERSION - 1;
  write_frame(
    &mut s2,
    &RpcFrame::new(
      MsgKind::StreamItem,
      SVC_OBJ,
      M_PUT_STREAM,
      encode_msg(&legacy_init).unwrap(),
    ),
    true,
  )
  .await
  .unwrap();
  let resp2 = read_frame(&mut s2).await.unwrap().unwrap();
  assert_eq!(resp2.kind, MsgKind::RespErr);
  assert!(matches!(
    decode_obj_err(resp2.err_code, &String::from_utf8_lossy(&resp2.payload)),
    ObjErr::Protocol(_)
  ));
  assert!(matches!(
    backing.head(&legacy_key).await,
    Err(ObjErr::NotFound)
  ));

  // Error codec roundtrip and malformed error rejection.
  let mismatch = ObjErr::ChecksumAlgMismatch {
    expected: ChecksumAlg::Crc32,
    actual: ChecksumAlg::Crc32c,
  };
  let (code, msg) = encode_obj_err(&mismatch);
  assert!(matches!(
    decode_obj_err(code, &msg),
    ObjErr::ChecksumAlgMismatch {
      expected: ChecksumAlg::Crc32,
      actual: ChecksumAlg::Crc32c,
    }
  ));
  let unk = ObjErr::UnknownChecksumAlg { tag: 9 };
  let (ucode, umsg) = encode_obj_err(&unk);
  assert!(matches!(
    decode_obj_err(ucode, &umsg),
    ObjErr::UnknownChecksumAlg { tag: 9 }
  ));
  for (c, m) in [
    (ERR_CHECKSUM_ALG_MISMATCH, "1:9"),
    (ERR_CHECKSUM_ALG_MISMATCH, "999:1"),
    (ERR_CHECKSUM_ALG_MISMATCH, "bad"),
    (ERR_UNKNOWN_CHECKSUM_ALG, "not-a-u8"),
  ] {
    assert!(matches!(decode_obj_err(c, m), ObjErr::Protocol(_)));
  }
}
