//! Regression tests for `OS5_21` fenced conditional delete over `obj/server` wire RPC.

mod support;

use std::{
  error::Error,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{
  DeleteReq, IDEM_DONE_OK, M_DELETE, OBJ_WIRE_VERSION, ObjRpcServer, PeerObjClient, SVC_OBJ,
  decode_obj_err,
};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{MsgKind, RpcClient, RpcErr, RpcFrame, encode_msg, read_frame, write_frame};
use support::bulk_peer;

type TestResult = Result<(), Box<dyn Error>>;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[hio::test]
async fn os5_21_remote_fenced_delete_wire_protocol_and_idempotency() -> TestResult {
  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 30)).with_mode(PlainMode::Crc32c),
  )?;
  let addr = ep.local_addr()?;
  let srv = Rc::new(ObjRpcServer::new(ep, backing.clone()));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 31)).with_mode(PlainMode::Crc32c),
  )?;
  let conn = cli_ep.connect(addr).await?;
  let rpc = RpcClient::new(conn.clone());
  let remote: PeerObjClient<PlatDriver, MemObjStore> =
    bulk_peer(conn.clone(), 0, Duration::from_secs(2));

  // Version mismatch keeps object and returns false; exact match deletes; repeat returns false.
  let k1 = ObjKey::parse("delver/target")?;
  let m1 = remote
    .put(&k1, b"live-payload", PutCond::if_absent())
    .await?;
  assert!(
    !remote
      .delete(&k1, DeleteCond::if_version(m1.version + 1))
      .await?
  );
  assert_eq!(backing.get(&k1).await?.data, b"live-payload");
  assert!(
    remote
      .delete(&k1, DeleteCond::if_version(m1.version))
      .await?
  );
  assert!(matches!(backing.head(&k1).await, Err(ObjErr::NotFound)));
  assert!(
    !remote
      .delete(&k1, DeleteCond::if_version(m1.version))
      .await?
  );

  // Fenced remote delete rejects stale epoch with StaleEpoch and preserves the object.
  let kf = ObjKey::parse("delver/fenced")?;
  let mf = remote
    .put(&kf, b"fenced-payload", PutCond::if_absent())
    .await?;
  remote.fence_epoch("del-scope", Epoch(3)).await?;
  assert!(matches!(
    remote
      .delete(&kf, DeleteCond::fence("del-scope", Epoch(2)))
      .await,
    Err(ObjErr::StaleEpoch { .. })
  ));
  assert_eq!(backing.get(&kf).await?.data, b"fenced-payload");
  assert!(
    remote
      .delete(
        &kf,
        DeleteCond::if_version(mf.version).with_fence("del-scope", Epoch(3))
      )
      .await?
  );

  // Wire M_DELETE with idem_key caches RespOk(deleted=true) across replay.
  let k2 = ObjKey::parse("delver/idem")?;
  let m2 = remote
    .put(&k2, b"idem-payload", PutCond::if_absent())
    .await?;
  let send_raw = |key: &str, expected_version: u64, idem_key: u64| {
    let req = DeleteReq {
      drive_id: 0,
      wire_ver: OBJ_WIRE_VERSION,
      key: key.to_owned(),
      match_tag: 1,
      expected_version,
      has_fence: false,
      fence_scope: String::new(),
      fence_epoch: 0,
    };
    let conn_c = conn.clone();
    async move {
      let mut s = conn_c.open_bidi()?;
      let frame = RpcFrame::new(MsgKind::UnaryReq, SVC_OBJ, M_DELETE, encode_msg(&req)?)
        .with_timeout_ms(Some(2_000))
        .with_idem_key(Some(idem_key));
      write_frame(&mut s, &frame, true).await?;
      let resp = read_frame(&mut s).await?;
      Ok::<_, Box<dyn Error>>(resp)
    }
  };

  let idem_key = 0x55aa_0001_u64;
  let r1 = send_raw(k2.as_str(), m2.version, idem_key)
    .await?
    .ok_or("missing r1 frame")?;
  let r2 = send_raw(k2.as_str(), m2.version, idem_key)
    .await?
    .ok_or("missing r2 frame")?;
  let r3 = send_raw("delver/absent", 1, idem_key + 1)
    .await?
    .ok_or("missing r3 frame")?;
  assert_eq!(r1.kind, MsgKind::RespOk);
  assert_eq!(r2.kind, MsgKind::RespOk);
  assert_eq!(r3.kind, MsgKind::RespOk);
  assert_eq!(r2.payload, r1.payload);
  assert_ne!(r3.payload, r1.payload);
  assert!(matches!(backing.head(&k2).await, Err(ObjErr::NotFound)));
  assert_eq!(srv.idem_table().query_status(idem_key).state, IDEM_DONE_OK);

  let bad_req = DeleteReq {
    drive_id: 0,
    wire_ver: OBJ_WIRE_VERSION,
    key: "../invalid-key".into(),
    match_tag: 1,
    expected_version: 1,
    has_fence: false,
    fence_scope: String::new(),
    fence_epoch: 0,
  };
  let Err(RpcErr::Status { code, msg }) = rpc
    .unary::<_, Vec<u8>>(SVC_OBJ, M_DELETE, &bad_req, Some(Duration::from_secs(2)))
    .await
  else {
    return Err("expected RpcErr::Status for invalid key".into());
  };
  assert!(matches!(decode_obj_err(code, &msg), ObjErr::InvalidKey));

  // Verify PeerObjClient::delete_with_idem deduplicates failover retries by fixed idem_key.
  let k3 = ObjKey::parse("delver/idem-client")?;
  remote.put(&k3, b"retry-del", PutCond::if_absent()).await?;
  let client_idem = 0x77cc_0042_u64;
  assert!(
    remote
      .delete_with_idem(&k3, DeleteCond::any(), client_idem)
      .await?
  );
  assert!(matches!(backing.head(&k3).await, Err(ObjErr::NotFound)));
  assert!(
    remote
      .delete_with_idem(&k3, DeleteCond::any(), client_idem)
      .await?
  );
  assert_eq!(
    srv.idem_table().query_status(client_idem).state,
    IDEM_DONE_OK
  );
  Ok(())
}
