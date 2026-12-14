//! The global GC state must never authorize per-keyspace range destruction.

pub mod support;

use std::net::Ipv4Addr;

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{GcPd, KvError, PdClient};
use anydb_kv_proto::pdpb::{
  DeleteGcBarrierRequest, DeleteGcBarrierResponse, Error, ErrorType, GcBarrierInfo, GcState,
  GetGcStateRequest, GetGcStateResponse, KeyspaceScope, ResponseHeader,
};
use hio::{IoError, Runtime, chan::oneshot, tcp::listen};
use prost::Message;
use support::{H2Server, send_unary};

const BARRIER: &str = "anydb_ks7_slot_1";

#[test]
fn pd_gc_scope_must_match_request() -> support::TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("address");
    let (stop, stopped) = oneshot::channel::<()>();
    let server = hio::try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      for (id, independent) in [(7, true), (8, true), (7, false), (u32::MAX, false)] {
        let (stream, raw) = srv.next_grpc_msg().await?;
        let req = GetGcStateRequest::decode(raw.as_slice()).expect("GC request");
        assert_eq!(req.keyspace_scope.expect("scope").keyspace_id, Some(7));
        let resp = GetGcStateResponse {
          header: Some(ResponseHeader {
            cluster_id: 9,
            error: None,
          }),
          gc_state: Some(GcState {
            keyspace_scope: Some(KeyspaceScope {
              keyspace_id: Some(id),
            }),
            is_keyspace_level_gc: independent,
            txn_safe_point: 120,
            gc_safe_point: 90,
            ..GcState::default()
          }),
        };
        send_unary(&mut srv, stream, &resp).await?;
      }
      for attempt in 0..3 {
        let (stream, raw) = srv.next_grpc_msg().await?;
        let req = DeleteGcBarrierRequest::decode(raw.as_slice()).expect("delete request");
        assert_eq!(req.keyspace_scope.expect("scope").keyspace_id, Some(7));
        assert_eq!(req.barrier_id, BARRIER);
        let resp = DeleteGcBarrierResponse {
          header: Some(ResponseHeader {
            cluster_id: 9,
            error: (attempt == 2).then(|| Error {
              r#type: ErrorType::NotBootstrapped as i32,
              message: "not bootstrapped".to_owned(),
            }),
          }),
          deleted_barrier_info: (attempt == 0).then_some(GcBarrierInfo {
            barrier_id: req.barrier_id,
            barrier_ts: 120,
            ttl_second: 60,
          }),
        };
        send_unary(&mut srv, stream, &resp).await?;
      }
      let _ = stopped.await;
      Ok::<(), IoError>(())
    })
    .expect("spawn PD");
    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect");
    let pd = PdClient::with_channel(channel, 9, addr.to_string());
    // The server expects a read on keyspace 7 as its first request.
    let invalid = 0x0100_0000;
    let name = format!("anydb_ks{invalid}_slot_1");
    assert!(matches!(
      pd.get_gc_state(invalid).await,
      Err(KvError::InvalidKeyspace(_))
    ));
    assert!(matches!(
      pd.advance_txn_safe_point(invalid, 120).await,
      Err(KvError::InvalidKeyspace(_))
    ));
    assert!(matches!(
      pd.set_gc_barrier(invalid, &name, 120, 60).await,
      Err(KvError::InvalidKeyspace(_))
    ));
    assert!(matches!(
      pd.delete_gc_barrier(invalid, &name).await,
      Err(KvError::InvalidKeyspace(_))
    ));
    for bad in ["anydb_ks8_slot_1", "anydb_ks7_", "anydb_ks07_slot_1"] {
      assert!(matches!(
        pd.delete_gc_barrier(7, bad).await,
        Err(KvError::InvalidKeyspace(_))
      ));
      assert!(matches!(
        pd.set_gc_barrier(7, bad, 120, 60).await,
        Err(KvError::InvalidKeyspace(_))
      ));
    }
    let state = pd.get_gc_state(7).await?;
    assert_eq!((state.txn_safe_point, state.gc_safe_point), (120, 90));
    for _ in 0..3 {
      assert!(matches!(
        pd.get_gc_state(7).await,
        Err(KvError::InvalidKeyspace(_))
      ));
    }
    pd.delete_gc_barrier(7, BARRIER).await?;
    pd.delete_gc_barrier(7, BARRIER).await?;
    assert!(matches!(
      pd.delete_gc_barrier(7, BARRIER).await,
      Err(KvError::PdError {
        error_type,
        message,
      }) if error_type == ErrorType::NotBootstrapped as i32
        && message.as_ref() == "not bootstrapped"
    ));
    stop.send(()).expect("stop server");
    server.await.expect("join").expect("server");
    Ok(())
  })
}
