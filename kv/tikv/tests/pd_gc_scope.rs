//! The global GC state must never authorize per-keyspace range destruction.

pub mod support;

use std::net::Ipv4Addr;

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  ConfirmedEnd, GcAdvanceReq, GcCoordinator, GcLeaseGuard, GcLeaseStamp, GcLockMetric,
  GcLockProgress, GcLockProof, GcLockStore, GcPd, KeyspaceCodec, KvError, KvResult, PdClient,
};
use anydb_kv_proto::pdpb::{
  AdvanceGcSafePointRequest, AdvanceGcSafePointResponse, DeleteGcBarrierRequest,
  DeleteGcBarrierResponse, Error, ErrorType, GcBarrierInfo, GcState, GetGcStateRequest,
  GetGcStateResponse, GetMembersRequest, GetMembersResponse, KeyspaceScope, Member, ResponseHeader,
};
use hio::{IoError, Runtime, chan::oneshot, tcp::listen};
use prost::Message;
use support::{H2Server, send_unary};

const BARRIER: &str = "anydb_ks7_slot_1";

#[derive(Debug, Clone, Copy, Default)]
struct AllowLeaseGuard;

impl GcLeaseGuard for AllowLeaseGuard {
  async fn verify_lease(&self, _stamp: GcLeaseStamp, _budget: TimeoutBudget) -> KvResult<bool> {
    Ok(true)
  }
}

#[derive(Debug, Clone, Copy, Default)]
struct EmptyGcLockStore;

impl GcLockStore for EmptyGcLockStore {
  async fn load_progress(&self, _keyspace_id: u32) -> KvResult<Option<GcLockProgress>> {
    Ok(None)
  }

  async fn save_progress(&self, _progress: &GcLockProgress) -> KvResult<()> {
    Ok(())
  }

  async fn save_proof(&self, _proof: &GcLockProof) -> KvResult<()> {
    Ok(())
  }

  async fn load_proof(&self, _keyspace_id: u32) -> KvResult<Option<GcLockProof>> {
    Ok(None)
  }
}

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
      pd.advance_gc_safe_point(invalid, 120).await,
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

#[test]
fn pd_advance_gc_safe_point_round_trips_fails_over_and_rejects_global_reread() -> support::TestResult
{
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

      // 1. First AdvanceGCSafePoint fails with leader change -> GetMembers -> reconnect.
      let (id, raw) = srv.next_grpc_msg().await?;
      let req = AdvanceGcSafePointRequest::decode(raw.as_slice()).expect("advance gc req");
      assert_eq!(req.keyspace_scope.expect("scope").keyspace_id, Some(7));
      assert_eq!(req.target, 120);
      srv.send_head(id, false).await?;
      srv.send_trailer_status(id, 14, "not leader").await?;

      let (id, raw) = srv.next_grpc_msg().await?;
      let _ = GetMembersRequest::decode(raw.as_slice()).expect("members req");
      let member = Member {
        name: String::from("pd-1"),
        member_id: 1,
        client_url_li: vec![format!("http://{addr}")],
        ..Member::default()
      };
      send_unary(
        &mut srv,
        id,
        &GetMembersResponse {
          header: Some(ResponseHeader {
            cluster_id: 9,
            error: None,
          }),
          member_li: vec![member.clone()],
          leader: Some(member),
          ..GetMembersResponse::default()
        },
      )
      .await?;

      // Reconnected leader channel.
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;

      // 2. Retried AdvanceGCSafePoint succeeds.
      let (id, raw) = srv.next_grpc_msg().await?;
      let req = AdvanceGcSafePointRequest::decode(raw.as_slice()).expect("retried advance gc req");
      assert_eq!(req.keyspace_scope.expect("scope").keyspace_id, Some(7));
      assert_eq!(req.target, 120);
      send_unary(
        &mut srv,
        id,
        &AdvanceGcSafePointResponse {
          header: Some(ResponseHeader {
            cluster_id: 9,
            error: None,
          }),
          old_gc_safe_point: 90,
          new_gc_safe_point: 120,
        },
      )
      .await?;

      // 3. PD business rejection (ErrDecreasingGCSafePoint) stays KvError::PdError.
      let (id, raw) = srv.next_grpc_msg().await?;
      let req = AdvanceGcSafePointRequest::decode(raw.as_slice()).expect("decreasing req");
      assert_eq!(req.target, 80);
      send_unary(
        &mut srv,
        id,
        &AdvanceGcSafePointResponse {
          header: Some(ResponseHeader {
            cluster_id: 9,
            error: Some(Error {
              r#type: ErrorType::Unknown as i32,
              message: "ErrDecreasingGCSafePoint".to_owned(),
            }),
          }),
          old_gc_safe_point: 120,
          new_gc_safe_point: 0,
        },
      )
      .await?;

      // 4. Coordinator pre-read + advance + post-read where post-read redirects to global state.
      let (id, raw) = srv.next_grpc_msg().await?;
      let pre = GetGcStateRequest::decode(raw.as_slice()).expect("pre get_gc_state");
      assert_eq!(pre.keyspace_scope.expect("scope").keyspace_id, Some(7));
      send_unary(
        &mut srv,
        id,
        &GetGcStateResponse {
          header: Some(ResponseHeader {
            cluster_id: 9,
            error: None,
          }),
          gc_state: Some(GcState {
            keyspace_scope: Some(KeyspaceScope {
              keyspace_id: Some(7),
            }),
            is_keyspace_level_gc: true,
            txn_safe_point: 150,
            gc_safe_point: 120,
            ..GcState::default()
          }),
        },
      )
      .await?;

      let (id, raw) = srv.next_grpc_msg().await?;
      let adv_req = AdvanceGcSafePointRequest::decode(raw.as_slice()).expect("coord advance gc");
      assert_eq!(adv_req.target, 150);
      send_unary(
        &mut srv,
        id,
        &AdvanceGcSafePointResponse {
          header: Some(ResponseHeader {
            cluster_id: 9,
            error: None,
          }),
          old_gc_safe_point: 120,
          new_gc_safe_point: 150,
        },
      )
      .await?;

      let (id, _) = srv.next_grpc_msg().await?;
      send_unary(
        &mut srv,
        id,
        &GetGcStateResponse {
          header: Some(ResponseHeader {
            cluster_id: 9,
            error: None,
          }),
          gc_state: Some(GcState {
            keyspace_scope: Some(KeyspaceScope {
              keyspace_id: Some(0),
            }),
            is_keyspace_level_gc: false,
            txn_safe_point: 999,
            gc_safe_point: 999,
            ..GcState::default()
          }),
        },
      )
      .await?;

      let _ = stopped.await;
      Ok::<(), IoError>(())
    })
    .expect("spawn PD");

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect");
    let pd = PdClient::with_channel(channel, 9, addr.to_string());

    let adv = pd.advance_gc_safe_point(7, 120).await?;
    assert_eq!((adv.old_gc_safe_point, adv.new_gc_safe_point), (90, 120));

    let err = pd
      .advance_gc_safe_point(7, 80)
      .await
      .expect_err("decreasing target must fail");
    assert!(matches!(
      err,
      KvError::PdError {
        error_type,
        ref message,
      } if error_type == ErrorType::Unknown as i32
        && message.as_ref() == "ErrDecreasingGCSafePoint"
    ));

    let codec = KeyspaceCodec::new(KeyspaceId::new(7).expect("ks 7"), "ks_7");
    let coord = GcCoordinator::new(&codec, 1);
    let proof = GcLockProof {
      keyspace_id: 7,
      lease_epoch: 1,
      owner_id: [1_u8; 16],
      txn_safe_point: 150,
      max_version: 149,
      range_start: Vec::new(),
      range_end: Vec::new(),
      confirmed_end: ConfirmedEnd::Complete,
      metric: GcLockMetric::default(),
    };
    let global_err = coord
      .advance_gc_safe_point(
        &pd,
        GcAdvanceReq {
          target: 150,
          stamp: GcLeaseStamp {
            keyspace_id: 7,
            owner_id: [1_u8; 16],
            lease_epoch: 1,
          },
          guard: &AllowLeaseGuard,
          store: &EmptyGcLockStore,
          proof: &proof,
          budget: TimeoutBudget::empty(),
          abort: None,
        },
      )
      .await
      .expect_err("global reread state must be rejected");
    assert!(matches!(global_err, KvError::InvalidKeyspace(_)));

    stop.send(()).expect("stop server");
    server.await.expect("join").expect("server");
    Ok(())
  })
}
