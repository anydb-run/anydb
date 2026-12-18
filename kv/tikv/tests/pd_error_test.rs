//! PD header errors must keep business rejections out of leader rediscovery.

pub mod support;

use std::{
  cell::Cell,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{GcPd, KvError, PdClient};
use anydb_kv_proto::pdpb::{
  Error, ErrorType, GcState, GetGcStateRequest, GetGcStateResponse, GetMembersRequest,
  GetMembersResponse, KeyspaceScope, Member, ResponseHeader,
};
use hio::{
  Runtime,
  buf::{AsyncReadRent, AsyncWriteRent},
  chan::oneshot,
  tcp::listen,
  time::timeout_at,
};
use prost::Message;
use support::{H2Server, TestResult, send_unary};

/// Response header carrying the given error type and message.
fn error_header(error_type: ErrorType, message: &str) -> ResponseHeader {
  ResponseHeader {
    cluster_id: 9,
    error: Some(Error {
      r#type: error_type as i32,
      message: message.to_owned(),
    }),
  }
}

/// One OK GC state response for keyspace 7.
fn gc_state_resp() -> GetGcStateResponse {
  GetGcStateResponse {
    header: Some(ResponseHeader {
      cluster_id: 9,
      error: None,
    }),
    gc_state: Some(GcState {
      keyspace_scope: Some(KeyspaceScope {
        keyspace_id: Some(7),
      }),
      is_keyspace_level_gc: true,
      txn_safe_point: 120,
      gc_safe_point: 90,
      ..GcState::default()
    }),
  }
}

/// Sends the initial headers and one non-OK trailer status.
async fn send_status(
  srv: &mut H2Server<impl AsyncReadRent, impl AsyncWriteRent>,
  id: u32,
  code: u32,
  message: &str,
) -> hio::IoResult<()> {
  srv.send_head(id, false).await?;
  srv.send_trailer_status(id, code, message).await
}

/// Observes a short window for one extra request on the same connection.
async fn observe_extra(srv: &mut H2Server<impl AsyncReadRent, impl AsyncWriteRent>) {
  let _ = timeout_at(
    Instant::now() + Duration::from_millis(200),
    srv.next_grpc_msg(),
  )
  .await;
}

/// Answers one `GetGcState` with a business error and counts later requests.
#[test]
fn unknown_business_error_is_not_a_leader_change() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("address");
    let request_cnt = Rc::new(Cell::new(0_u32));
    let server_cnt = Rc::clone(&request_cnt);
    let (stop, stopped) = oneshot::channel::<()>();
    let server = hio::try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, raw) = srv.next_grpc_msg().await?;
      let req = GetGcStateRequest::decode(raw.as_slice()).expect("GC request");
      assert_eq!(req.keyspace_scope.expect("scope").keyspace_id, Some(7));
      server_cnt.set(server_cnt.get().saturating_add(1));
      let resp = GetGcStateResponse {
        header: Some(error_header(
          ErrorType::Unknown,
          "unknown business rejection",
        )),
        gc_state: None,
      };
      send_unary(&mut srv, id, &resp).await?;
      observe_extra(&mut srv).await;
      let _ = stopped.await;
      Ok::<(), hio::IoError>(())
    })
    .expect("spawn PD");

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect");
    let pd = PdClient::with_channel(channel, 9, addr.to_string());
    let error = pd
      .get_gc_state(7)
      .await
      .expect_err("a business rejection stays an error");
    assert!(
      matches!(
        error,
        KvError::PdError {
          error_type,
          ref message,
        } if error_type == ErrorType::Unknown as i32
          && message.as_ref() == "unknown business rejection"
      ),
      "the original PD code and reason are preserved, got {error}"
    );
    assert_eq!(
      request_cnt.get(),
      1,
      "a business rejection must not be retried"
    );
    stop.send(()).expect("stop server");
    server.await.expect("join").expect("server");
    Ok(())
  })
}

/// A deadline status is authoritative and must not be retried.
#[test]
fn deadline_status_is_not_retried() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("address");
    let request_cnt = Rc::new(Cell::new(0_u32));
    let server_cnt = Rc::clone(&request_cnt);
    let (stop, stopped) = oneshot::channel::<()>();
    let server = hio::try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, _) = srv.next_grpc_msg().await?;
      server_cnt.set(server_cnt.get().saturating_add(1));
      send_status(&mut srv, id, 4, "deadline exceeded").await?;
      observe_extra(&mut srv).await;
      let _ = stopped.await;
      Ok::<(), hio::IoError>(())
    })
    .expect("spawn PD");

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect");
    let pd = PdClient::with_channel(channel, 9, addr.to_string());
    let error = pd
      .get_gc_state(7)
      .await
      .expect_err("a deadline stays an error");
    assert!(error.timeout_kind().is_some(), "got {error}");
    assert_eq!(request_cnt.get(), 1, "a deadline must not be retried");
    stop.send(()).expect("stop server");
    server.await.expect("join").expect("server");
    Ok(())
  })
}

/// An explicit leader status still rediscovers the leader and resends once.
#[test]
fn leader_status_refollows_and_resends_once() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0)).expect("listener");
    let addr = listener.local_addr().expect("address");
    let gc_cnt = Rc::new(Cell::new(0_u32));
    let member_cnt = Rc::new(Cell::new(0_u32));
    let server_gc = Rc::clone(&gc_cnt);
    let server_member = Rc::clone(&member_cnt);
    let (stop, stopped) = oneshot::channel::<()>();
    let server = hio::try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, raw) = srv.next_grpc_msg().await?;
      let _ = GetGcStateRequest::decode(raw.as_slice()).expect("first GC request");
      server_gc.set(server_gc.get().saturating_add(1));
      send_status(&mut srv, id, 14, "not leader").await?;
      // The client probes the current channel for the new leader.
      let (id, raw) = srv.next_grpc_msg().await?;
      let _ = GetMembersRequest::decode(raw.as_slice()).expect("members request");
      server_member.set(server_member.get().saturating_add(1));
      let member = Member {
        name: String::from("pd-1"),
        member_id: 1,
        client_url_li: vec![format!("http://{addr}")],
        ..Member::default()
      };
      let resp = GetMembersResponse {
        header: Some(ResponseHeader {
          cluster_id: 9,
          error: None,
        }),
        member_li: vec![member.clone()],
        leader: Some(member),
        ..GetMembersResponse::default()
      };
      send_unary(&mut srv, id, &resp).await?;
      // The client reconnects to the reported leader and resends the request.
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let (id, raw) = srv.next_grpc_msg().await?;
      let _ = GetGcStateRequest::decode(raw.as_slice()).expect("retried GC request");
      server_gc.set(server_gc.get().saturating_add(1));
      send_unary(&mut srv, id, &gc_state_resp()).await?;
      let _ = stopped.await;
      Ok::<(), hio::IoError>(())
    })
    .expect("spawn PD");

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect");
    let pd = PdClient::with_channel(channel, 9, addr.to_string());
    let state = pd.get_gc_state(7).await?;
    assert_eq!((state.txn_safe_point, state.gc_safe_point), (120, 90));
    assert_eq!(gc_cnt.get(), 2, "the GC request is resent exactly once");
    assert_eq!(member_cnt.get(), 1, "one leader probe");
    stop.send(()).expect("stop server");
    server.await.expect("join").expect("server");
    Ok::<(), KvError>(())
  })
}
