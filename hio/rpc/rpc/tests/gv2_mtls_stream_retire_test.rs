//! Regression tests verifying mTLS `MtlsRpcServer` + `ConnRpcClient` unary RPCs
//! retire bidirectional streams past `DEFAULT_MAX_STREAMS` without reading EOF `Ok(0)`.

#![cfg(feature = "quic-mtls")]

use std::{
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use hio_exec::{Executor, sleep, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic::{ClientCfg, Endpoint, EndpointCfg, QuicStream, ServerCfg};
use hio_quic_core::transport::DEFAULT_MAX_STREAMS;
use hio_rpc::{
  CallCtx, ConnRpcClient, MsgKind, MtlsRpcServer, RpcFrame, RpcResult, StreamRpcHandler,
  write_rpc_frame,
};
use hio_signal::ShutdownFlag;
use hio_trait::DriverCfg;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

type TestRes = Result<(), String>;

const ALPN_RPC: &[&[u8]] = &[b"anydb-rpc"];
const SVC_ECHO: u32 = 91;
const M_ECHO: u32 = 1;

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct EchoReq {
  seq: u32,
  tag: Vec<u8>,
}

#[derive(Clone)]
struct EchoHandler;

impl StreamRpcHandler<QuicStream> for EchoHandler {
  async fn handle(&self, _ctx: CallCtx, first: RpcFrame, mut stream: QuicStream) -> RpcResult<()> {
    write_rpc_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::RespOk,
        first.service_id,
        first.method_id,
        first.payload,
      ),
      true,
    )
    .await
  }
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn key_der() -> PrivateKeyDer<'static> {
  PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER))
}

fn trusted_cert() -> CertificateDer<'static> {
  CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER)
}

fn mtls_server_cfg(max_streams: u64) -> Result<ServerCfg, String> {
  let roots = ClientCfg::root_store([trusted_cert()]).map_err(|e| e.to_string())?;
  ServerCfg::mtls(
    EndpointCfg::default()
      .with_max_stream(max_streams, max_streams)
      .with_drain_ms(50),
    roots,
    vec![trusted_cert()],
    key_der(),
    ALPN_RPC,
  )
  .map_err(|e| e.to_string())
}

fn mtls_client_cfg(max_streams: u64) -> Result<ClientCfg, String> {
  let roots = ClientCfg::root_store([trusted_cert()]).map_err(|e| e.to_string())?;
  ClientCfg::mtls(
    EndpointCfg::default()
      .with_max_stream(max_streams, max_streams)
      .with_drain_ms(50),
    roots,
    vec![trusted_cert()],
    key_der(),
    ALPN_RPC,
  )
  .map_err(|e| e.to_string())
}

async fn run_mtls_unary_stream_burst(
  net: NetCore<PlatDriver>,
  initial_max_streams: u64,
  total_rpcs: u32,
) -> TestRes {
  let srv_ep = Endpoint::bind_server(
    net.clone(),
    loopback(),
    mtls_server_cfg(initial_max_streams)?,
  )
  .map_err(|e| e.to_string())?;
  let srv = Rc::new(MtlsRpcServer::new(srv_ep));
  let srv_addr = srv.local_addr().map_err(|e| e.to_string())?;
  let srv_run = Rc::clone(&srv);
  let srv_task = spawn_local(async move {
    let _ = srv_run.serve(EchoHandler).await;
  });

  let cli_ep = Rc::new(
    Endpoint::bind_client(net, loopback(), mtls_client_cfg(initial_max_streams)?)
      .map_err(|e| e.to_string())?,
  );
  let cli_stop = ShutdownFlag::new();
  let cli_task = spawn_local({
    let ep = Rc::clone(&cli_ep);
    let flag = cli_stop.clone();
    async move { ep.run(&flag).await }
  });

  let conn = timeout(
    Duration::from_secs(5),
    cli_ep.connect(srv_addr, "localhost"),
  )
  .await
  .map_err(|_| "client connect timeout".to_owned())?
  .map_err(|e| e.to_string())?;
  let client = ConnRpcClient::new(conn.clone());
  assert_eq!(conn.peer_max_streams_bidi(), initial_max_streams);

  for seq in 0..total_rpcs {
    let req = EchoReq {
      seq,
      tag: b"unary-recv-exact".to_vec(),
    };
    let resp: EchoReq = client
      .unary(SVC_ECHO, M_ECHO, &req, Some(Duration::from_secs(3)))
      .await
      .map_err(|e| format!("rpc {seq} failed: {e}"))?;
    assert_eq!(resp, req);
  }

  for _ in 0..50 {
    if conn.active_stream_cnt() == 0 {
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }

  assert_eq!(conn.active_stream_cnt(), 0);
  assert!(
    conn.peer_max_streams_bidi() > initial_max_streams,
    "expected MAX_STREAMS grant > {initial_max_streams}, got {}",
    conn.peer_max_streams_bidi()
  );

  cli_stop.set();
  let _ = timeout(Duration::from_secs(2), cli_task).await;
  srv.shutdown().await;
  let _ = timeout(Duration::from_secs(2), srv_task).await;
  Ok(())
}

fn run<F, Fut>(make: F) -> TestRes
where
  F: FnOnce(NetCore<PlatDriver>) -> Fut,
  Fut: Future<Output = TestRes>,
{
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).map_err(|e| e.to_string())?;
  let net = NetCore::new(Rc::clone(&driver));
  let fut = make(net);
  Executor::new(driver).block_on(Box::pin(fut))
}

#[test]
fn mtls_unary_recv_exact_exceeds_64_streams_and_grants_max_streams() -> TestRes {
  run(|net| run_mtls_unary_stream_burst(net, 64, 600))
}

#[test]
fn mtls_unary_recv_exact_exceeds_default_max_streams() -> TestRes {
  const _: () = assert!(DEFAULT_MAX_STREAMS >= 1024);
  run(|net| {
    run_mtls_unary_stream_burst(net, DEFAULT_MAX_STREAMS, (DEFAULT_MAX_STREAMS as u32) + 256)
  })
}
