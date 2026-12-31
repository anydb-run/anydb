//! Tests for `ObjPeerConn` failed-handshake cooldown backoff and recovery.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  error::Error,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  rc::Rc,
  time::Instant,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerObjClient};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{
  NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_exec::join_all;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[hio::test]
async fn failed_handshake_applies_cooldown_and_recovers_after_backoff() -> Result<(), Box<dyn Error>>
{
  let blackhole = UdpSocket::bind(loopback())?;
  let peer_addr = blackhole.local_addr()?;

  let cli_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 61))
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(Duration::from_millis(80)),
  )?);
  let peer_conn = Rc::new(ObjPeerConn::disconnected(cli_ep, peer_addr));
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), Duration::from_secs(2));
  let key = ObjKey::parse("conn/backoff/test")?;

  // Concurrent callers coalesce onto a single handshake attempt (~80ms).
  let t0 = Instant::now();
  let batch = join_all((0..4).map(|_| client.head(&key))).await;
  let first_elapsed = t0.elapsed();
  for res in batch {
    assert!(matches!(res, Err(ObjErr::Backend(_))));
  }
  assert!(
    first_elapsed >= Duration::from_millis(60) && first_elapsed < Duration::from_millis(250),
    "unexpected initial handshake duration: {first_elapsed:?}"
  );

  // Rapid follow-up ticks within the 150ms cooldown fail fast without dialing again.
  let t_cd = Instant::now();
  for _ in 0..8 {
    let err = client.head(&key).await;
    assert!(matches!(err, Err(ObjErr::Backend(_))));
  }
  let cd_elapsed = t_cd.elapsed();
  assert!(
    cd_elapsed < Duration::from_millis(30),
    "cooldown must short-circuit retries without waiting handshake timeout, took {cd_elapsed:?}"
  );

  // Bring up a healthy server on a new endpoint and verify set_endpoints clears backoff immediately.
  drop(blackhole);
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 62)).with_mode(PlainMode::Crc32c),
  )?;
  let live_addr = srv_ep.local_addr()?;
  let srv = ObjRpcServer::new(srv_ep, MemObjStore::new());
  let srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  // Once the 150ms cooldown expires, the next call dials again before set_endpoints recovers.
  sleep(Duration::from_millis(170)).await;
  let t_retry = Instant::now();
  let after_expiry = client.head(&key).await;
  assert!(matches!(after_expiry, Err(ObjErr::Backend(_))));
  assert!(
    t_retry.elapsed() >= Duration::from_millis(60),
    "expected dial attempt after cooldown expiry, took {:?}",
    t_retry.elapsed()
  );

  let live_set = NodeEndpointSet::single(NodeEndpoint::new(
    live_addr,
    SpiNetClass::Private,
    SpiPlaneMask::BULK,
    0,
    100,
  )?)?;
  peer_conn.set_endpoints(&live_set)?;
  client.put(&key, b"recovered", PutCond::if_absent()).await?;
  assert_eq!(client.get(&key).await?.data, b"recovered");
  assert!(!peer_conn.needs_reconnect());
  srv_task.cancel();
  Ok(())
}

#[hio::test]
async fn cancelled_inflight_connect_resets_accumulated_backoff() -> Result<(), Box<dyn Error>> {
  let blackhole = UdpSocket::bind(loopback())?;
  let peer_addr = blackhole.local_addr()?;

  let cli_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 63))
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(Duration::from_millis(80)),
  )?);
  let peer_conn = Rc::new(ObjPeerConn::disconnected(cli_ep, peer_addr));
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), Duration::from_secs(2));
  let key = ObjKey::parse("conn/backoff/cancel-reset")?;

  // Accumulate two failed handshakes (fail_streak = 2 -> 300ms cooldown).
  assert!(matches!(client.head(&key).await, Err(ObjErr::Backend(_))));
  sleep(Duration::from_millis(170)).await;
  assert!(matches!(client.head(&key).await, Err(ObjErr::Backend(_))));
  sleep(Duration::from_millis(320)).await;

  // Start a new connect flight after cooldown expiry and drop it mid-flight.
  {
    let mut inflight = pin!(client.head(&key));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(inflight.as_mut().poll(&mut cx), Poll::Pending));
  }

  // Next failure must dial immediately and reset to base 150ms cooldown instead of escalating to 600ms.
  let t_after_cancel = Instant::now();
  assert!(matches!(client.head(&key).await, Err(ObjErr::Backend(_))));
  assert!(
    t_after_cancel.elapsed() >= Duration::from_millis(55),
    "cancelled flight must clear retry_after immediately, took {:?}",
    t_after_cancel.elapsed()
  );

  // Waiting 180ms (> 150ms base, < 600ms escalated) must dial again rather than hitting stale cooldown.
  sleep(Duration::from_millis(180)).await;
  let t_base_expiry = Instant::now();
  assert!(matches!(client.head(&key).await, Err(ObjErr::Backend(_))));
  assert!(
    t_base_expiry.elapsed() >= Duration::from_millis(55),
    "fail_streak must reset to base 150ms cooldown after flight cancel, took {:?}",
    t_base_expiry.elapsed()
  );
  Ok(())
}
