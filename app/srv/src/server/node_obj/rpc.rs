//! Internal object RPC server and remote/local-pool peer connection helpers.

#[cfg(feature = "role-obj")]
use core::pin::pin;
use core::time::Duration;
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_server::ObjPeerConn;
#[cfg(feature = "role-obj")]
use anydb_obj_server::{DescribeDrivesResp, ObjRpcServer, PeerObjClient, PoolSlotHandle};
#[cfg(feature = "role-obj")]
use hio::spawn_local;
use hio::{Either, PlatDriver, current_net_core, select};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::RpcClient;
#[cfg(feature = "role-obj")]
use hio_rpc::ServerLimits;

#[cfg(feature = "role-obj")]
use super::super::bootstrap::ListenerHandle;
use super::super::node::{ephemeral_bind_for, plain_cfg};
#[cfg(feature = "role-obj")]
use super::super::{
  node::service_peer_addr,
  obj_adapter::{LocalDiskObj, LocalObjTarget},
};
use crate::error::{Error, Result};

#[cfg(feature = "role-obj")]
const EC_LOCAL_POOL_WAIT_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(feature = "role-obj")]
pub(super) fn spawn_obj_rpc_server(
  drive_li: &[LocalDiskObj],
  pool_handle: PoolSlotHandle<LocalObjTarget>,
  peer_base: SocketAddr,
  core_idx: usize,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let addr = service_peer_addr(peer_base, 1);
  let ep = PlainEndpoint::bind(current_net_core(), addr, plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("obj rpc bind `{addr}` failed: {err}")))?;
  let drive_uuid_li: Vec<(LocalDiskObj, [u8; 16])> =
    drive_li.iter().map(|d| (d.clone(), d.vol_uuid())).collect();
  let limits = ServerLimits::default()
    .with_max_inflight_streams(4096)
    .with_max_queued_streams(2048);
  let srv = ObjRpcServer::with_limits_multi_pool_handle(ep, drive_uuid_li, pool_handle, limits)
    .map_err(|err| Error::Server(format!("obj rpc server init failed: {err}")))?;
  let task_stop = stop.clone();
  Ok(spawn_local(async move {
    let res = {
      let mut serve = pin!(srv.serve());
      match select(task_stop.wait(), &mut serve).await {
        Either::Left(()) => {
          srv.begin_drain();
          serve
            .await
            .map_err(|err| Error::Server(format!("obj rpc serve failed: {err}")))?;
          if srv.metrics().inflight_streams > 0 || srv.metrics().queued_streams > 0 {
            let _ = hio_exec::timeout(Duration::from_secs(5), async {
              while srv.metrics().inflight_streams > 0 || srv.metrics().queued_streams > 0 {
                hio_exec::sleep(Duration::from_millis(2)).await;
              }
            })
            .await;
          } else {
            hio_exec::sleep(Duration::from_millis(15)).await;
          }
          Ok(())
        }
        Either::Right(Ok(())) => Ok(()),
        Either::Right(Err(err)) => Err(Error::Server(format!("obj rpc serve failed: {err}"))),
      }
    };
    drop(srv);
    hio::yield_now().await;
    res
  }))
}

#[cfg(feature = "role-obj")]
pub(super) async fn teardown_listeners(stop: &Shutdown, handle_li: Vec<ListenerHandle>) {
  stop.trigger();
  for mut h in handle_li {
    if hio_exec::timeout(Duration::from_millis(500), &mut h)
      .await
      .is_err()
    {
      h.abort();
    }
  }
  hio::yield_now().await;
}

pub(super) async fn sleep_stop(stop: Option<&Shutdown>, dur: Duration) -> bool {
  match stop {
    Some(s) => matches!(
      select(s.wait(), hio_exec::sleep(dur)).await,
      Either::Left(())
    ),
    None => {
      hio_exec::sleep(dur).await;
      false
    }
  }
}

pub(super) async fn connect_peer_obj_rpc(
  addr: SocketAddr,
  core_idx: usize,
  stop: Option<&Shutdown>,
  retry_budget: Option<Duration>,
) -> Result<Rc<ObjPeerConn<PlatDriver>>> {
  connect_peer_obj_rpc_with_timeout(
    addr,
    core_idx,
    stop,
    retry_budget,
    Duration::from_millis(1_500),
    Duration::from_millis(30),
  )
  .await
}

async fn connect_peer_obj_rpc_with_timeout(
  addr: SocketAddr,
  core_idx: usize,
  stop: Option<&Shutdown>,
  retry_budget: Option<Duration>,
  handshake_timeout: Duration,
  retry_pause: Duration,
) -> Result<Rc<ObjPeerConn<PlatDriver>>> {
  let ep_cfg = plain_cfg(core_idx).with_handshake_timeout(handshake_timeout);
  let ep = Rc::new(
    PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(addr), ep_cfg)
      .map_err(|err| Error::Server(format!("obj client bind failed: {err}")))?,
  );
  let deadline = retry_budget.map(|d| Instant::now() + d);
  let mut last_err: String;
  loop {
    let conn_fut = async {
      match deadline {
        Some(dl) => {
          let cap = dl
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(2_000))
            .max(Duration::from_millis(1));
          match hio_exec::timeout(cap, ep.connect(addr)).await {
            Ok(res) => res.map_err(|e| e.to_string()),
            Err(_) => Err(String::from("connect attempt timeout")),
          }
        }
        None => ep.connect(addr).await.map_err(|e| e.to_string()),
      }
    };
    let res = match stop {
      Some(s) => match select(s.wait(), conn_fut).await {
        Either::Left(()) => {
          return Err(Error::Server(String::from(
            "obj client connect aborted on stop",
          )));
        }
        Either::Right(r) => r,
      },
      None => conn_fut.await,
    };
    match res {
      Ok(conn) => return Ok(Rc::new(ObjPeerConn::new(ep, addr, RpcClient::new(conn)))),
      Err(err) => {
        last_err = err;
        let Some(dl) = deadline else { break };
        if Instant::now() >= dl {
          break;
        }
        let pause = retry_pause.min(dl.saturating_duration_since(Instant::now()));
        if sleep_stop(stop, pause).await {
          return Err(Error::Server(String::from(
            "obj client connect aborted on stop",
          )));
        }
      }
    }
  }
  Err(Error::Server(format!(
    "obj peer connect `{addr}` failed: {last_err}"
  )))
}

#[cfg(feature = "role-obj")]
pub(super) async fn connect_and_describe_peer(
  addr: SocketAddr,
  core_idx: usize,
  stop: &Shutdown,
  deadline: Instant,
) -> Result<(Rc<ObjPeerConn<PlatDriver>>, DescribeDrivesResp)> {
  let mut last_err = None;
  loop {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      break;
    }
    let peer_conn = connect_peer_obj_rpc(addr, core_idx, Some(stop), Some(rem)).await?;
    let probe: PeerObjClient<PlatDriver> =
      PeerObjClient::remote_reconnect(Rc::clone(&peer_conn), 0, Duration::from_secs(2));
    match select(stop.wait(), probe.describe_drives()).await {
      Either::Left(()) => {
        return Err(Error::Server(String::from(
          "obj peer describe aborted on stop",
        )));
      }
      Either::Right(Ok(resp)) => return Ok((peer_conn, resp)),
      Either::Right(Err(err)) => last_err = Some(err.to_string()),
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      break;
    }
    if sleep_stop(Some(stop), Duration::from_millis(30).min(rem)).await {
      return Err(Error::Server(String::from(
        "obj peer connect aborted on stop",
      )));
    }
  }
  Err(Error::Server(format!(
    "obj peer `{addr}` cold-start describe failed: {}",
    last_err.unwrap_or_else(|| String::from("timeout"))
  )))
}

#[cfg(feature = "role-obj")]
pub(super) async fn connect_local_ec_pool_client(
  addr: SocketAddr,
  core_idx: usize,
  stop: &Shutdown,
  wait_pool_ready: bool,
) -> Result<PeerObjClient<PlatDriver>> {
  let deadline = Instant::now() + EC_LOCAL_POOL_WAIT_TIMEOUT;
  let (mut client, mut last_err) = (None, None);
  while let Some(rem) = deadline
    .checked_duration_since(Instant::now())
    .filter(|d| !d.is_zero())
  {
    let cli = match client.take() {
      Some(cli) => Some(cli),
      None => {
        // Use a short loopback handshake timeout so sibling cores racing ahead of
        // core 0's UDP bind recover quickly instead of stalling 1.5s on shutdown/boot.
        match connect_peer_obj_rpc_with_timeout(
          addr,
          core_idx,
          Some(stop),
          Some(rem),
          Duration::from_millis(100),
          Duration::from_millis(10),
        )
        .await
        {
          Ok(conn) => {
            let cli = PeerObjClient::remote_pool_reconnect(conn, Duration::from_secs(5));
            if !wait_pool_ready {
              return Ok(cli);
            }
            Some(cli)
          }
          Err(err) if stop.hit() => return Err(err),
          Err(err) => {
            last_err = Some(err.to_string());
            None
          }
        }
      }
    };
    if let Some(cli) = cli {
      let rem = deadline.saturating_duration_since(Instant::now());
      if rem.is_zero() {
        break;
      }
      match select(stop.wait(), hio_exec::timeout(rem, cli.describe_drives())).await {
        Either::Left(()) => {
          return Err(Error::Server(String::from(
            "local ec pool wait aborted on stop",
          )));
        }
        Either::Right(Ok(Ok(resp))) if resp.pool_ready => return Ok(cli),
        Either::Right(Ok(Ok(_))) => client = Some(cli),
        Either::Right(Ok(Err(err))) => last_err = Some(err.to_string()),
        Either::Right(Err(_)) => break,
      }
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      break;
    }
    if sleep_stop(Some(stop), Duration::from_millis(100).min(rem)).await {
      return Err(Error::Server(String::from(
        "local ec pool wait aborted on stop",
      )));
    }
  }
  Err(Error::Server(last_err.map_or_else(
    || format!("timed out waiting for core 0 EC pool readiness at `{addr}`"),
    |err| format!("local ec pool readiness probe failed at `{addr}`: {err}"),
  )))
}
