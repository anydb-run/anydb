//! Internal object RPC server and remote/local-pool peer connection helpers.

#[cfg(feature = "role-obj")]
use core::pin::pin;
use core::{fmt::Display, future::Future, result::Result as CoreResult, time::Duration};
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_net::Shutdown;
#[cfg(feature = "role-obj")]
use anydb_obj_server::{DescribeDrivesResp, FreshGroup, ObjRpcHandler, PoolSlotHandle};
use anydb_obj_server::{ObjPeerConn, PeerObjClient, RemoteOnly};
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet, offset_peer_addr};
use hio::{PlatDriver, current_net_core};
use hio_exec::{Either, select};
#[cfg(feature = "role-obj")]
use hio_exec::{cold_pin, spawn_local};
#[cfg(not(feature = "quic-mtls"))]
use hio_quic_plain::PlainConn;
#[cfg(all(feature = "role-obj", not(feature = "quic-mtls")))]
use hio_quic_plain::PlainEndpointSet;
#[cfg(any(
  not(feature = "quic-mtls"),
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use hio_quic_plain::{PlainCfg, PlainEndpoint};
#[cfg(not(feature = "quic-mtls"))]
use hio_rpc::NetClass as RpcNetClass;
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hio_rpc::{MAX_PATHS, PathMeta, Plane, PlaneMask};
#[cfg(feature = "role-obj")]
use hio_rpc::{MultiPathCfg, SchedMode};
#[cfg(all(feature = "role-obj", feature = "quic-mtls"))]
use hio_rpc::{PeerRpcSetServer, ServerLimits};
#[cfg(all(feature = "role-obj", not(feature = "quic-mtls")))]
use hio_rpc::{RpcSetServer, ServerLimits};

#[cfg(feature = "role-obj")]
use super::super::bootstrap::{ListenerHandle, drain_rpc_server};
#[cfg(any(
  not(feature = "quic-mtls"),
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use super::super::node::plain_cfg;
#[cfg(feature = "quic-mtls")]
use super::super::node::rpc_to_spi_net_class;
#[cfg(feature = "role-obj")]
use super::super::obj_adapter::{LocalDiskObj, LocalObjTarget};
#[cfg(feature = "quic-mtls")]
use super::super::peer_mtls::{
  DEFAULT_PEER_ALPN, PeerClientDialer, PeerClientEndpoint, PeerTransportCfg,
};
use super::super::{
  node::{resolve_net_class, spi_to_rpc_net_class},
  obj_adapter::NodeObjStore,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

pub(super) mod wait;
use wait::{attempt_timeout, sleep_stop};

#[cfg(feature = "quic-mtls")]
pub type PeerObjRpcConn = PeerRpcConn<PlatDriver>;
#[cfg(not(feature = "quic-mtls"))]
pub type PeerObjRpcConn = PlainConn<PlatDriver>;

#[derive(Clone, Copy, Default)]
pub(super) struct PeerRpcSecurity<'a> {
  pub(super) endpoints: Option<&'a NodeEndpointSet>,
  pub(super) peer_mtls: Option<&'a ResolvedPeerMtlsCfg>,
}

pub(super) fn peer_security(cfg: &DaemonCfg) -> PeerRpcSecurity<'_> {
  PeerRpcSecurity {
    endpoints: cfg.dir_services.advertise_endpoint_li.as_ref(),
    peer_mtls: cfg.dir_services.peer_mtls.as_ref(),
  }
}

pub(super) fn wrap_remote_obj_store(
  client: Rc<PeerObjClient<PlatDriver, RemoteOnly, PeerObjRpcConn>>,
) -> NodeObjStore {
  #[cfg(feature = "quic-mtls")]
  {
    NodeObjStore::RemotePeer(client)
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    NodeObjStore::Remote(client)
  }
}

fn srv_err(ctx: &str, err: impl Display) -> Error {
  Error::Server(format!("{ctx}: {err}"))
}

/// Parameters for binding the per-core internal object RPC server.
#[cfg(feature = "role-obj")]
pub(super) struct ObjRpcBindSpec<'a> {
  pub(super) drive_li: &'a [LocalDiskObj],
  pub(super) group: Option<FreshGroup>,
  pub(super) pool_handle: PoolSlotHandle<LocalObjTarget>,
  pub(super) peer_base_li: &'a [SocketAddr],
  pub(super) sec: PeerRpcSecurity<'a>,
  pub(super) core_idx: usize,
}

/// Binds the object RPC server on every configured peer listen address.
#[cfg(feature = "role-obj")]
pub(super) fn spawn_obj_rpc_server_li(
  spec: ObjRpcBindSpec<'_>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let ObjRpcBindSpec {
    drive_li,
    group,
    pool_handle,
    peer_base_li,
    sec,
    core_idx,
  } = spec;
  let PeerRpcSecurity {
    endpoints,
    peer_mtls,
  } = sec;
  if peer_base_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "obj rpc server requires at least one peer_listen address",
    )));
  }
  let drive_uuid_li: Vec<(LocalDiskObj, [u8; 16])> =
    drive_li.iter().map(|d| (d.clone(), d.vol_uuid())).collect();
  let limits = ServerLimits::default()
    .with_max_inflight_streams(4096)
    .with_max_queued_streams(2048);
  let fresh = group.filter(|_| drive_li.iter().all(LocalDiskObj::formatted_here));
  let addr_li: Vec<SocketAddr> = peer_base_li
    .iter()
    .map(|b| offset_peer_addr(*b, 1))
    .collect();
  #[cfg(feature = "quic-mtls")]
  let srv: ObjRpcSetServer = {
    let transport = with_obj_rpc_streams(PeerTransportCfg::from_resolved(
      core_idx,
      peer_mtls,
      DEFAULT_PEER_ALPN,
    )?);
    let split = transport.split_service_listen_addrs(&addr_li, endpoints, 1, true)?;
    transport
      .bind_peer_server(current_net_core(), &split, limits)
      .map_err(|e| srv_err(&format!("obj rpc bind `{addr_li:?}` failed"), e))?
  };
  #[cfg(not(feature = "quic-mtls"))]
  let srv: ObjRpcSetServer = {
    if peer_mtls.is_some() {
      return Err(Error::Invalid(String::from(
        "peer_mtls requires the `quic-mtls` feature",
      )));
    }
    if addr_li
      .iter()
      .any(|&a| resolve_net_class(a, endpoints, 1) == SpiNetClass::Public)
    {
      return Err(Error::Invalid(String::from(
        "NetClass::Public peer endpoints require the `quic-mtls` feature",
      )));
    }
    let ep_set = PlainEndpointSet::bind_all(current_net_core(), &addr_li, obj_plain_cfg(core_idx))
      .map_err(|e| srv_err(&format!("obj rpc bind `{addr_li:?}` failed"), e))?;
    RpcSetServer::with_limits(ep_set, limits)
  };
  let handler = ObjRpcHandler::new_multi_with_pool_handle(drive_uuid_li, pool_handle)
    .map_err(|e| srv_err("obj rpc server init failed", e))?
    .with_fresh_mount(fresh);
  Ok(spawn_obj_serve_loop(stop, srv, handler))
}

#[cfg(all(feature = "role-obj", feature = "quic-mtls"))]
type ObjRpcSetServer = PeerRpcSetServer<PlatDriver>;
#[cfg(all(feature = "role-obj", not(feature = "quic-mtls")))]
type ObjRpcSetServer = RpcSetServer<PlatDriver>;

#[cfg(feature = "role-obj")]
fn spawn_obj_serve_loop(
  stop: &Shutdown,
  srv: ObjRpcSetServer,
  handler: ObjRpcHandler<LocalDiskObj, LocalObjTarget>,
) -> ListenerHandle {
  let task_stop = stop.clone();
  spawn_local(cold_pin(move || async move {
    let res = {
      let mut serve = pin!(srv.serve(handler));
      match select(task_stop.wait(), &mut serve).await {
        Either::Left(()) => {
          srv.begin_drain();
          serve
            .await
            .map_err(|err| Error::Server(format!("obj rpc serve failed: {err}")))?;
          drain_rpc_server(&srv).await;
          Ok(())
        }
        Either::Right(Ok(())) => Ok(()),
        Either::Right(Err(err)) => Err(Error::Server(format!("obj rpc serve failed: {err}"))),
      }
    };
    hio_exec::yield_now().await;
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
  hio_exec::yield_now().await;
}

const LOOPBACK_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(1_500);
const CROSS_NODE_PEER_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(3_500);
const OBJ_POOL_RPC_TIMEOUT: Duration = Duration::from_secs(45);
/// QUIC stream concurrency limit aligned with `ServerLimits::with_max_inflight_streams(4096)`.
const OBJ_RPC_MAX_STREAMS: u64 = 4096;

#[cfg(feature = "quic-mtls")]
pub(super) fn with_obj_rpc_streams(mut transport: PeerTransportCfg) -> PeerTransportCfg {
  transport.plain_cfg = transport
    .plain_cfg
    .with_max_streams_bidi(OBJ_RPC_MAX_STREAMS);
  let ep_cfg = transport
    .endpoint_cfg
    .clone()
    .with_max_stream(OBJ_RPC_MAX_STREAMS, OBJ_RPC_MAX_STREAMS);
  transport.with_endpoint_cfg(ep_cfg)
}

#[cfg(any(
  not(feature = "quic-mtls"),
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
fn obj_plain_cfg(core_idx: usize) -> PlainCfg {
  plain_cfg(core_idx).with_max_streams_bidi(OBJ_RPC_MAX_STREAMS)
}

pub(super) fn peer_handshake_timeout(addr: SocketAddr) -> Duration {
  if addr.ip().is_loopback() {
    LOOPBACK_PEER_HANDSHAKE_TIMEOUT
  } else {
    CROSS_NODE_PEER_HANDSHAKE_TIMEOUT
  }
}

async fn finish_dial<Fut, E>(
  cap: Option<Duration>,
  stop: Option<&Shutdown>,
  fut: Fut,
) -> Result<CoreResult<PeerObjRpcConn, String>>
where
  Fut: Future<Output = CoreResult<PeerObjRpcConn, E>>,
  E: Display,
{
  let timed = async {
    match cap {
      Some(c) if c.is_zero() => Err(String::from("connect attempt timeout")),
      Some(c) => hio_exec::timeout(c, fut).await.map_or_else(
        |_| Err(String::from("connect attempt timeout")),
        |r| r.map_err(|e| e.to_string()),
      ),
      None => fut.await.map_err(|e| e.to_string()),
    }
  };
  match stop {
    Some(s) => match select(s.wait(), timed).await {
      Either::Left(()) => Err(Error::Stopped),
      Either::Right(r) => Ok(r),
    },
    None => Ok(timed.await),
  }
}

enum ObjDialState {
  #[cfg(feature = "quic-mtls")]
  Peer(Rc<PeerClientEndpoint<PlatDriver>>),
  #[cfg(not(feature = "quic-mtls"))]
  Plain {
    core_idx: usize,
    handshake_timeout: Duration,
    v4: Option<Rc<PlainEndpoint<PlatDriver>>>,
    v6: Option<Rc<PlainEndpoint<PlatDriver>>>,
  },
}

impl ObjDialState {
  fn new(
    paths: &[PathMeta],
    core_idx: usize,
    peer_mtls: Option<&ResolvedPeerMtlsCfg>,
    handshake_timeout: Duration,
  ) -> Result<Self> {
    #[cfg(feature = "quic-mtls")]
    {
      let effective_timeout = if paths.iter().all(|m| m.addr.ip().is_loopback()) {
        handshake_timeout.min(LOOPBACK_PEER_HANDSHAKE_TIMEOUT)
      } else {
        handshake_timeout.max(CROSS_NODE_PEER_HANDSHAKE_TIMEOUT)
      };
      let mut transport = with_obj_rpc_streams(PeerTransportCfg::from_resolved(
        core_idx,
        peer_mtls,
        DEFAULT_PEER_ALPN,
      )?);
      transport.plain_cfg = transport
        .plain_cfg
        .with_handshake_timeout(effective_timeout);
      let ep_cfg = transport
        .endpoint_cfg
        .clone()
        .with_handshake_timeout(effective_timeout);
      transport = transport.with_endpoint_cfg(ep_cfg);
      for meta in paths {
        transport.wire_mode_for(rpc_to_spi_net_class(meta.net_class), true)?;
      }
      Ok(Self::Peer(Rc::new(PeerClientEndpoint::new(
        current_net_core(),
        transport,
      ))))
    }
    #[cfg(not(feature = "quic-mtls"))]
    {
      if peer_mtls.is_some() {
        return Err(Error::Invalid(String::from(
          "peer_mtls requires the `quic-mtls` feature",
        )));
      }
      if paths.iter().any(|p| p.net_class == RpcNetClass::Public) {
        return Err(Error::Invalid(String::from(
          "NetClass::Public peer endpoints require the `quic-mtls` feature",
        )));
      }
      Ok(Self::Plain {
        core_idx,
        handshake_timeout,
        v4: None,
        v6: None,
      })
    }
  }

  async fn dial_one(
    &mut self,
    meta: PathMeta,
    cap: Option<Duration>,
    stop: Option<&Shutdown>,
  ) -> Result<CoreResult<PeerObjRpcConn, String>> {
    match self {
      #[cfg(feature = "quic-mtls")]
      Self::Peer(ep) => {
        let nc = rpc_to_spi_net_class(meta.net_class);
        finish_dial(cap, stop, ep.connect_addr(meta.addr, nc, true)).await
      }
      #[cfg(not(feature = "quic-mtls"))]
      Self::Plain {
        core_idx,
        handshake_timeout,
        v4,
        v6,
      } => {
        let ep = ec_pool_endpoint_for(meta.addr, *core_idx, *handshake_timeout, v4, v6)?;
        finish_dial(cap, stop, ep.connect(meta.addr)).await
      }
    }
  }

  fn build_peer_conn(
    &mut self,
    conns: Vec<(PathMeta, PeerObjRpcConn)>,
    primary_addr: SocketAddr,
  ) -> Result<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
    let ctx = format!("obj peer connect `{primary_addr}` failed");
    match self {
      #[cfg(feature = "quic-mtls")]
      Self::Peer(ep) => {
        let dialer = Rc::new(PeerClientDialer::new(Rc::clone(ep), true));
        Ok(Rc::new(
          ObjPeerConn::with_dialer_bulk_conns(dialer, conns).map_err(|e| srv_err(&ctx, e))?,
        ))
      }
      #[cfg(not(feature = "quic-mtls"))]
      Self::Plain { v4, v6, .. } => {
        let first_v6 = conns
          .first()
          .ok_or_else(|| Error::Server(String::from("obj client connection missing")))?
          .0
          .addr
          .is_ipv6();
        let (ep, alt) = if first_v6 {
          (v6.take(), v4.take())
        } else {
          (v4.take(), v6.take())
        };
        let ep = ep.ok_or_else(|| Error::Server(String::from("obj client endpoint missing")))?;
        let conn = ObjPeerConn::with_bulk_conns(ep, conns).map_err(|e| srv_err(&ctx, e))?;
        let conn = if let Some(alt_ep) = alt {
          conn.with_alt_endpoint(alt_ep)
        } else {
          conn
        };
        Ok(Rc::new(conn))
      }
    }
  }
}

/// Parameters for connecting a peer object RPC handle over bulk paths.
pub(super) struct PeerConnectSpec<'a> {
  pub(super) paths: &'a [PathMeta],
  pub(super) core_idx: usize,
  pub(super) peer_mtls: Option<&'a ResolvedPeerMtlsCfg>,
  pub(super) stop: Option<&'a Shutdown>,
  pub(super) deadline: Option<Instant>,
  pub(super) handshake_timeout: Duration,
  pub(super) retry_pause: Duration,
}

/// Connects one peer object RPC handle over up to `MAX_PATHS` bulk paths.
pub(super) async fn connect_peer_obj_rpc_paths(
  spec: PeerConnectSpec<'_>,
) -> Result<Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> {
  let PeerConnectSpec {
    paths,
    core_idx,
    peer_mtls,
    stop,
    deadline,
    handshake_timeout,
    retry_pause,
  } = spec;
  let bulk_paths: Vec<PathMeta> = paths
    .iter()
    .copied()
    .filter(|m| m.planes.contains(Plane::Bulk))
    .take(MAX_PATHS)
    .collect();
  let primary_addr = bulk_paths
    .first()
    .ok_or_else(|| {
      Error::Invalid(String::from(
        "obj peer connect requires at least one BULK path",
      ))
    })?
    .addr;
  let mut dial = ObjDialState::new(&bulk_paths, core_idx, peer_mtls, handshake_timeout)?;
  let mut last_err = String::from("connect attempt timeout");
  loop {
    let (mut conns, mut path_err) = (Vec::new(), None);
    for meta in &bulk_paths {
      let cap = deadline.map(|dl| {
        let now = Instant::now();
        attempt_timeout(dl, now)
          .max(handshake_timeout)
          .min(dl.saturating_duration_since(now))
      });
      match dial.dial_one(*meta, cap, stop).await? {
        Ok(conn) => conns.push((meta.with_planes(PlaneMask::BULK), conn)),
        Err(err) => path_err = Some(err),
      }
    }
    if !conns.is_empty() {
      return dial.build_peer_conn(conns, primary_addr);
    }
    last_err = path_err.unwrap_or(last_err);
    let Some(dl) = deadline.filter(|&dl| Instant::now() < dl) else {
      break;
    };
    if sleep_stop(
      stop,
      retry_pause.min(dl.saturating_duration_since(Instant::now())),
    )
    .await
    {
      return Err(Error::Stopped);
    }
  }
  Err(Error::Server(format!(
    "obj peer connect `{primary_addr}` failed: {last_err}"
  )))
}

fn bulk_meta(addr: SocketAddr, sec: PeerRpcSecurity<'_>) -> PathMeta {
  let net_class = resolve_net_class(addr, sec.endpoints, 1);
  let nic_group = sec
    .endpoints
    .and_then(|eps| {
      eps
        .as_slice()
        .iter()
        .find(|ep| ep.addr == addr || offset_peer_addr(ep.addr, 1) == addr)
        .map(|ep| ep.nic_group)
    })
    .unwrap_or_else(|| u8::from(net_class == SpiNetClass::Public));
  PathMeta::new(addr)
    .with_net_class(spi_to_rpc_net_class(net_class))
    .with_planes(PlaneMask::BULK)
    .with_nic_group(nic_group)
    .with_weight(100)
}

/// Connects a multi-path logical object pool client across all configured remote peer endpoints.
pub(super) async fn connect_remote_obj_pool(
  addrs: &[SocketAddr],
  core_idx: usize,
  sec: PeerRpcSecurity<'_>,
  stop: &Shutdown,
) -> Result<(NodeObjStore, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>)> {
  if addrs.is_empty() {
    return Err(Error::Server(String::from(
      "no reachable obj_peer_li endpoints",
    )));
  }
  let paths: Vec<PathMeta> = addrs
    .iter()
    .take(MAX_PATHS)
    .map(|&a| bulk_meta(a, sec))
    .collect();
  let handshake_timeout = if addrs.iter().all(|addr| addr.ip().is_loopback()) {
    LOOPBACK_PEER_HANDSHAKE_TIMEOUT
  } else {
    CROSS_NODE_PEER_HANDSHAKE_TIMEOUT
  };
  let peer_conn = connect_peer_obj_rpc_paths(PeerConnectSpec {
    paths: &paths,
    core_idx,
    peer_mtls: sec.peer_mtls,
    stop: Some(stop),
    deadline: None,
    handshake_timeout,
    retry_pause: Duration::from_millis(30),
  })
  .await?;
  let client =
    PeerObjClient::remote_conn_pool_reconnect(Rc::clone(&peer_conn), OBJ_POOL_RPC_TIMEOUT);
  Ok((wrap_remote_obj_store(Rc::new(client)), peer_conn))
}

#[cfg(feature = "role-obj")]
pub(super) async fn connect_and_describe_peer(
  addr: SocketAddr,
  core_idx: usize,
  sec: PeerRpcSecurity<'_>,
  stop: &Shutdown,
  deadline: Instant,
) -> Result<(
  Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>,
  DescribeDrivesResp,
)> {
  let (meta, hs) = (bulk_meta(addr, sec), peer_handshake_timeout(addr));
  let mut last_err = None;
  while Instant::now() < deadline {
    let peer_conn = connect_peer_obj_rpc_paths(PeerConnectSpec {
      paths: &[meta],
      core_idx,
      peer_mtls: sec.peer_mtls,
      stop: Some(stop),
      deadline: Some(deadline),
      handshake_timeout: hs,
      retry_pause: Duration::from_millis(30),
    })
    .await?;
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      break;
    }
    // The RPC timeout alone does not cover a reconnect during description.
    let probe = hio_exec::timeout(rem, peer_conn.mounted_drives(Duration::from_secs(2)));
    match select(stop.wait(), probe).await {
      Either::Left(()) => {
        return Err(Error::Stopped);
      }
      Either::Right(Ok(Ok(resp))) => return Ok((peer_conn, resp)),
      Either::Right(Ok(Err(err))) => last_err = Some(err.to_string()),
      Either::Right(Err(_)) => break,
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() || sleep_stop(Some(stop), Duration::from_millis(30).min(rem)).await {
      return if rem.is_zero() {
        break;
      } else {
        Err(Error::Stopped)
      };
    }
  }
  Err(Error::Server(format!(
    "obj peer `{addr}` cold-start describe failed: {}",
    last_err.unwrap_or_else(|| String::from("timeout"))
  )))
}

/// Connects the local EC pool client on one or more peer listen addresses.
#[cfg(feature = "role-obj")]
pub(super) async fn connect_local_ec_pool_client_li(
  paths: &[PathMeta],
  core_idx: usize,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  stop: &Shutdown,
  wait_pool_ready: bool,
  deadline: Instant,
) -> Result<NodeObjStore> {
  let Some(&first_path) = paths.first() else {
    return Err(Error::Invalid(String::from(
      "local ec pool client requires at least one peer address",
    )));
  };
  let (mut client, mut last_err) = (None, None);
  while Instant::now() < deadline {
    let cli = match client.take() {
      Some(cli) => Some(cli),
      None => {
        // Use a short loopback handshake timeout so sibling cores racing ahead of
        // core 0's UDP bind recover quickly instead of stalling 1.5s on shutdown/boot.
        let conn_res = connect_peer_obj_rpc_paths(PeerConnectSpec {
          paths,
          core_idx,
          peer_mtls,
          stop: Some(stop),
          deadline: Some(deadline),
          handshake_timeout: Duration::from_millis(100),
          retry_pause: Duration::from_millis(10),
        })
        .await
        .map(|conn| {
          Rc::new(PeerObjClient::remote_conn_pool_reconnect(
            conn,
            OBJ_POOL_RPC_TIMEOUT,
          ))
        });
        match conn_res {
          Ok(cli) if !wait_pool_ready => return Ok(wrap_remote_obj_store(cli)),
          Ok(cli) => Some(cli),
          Err(err @ Error::Invalid(_)) => return Err(err),
          Err(err) if stop.hit() => return Err(err),
          Err(err) => {
            last_err = Some(err.to_string());
            None
          }
        }
      }
    };
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      break;
    }
    if let Some(cli) = cli {
      match select(stop.wait(), hio_exec::timeout(rem, cli.describe_drives())).await {
        Either::Left(()) => {
          return Err(Error::Stopped);
        }
        Either::Right(Ok(Ok(resp))) if resp.pool_ready => return Ok(wrap_remote_obj_store(cli)),
        Either::Right(Ok(Ok(_))) => client = Some(cli),
        Either::Right(Ok(Err(err))) => last_err = Some(err.to_string()),
        Either::Right(Err(_)) => break,
      }
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() || sleep_stop(Some(stop), Duration::from_millis(100).min(rem)).await {
      return if rem.is_zero() {
        break;
      } else {
        Err(Error::Stopped)
      };
    }
  }
  let target = if paths.len() == 1 {
    format!("`{}`", first_path.addr)
  } else {
    let addrs: Vec<SocketAddr> = paths.iter().map(|p| p.addr).collect();
    format!("`{addrs:?}`")
  };
  Err(Error::Server(last_err.map_or_else(
    || format!("timed out waiting for core 0 EC pool readiness at {target}"),
    |err| format!("local ec pool readiness probe failed at {target}: {err}"),
  )))
}

/// Returns the `MultiPathCfg` aligned with `obj/server/src/conn/bulk.rs` (`bulk_mp_cfg`).
#[cfg(feature = "role-obj")]
#[must_use]
pub fn local_ec_pool_mp_cfg() -> MultiPathCfg {
  MultiPathCfg {
    fail_threshold: 1,
    bulk_sched: SchedMode::BandwidthWeighted,
    ..MultiPathCfg::default()
  }
}

/// Returns a cached ephemeral endpoint matching `addr`'s IP family.
#[cfg(any(
  not(feature = "quic-mtls"),
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) fn ec_pool_endpoint_for(
  addr: SocketAddr,
  core_idx: usize,
  handshake_timeout: Duration,
  v4_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
  v6_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  let slot = if addr.is_ipv6() { v6_ep } else { v4_ep };
  if let Some(ep) = slot {
    return Ok(Rc::clone(ep));
  }
  let effective_timeout = if addr.ip().is_loopback() {
    handshake_timeout.min(LOOPBACK_PEER_HANDSHAKE_TIMEOUT)
  } else {
    handshake_timeout.max(CROSS_NODE_PEER_HANDSHAKE_TIMEOUT)
  };
  let cfg = obj_plain_cfg(core_idx)
    .with_handshake_timeout(effective_timeout)
    .with_accept_enabled(false);
  let bind = super::super::node::ephemeral_bind_for(addr);
  let ep = Rc::new(
    PlainEndpoint::bind(current_net_core(), bind, cfg)
      .map_err(|err| Error::Server(format!("obj client bind failed: {err}")))?,
  );
  *slot = Some(Rc::clone(&ep));
  Ok(ep)
}
