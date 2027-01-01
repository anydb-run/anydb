//! Mixed plaintext CRC32C and mTLS/AEAD QUIC peer transport helpers for `anydb-compactd`.

#[cfg(feature = "quic-mtls")]
use core::cell::Cell;
use core::{hash::BuildHasher, time::Duration};
use std::{cell::RefCell, net::SocketAddr, process, rc::Rc};

use anydb_obj_server::PeerObjClient;
#[cfg(feature = "quic-mtls")]
use anydb_obj_server::RemoteOnly;
use anydb_spi_obj::ObjResult;
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet, offset_peer_addr};
use hio_exec::timeout;
#[cfg(feature = "quic-mtls")]
use hio_exec::{JoinHandle, spawn_local};
#[cfg(feature = "quic-mtls")]
use hio_quic::{ClientCfg, Endpoint, EndpointCfg};
use hio_quic_plain::{DEFAULT_MAX_UDP, DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainMode};
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hio_rpc::{
  EcfBlestPathSelector, MultiPathCfg, MultiPathRpcClient, NetClass, RpcConn, SchedMode,
};
#[cfg(feature = "quic-mtls")]
use hio_sync::AbortSource;
use ihash::IBuildHasher;
#[cfg(feature = "quic-mtls")]
use log::warn;
use mapped_cidr::classify_ip;

use super::WorkerErr;
use crate::{
  config::CompactCfg,
  rt::{PlatDriver, current_net_core},
};

#[cfg(feature = "quic-mtls")]
const COMPACT_PEER_ALPN: &[&[u8]] = &[b"anydb-peer-rpc"];

/// Default idle timeout for long-lived inter-node RPC links.
const PEER_LINK_IDLE_TIMEOUT: Duration = Duration::from_secs(120);

/// Default idle timeout in milliseconds for mTLS QUIC inter-node RPC links.
#[cfg(feature = "quic-mtls")]
const PEER_LINK_IDLE_TIMEOUT_MS: u64 = 120_000;

#[cfg(feature = "quic-mtls")]
pub(super) type CompactConn = PeerRpcConn<PlatDriver>;
#[cfg(not(feature = "quic-mtls"))]
pub(super) type CompactConn = PlainConn<PlatDriver>;

pub(super) type CompactMp = MultiPathRpcClient<CompactConn>;

#[cfg(feature = "quic-mtls")]
pub(super) type CompactPeerClient = PeerObjClient<PlatDriver, RemoteOnly, CompactConn>;
#[cfg(not(feature = "quic-mtls"))]
pub(super) type CompactPeerClient = PeerObjClient<PlatDriver>;

/// Resolves `addr`'s network class against explicit `endpoints` (exact match first, then
/// `ep.addr + port_offset`), falling back to IP block inference.
pub(super) fn resolve_peer_net_class(
  addr: SocketAddr,
  endpoints: Option<&NodeEndpointSet>,
  port_offset: u16,
) -> SpiNetClass {
  if let Some(set) = endpoints {
    if let Some(ep) = set.iter().find(|ep| ep.addr == addr) {
      return ep.net_class;
    }
    if port_offset > 0
      && let Some(ep) = set
        .iter()
        .find(|ep| offset_peer_addr(ep.addr, port_offset) == addr)
    {
      return ep.net_class;
    }
  }
  if classify_ip(addr.ip()).is_private_reach() {
    SpiNetClass::Private
  } else {
    SpiNetClass::Public
  }
}

pub(super) fn to_rpc_net_class(net_class: SpiNetClass) -> NetClass {
  match net_class {
    SpiNetClass::Private => NetClass::Private,
    SpiNetClass::Public => NetClass::Public,
  }
}

pub(super) fn is_conn_alive(conn: &CompactConn) -> bool {
  !conn.is_closed() && !conn.is_peer_draining()
}

/// Builds a `BULK`-only multi-path client whose default scheduler is bandwidth weighted.
pub(super) fn new_bulk_mp() -> CompactMp {
  let cfg = MultiPathCfg {
    fail_threshold: 1,
    bulk_sched: SchedMode::BandwidthWeighted,
    ..MultiPathCfg::default()
  };
  MultiPathRpcClient::new(cfg, EcfBlestPathSelector::new())
}

pub(super) fn build_peer_client(
  rpc: Rc<CompactMp>,
  conns: Vec<(SocketAddr, CompactConn)>,
  rpc_timeout: Duration,
) -> ObjResult<CompactPeerClient> {
  // Target `POOL_DRIVE_ID` so multi-drive/EC `anydbd` servers route to `PoolCluster`
  // rather than raw physical drive 0 (single-drive test servers also resolve it to drive 0).
  PeerObjClient::remote_conn_pool_multipath(rpc, conns, rpc_timeout)
}

fn client_route_tag(node_id: &str, ep_idx: usize) -> u8 {
  let hash = IBuildHasher::default().hash_one((node_id, process::id(), ep_idx));
  // DcidRoute embeds an 8-bit client discriminator tag.
  (hash & 0xFF) as u8
}

#[cfg(feature = "quic-mtls")]
struct MtlsClientSlot {
  ep: Rc<Endpoint<PlatDriver>>,
  abort: AbortSource,
  exited: Rc<Cell<bool>>,
  task: Option<JoinHandle<()>>,
}

#[cfg(feature = "quic-mtls")]
impl Drop for MtlsClientSlot {
  fn drop(&mut self) {
    self.abort.abort();
    self.ep.begin_drain();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

/// Per-worker endpoint cache dialing plaintext CRC32C (`Private`) and mTLS/AEAD (`Public`).
pub(super) struct CompactTransportPool {
  node_id: Box<str>,
  plain_eps: RefCell<Vec<(SocketAddr, Rc<PlainEndpoint<PlatDriver>>)>>,
  #[cfg(feature = "quic-mtls")]
  client_mtls: Option<ClientCfg>,
  #[cfg(feature = "quic-mtls")]
  mtls_eps: RefCell<Vec<(SocketAddr, MtlsClientSlot)>>,
}

impl CompactTransportPool {
  pub(super) fn new(cfg: &CompactCfg) -> Result<Self, WorkerErr> {
    #[cfg(feature = "quic-mtls")]
    let client_mtls = match cfg.peer_mtls.as_ref() {
      Some(creds) => {
        let ep_cfg = EndpointCfg::default()
          .with_identity(DcidRoute::new(0, client_route_tag(&cfg.node_id, 0)))
          .with_idle_ms(PEER_LINK_IDLE_TIMEOUT_MS);
        let cli_cfg = ClientCfg::mtls_from_pem_files(
          ep_cfg,
          &creds.peer_ca_cert,
          &creds.peer_cert,
          &creds.peer_key,
          COMPACT_PEER_ALPN,
        )
        .map_err(|err| {
          WorkerErr::ObjUnreachable(format!("invalid peer client mTLS PEM: {err}").into_boxed_str())
        })?;
        Some(cli_cfg)
      }
      None => None,
    };
    #[cfg(not(feature = "quic-mtls"))]
    if cfg.peer_mtls.is_some() {
      return Err(WorkerErr::ObjUnreachable(Box::from(
        "peer mTLS configuration requires the `quic-mtls` feature",
      )));
    }
    Ok(Self {
      node_id: Box::from(cfg.node_id.as_str()),
      plain_eps: RefCell::new(Vec::new()),
      #[cfg(feature = "quic-mtls")]
      client_mtls,
      #[cfg(feature = "quic-mtls")]
      mtls_eps: RefCell::new(Vec::new()),
    })
  }

  pub(super) fn has_client_mtls(&self) -> bool {
    #[cfg(feature = "quic-mtls")]
    {
      self.client_mtls.is_some()
    }
    #[cfg(not(feature = "quic-mtls"))]
    {
      false
    }
  }

  fn get_or_bind_plain(
    &self,
    bind_addr: SocketAddr,
  ) -> Result<Rc<PlainEndpoint<PlatDriver>>, String> {
    {
      let cache = self.plain_eps.borrow();
      if let Some((_, ep)) = cache.iter().find(|(addr, _)| *addr == bind_addr) {
        return Ok(Rc::clone(ep));
      }
    }
    let ep_idx = self.plain_eps.borrow().len();
    let tag = client_route_tag(&self.node_id, ep_idx);
    let plain_cfg = PlainCfg::new(DcidRoute::new(0, tag))
      .with_mode(PlainMode::Crc32c)
      .with_max_udp(DEFAULT_MAX_UDP)
      .with_idle_timeout(PEER_LINK_IDLE_TIMEOUT)
      .with_max_streams_bidi(100_000)
      .with_accept_enabled(false);
    let core = current_net_core()?;
    let ep = PlainEndpoint::bind(core, bind_addr, plain_cfg)
      .map_err(|err| format!("bind {bind_addr} failed: {err}"))?;
    let ep = Rc::new(ep);
    self
      .plain_eps
      .borrow_mut()
      .push((bind_addr, Rc::clone(&ep)));
    Ok(ep)
  }

  async fn dial_plain(
    &self,
    bind_addr: SocketAddr,
    target: SocketAddr,
    probe_dur: Duration,
  ) -> Result<PlainConn<PlatDriver>, String> {
    let ep = self.get_or_bind_plain(bind_addr)?;
    match timeout(probe_dur, ep.connect(target)).await {
      Ok(Ok(conn)) => Ok(conn),
      Ok(Err(err)) => Err(format!("connect {target} failed: {err}")),
      Err(_) => Err(format!("connect {target} timed out after {probe_dur:?}")),
    }
  }

  #[cfg(feature = "quic-mtls")]
  fn get_or_bind_mtls(
    &self,
    bind_addr: SocketAddr,
    cli_cfg: &ClientCfg,
  ) -> Result<Rc<Endpoint<PlatDriver>>, String> {
    let mut cache = self.mtls_eps.borrow_mut();
    if let Some(pos) = cache.iter().position(|(addr, _)| *addr == bind_addr) {
      if !cache[pos].1.exited.get() {
        return Ok(Rc::clone(&cache[pos].1.ep));
      }
      cache.swap_remove(pos);
    }
    let core = current_net_core()?;
    let ep = Rc::new(
      Endpoint::bind_client(core, bind_addr, cli_cfg.clone())
        .map_err(|err| format!("bind mTLS client endpoint {bind_addr} failed: {err}"))?,
    );
    let abort = AbortSource::new();
    let exited = Rc::new(Cell::new(false));
    let ep_run = Rc::clone(&ep);
    let abort_tok = abort.token();
    let exited_run = Rc::clone(&exited);
    let task = spawn_local(async move {
      if let Err(err) = ep_run.run_with_abort(&abort_tok).await {
        warn!("mTLS client endpoint {bind_addr} exited with error: {err}");
      }
      exited_run.set(true);
      ep_run.begin_drain();
    });
    cache.push((
      bind_addr,
      MtlsClientSlot {
        ep: Rc::clone(&ep),
        abort,
        exited,
        task: Some(task),
      },
    ));
    Ok(ep)
  }

  pub(super) async fn dial(
    &self,
    bind_addr: SocketAddr,
    target: SocketAddr,
    net_class: NetClass,
    probe_dur: Duration,
  ) -> Result<CompactConn, String> {
    match net_class {
      NetClass::Private => {
        let conn = self.dial_plain(bind_addr, target, probe_dur).await?;
        #[cfg(feature = "quic-mtls")]
        {
          Ok(PeerRpcConn::Plain(conn))
        }
        #[cfg(not(feature = "quic-mtls"))]
        {
          Ok(conn)
        }
      }
      NetClass::Public => {
        #[cfg(feature = "quic-mtls")]
        {
          let cli_cfg = self.client_mtls.as_ref().ok_or_else(|| {
            String::from(
              "NetClass::Public peer link requires mTLS credentials (peer_ca_cert, peer_cert, peer_key)",
            )
          })?;
          let ep = self.get_or_bind_mtls(bind_addr, cli_cfg)?;
          let server_name = target.ip().to_string();
          match timeout(probe_dur, ep.connect(target, &server_name)).await {
            Ok(Ok(conn)) => Ok(PeerRpcConn::Mtls(conn)),
            Ok(Err(err)) => Err(format!("mTLS connect {target} failed: {err}")),
            Err(_) => Err(format!(
              "mTLS connect {target} timed out after {probe_dur:?}"
            )),
          }
        }
        #[cfg(not(feature = "quic-mtls"))]
        {
          let _ = (bind_addr, target, probe_dur);
          Err(String::from(
            "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
          ))
        }
      }
    }
  }
}
