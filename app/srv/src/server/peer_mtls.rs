//! Inter-node mTLS PEM credential loading, address-class splitting, and
//! mixed plaintext/mTLS client and server wiring (`G11` Layer 2B).

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use core::{future::Future, pin::Pin};
use std::{
  cell::{Cell, RefCell},
  net::SocketAddr,
  rc::Rc,
};

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use anydb_obj_server::PeerDialer;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use anydb_spi_obj::{ObjErr, ObjResult};
use anydb_spi_type::{NetClass, NodeEndpointSet};
use hio_exec::{JoinHandle, spawn_local};
use hio_net::NetCore as DriverNetCore;
use hio_quic::{ClientCfg, Endpoint, EndpointCfg, QuicEndpointSet, ServerCfg};
use hio_quic_plain::{DEFAULT_MAX_UDP, DcidRoute, PlainCfg, PlainEndpoint, PlainEndpointSet};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use hio_rpc::NetClass as RpcNetClass;
use hio_rpc::{PeerRpcConn, PeerRpcSetServer, ServerLimits};
use hio_sync::AbortSource;
use hio_trait::UdpDriver;

use super::node::{ephemeral_bind_for, resolve_listen_net_classes, resolve_net_class};
use crate::error::{Error, Result};

/// Resolves the network class of `addr` from explicit `endpoints` metadata (checking exact
/// matches first and `base + port_offset` second), falling back to IP block inference.
#[must_use]
pub fn resolve_peer_net_class(
  addr: SocketAddr,
  endpoints: Option<&NodeEndpointSet>,
  port_offset: u16,
) -> NetClass {
  resolve_net_class(addr, endpoints, port_offset)
}

/// Default ALPN protocol identifier negotiated for inter-node mTLS RPC links.
pub const DEFAULT_PEER_ALPN: &[&[u8]] = &[b"anydb-peer-rpc"];

pub use super::node::PEER_LINK_IDLE_TIMEOUT;

/// Default idle timeout in milliseconds for mTLS QUIC inter-node RPC links.
const PEER_LINK_IDLE_TIMEOUT_MS: u64 = PEER_LINK_IDLE_TIMEOUT.as_millis() as u64;

/// Wire protection mode selected for an inter-node peer link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerWireMode {
  /// Same-AZ / private-network plaintext QUIC with CRC32C integrity.
  PlainCrc32c,
  /// Cross-AZ / public-network encrypted QUIC with mutual TLS 1.3 and AEAD.
  MtlsAead,
}

/// Server listen addresses partitioned by transport security mode.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PeerListenSplit {
  /// Addresses served over plaintext CRC32C QUIC.
  pub plain_addrs: Vec<SocketAddr>,
  /// Addresses served over mTLS/AEAD QUIC.
  pub mtls_addrs: Vec<SocketAddr>,
}

impl PeerListenSplit {
  /// Returns `true` when neither plaintext nor mTLS addresses are present.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.plain_addrs.is_empty() && self.mtls_addrs.is_empty()
  }
}

/// Combined plaintext CRC32C and mTLS/AEAD transport configuration for one core.
#[derive(Clone)]
pub struct PeerTransportCfg {
  /// Intra-DC plaintext QUIC configuration.
  pub plain_cfg: PlainCfg,
  /// Cross-DC QUIC endpoint policy shared by client and server mTLS configs.
  pub endpoint_cfg: EndpointCfg,
  /// Client-side mTLS configuration loaded from `peer_ca_cert`, `peer_cert`, `peer_key`.
  pub client_mtls: Option<ClientCfg>,
  /// Server-side mTLS configuration requiring peer certificates signed by `peer_ca_cert`.
  pub server_mtls: Option<ServerCfg>,
}

impl PeerTransportCfg {
  /// Creates a transport configuration for `core_idx` with plaintext defaults and no mTLS keys.
  #[must_use]
  pub fn new(core_idx: usize) -> Self {
    let core_id = u8::try_from(core_idx).unwrap_or(0);
    let route = DcidRoute { gen_id: 0, core_id };
    Self {
      plain_cfg: PlainCfg::new(route)
        .with_max_udp(DEFAULT_MAX_UDP)
        .with_idle_timeout(PEER_LINK_IDLE_TIMEOUT),
      endpoint_cfg: EndpointCfg::default()
        .with_identity(route)
        .with_idle_ms(PEER_LINK_IDLE_TIMEOUT_MS),
      client_mtls: None,
      server_mtls: None,
    }
  }

  /// Overrides the QUIC endpoint policy and synchronizes any already loaded mTLS configs.
  #[must_use]
  pub fn with_endpoint_cfg(mut self, cfg: EndpointCfg) -> Self {
    if let Some(client) = &mut self.client_mtls {
      client.cfg = cfg.clone();
    }
    if let Some(server) = &mut self.server_mtls {
      server.cfg = cfg.clone();
    }
    self.endpoint_cfg = cfg;
    self
  }

  /// Loads optional PEM credentials from `peer_mtls` into both [`ClientCfg`] and [`ServerCfg`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if reading or parsing any PEM certificate or private key fails.
  pub fn from_resolved(
    core_idx: usize,
    peer_mtls: Option<&ResolvedPeerMtlsCfg>,
    alpn: &[&[u8]],
  ) -> Result<Self> {
    let mut cfg = Self::new(core_idx);
    if let Some(creds) = peer_mtls {
      let client = ClientCfg::mtls_from_pem_files(
        cfg.endpoint_cfg.clone(),
        &creds.peer_ca_cert,
        &creds.peer_cert,
        &creds.peer_key,
        alpn,
      )
      .map_err(|err| Error::Invalid(format!("invalid peer client mTLS PEM: {err}")))?;
      let server = ServerCfg::mtls_from_pem_files(
        cfg.endpoint_cfg.clone(),
        &creds.peer_ca_cert,
        &creds.peer_cert,
        &creds.peer_key,
        alpn,
      )
      .map_err(|err| Error::Invalid(format!("invalid peer server mTLS PEM: {err}")))?;
      cfg.client_mtls = Some(client);
      cfg.server_mtls = Some(server);
    }
    Ok(cfg)
  }

  /// Builds mTLS client and server configs directly from raw PEM byte slices.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if any PEM slice cannot be decoded or paired.
  pub fn from_pem_bytes(
    core_idx: usize,
    ca_pem: &[u8],
    cert_pem: &[u8],
    key_pem: &[u8],
    alpn: &[&[u8]],
  ) -> Result<Self> {
    let mut cfg = Self::new(core_idx);
    let client =
      ClientCfg::mtls_from_pem_bytes(cfg.endpoint_cfg.clone(), ca_pem, cert_pem, key_pem, alpn)
        .map_err(|err| Error::Invalid(format!("invalid peer client mTLS PEM bytes: {err}")))?;
    let server =
      ServerCfg::mtls_from_pem_bytes(cfg.endpoint_cfg.clone(), ca_pem, cert_pem, key_pem, alpn)
        .map_err(|err| Error::Invalid(format!("invalid peer server mTLS PEM bytes: {err}")))?;
    cfg.client_mtls = Some(client);
    cfg.server_mtls = Some(server);
    Ok(cfg)
  }

  /// Returns `true` when both client and server mTLS credentials are loaded.
  #[must_use]
  pub fn has_mtls(&self) -> bool {
    self.client_mtls.is_some() && self.server_mtls.is_some()
  }

  /// Returns `true` when client-side mTLS credentials are loaded.
  #[must_use]
  pub fn has_client_mtls(&self) -> bool {
    self.client_mtls.is_some()
  }

  /// Returns `true` when server-side mTLS credentials are loaded.
  #[must_use]
  pub fn has_server_mtls(&self) -> bool {
    self.server_mtls.is_some()
  }

  /// Selects [`PeerWireMode`] for a peer link classified as `net_class`.
  ///
  /// [`NetClass::Private`] always uses plaintext CRC32C. [`NetClass::Public`] uses mTLS/AEAD
  /// when configured; when `strict_public` is `true`, missing mTLS credentials return an error.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if `net_class == NetClass::Public`, `strict_public == true`,
  /// and mTLS credentials are absent.
  pub fn wire_mode_for(&self, net_class: NetClass, strict_public: bool) -> Result<PeerWireMode> {
    self.wire_mode_with(net_class, strict_public, self.has_mtls())
  }

  fn wire_mode_with(
    &self,
    net_class: NetClass,
    strict_public: bool,
    mtls_ready: bool,
  ) -> Result<PeerWireMode> {
    match net_class {
      NetClass::Private => Ok(PeerWireMode::PlainCrc32c),
      NetClass::Public => {
        if mtls_ready {
          Ok(PeerWireMode::MtlsAead)
        } else if strict_public {
          Err(Error::Invalid(String::from(
            "NetClass::Public peer link requires mTLS credentials (peer_ca_cert, peer_cert, peer_key)",
          )))
        } else {
          Ok(PeerWireMode::PlainCrc32c)
        }
      }
    }
  }

  /// Partitions `listen_addrs` into plaintext CRC32C and mTLS/AEAD listener lists using
  /// explicit `endpoints` metadata when present or IP-based [`infer_net_class`] otherwise.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if `strict_public` is `true` and a public address lacks mTLS
  /// credentials.
  pub fn split_listen_addrs(
    &self,
    listen_addrs: &[SocketAddr],
    endpoints: Option<&NodeEndpointSet>,
    strict_public: bool,
  ) -> Result<PeerListenSplit> {
    self.split_service_listen_addrs(listen_addrs, endpoints, 0, strict_public)
  }

  /// Partitions `listen_addrs` into plaintext CRC32C and mTLS/AEAD listener lists using
  /// [`resolve_peer_net_class`] with service `port_offset`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if `strict_public` is `true` and a public address lacks mTLS
  /// credentials.
  pub fn split_service_listen_addrs(
    &self,
    listen_addrs: &[SocketAddr],
    endpoints: Option<&NodeEndpointSet>,
    port_offset: u16,
    strict_public: bool,
  ) -> Result<PeerListenSplit> {
    let mut split = PeerListenSplit::default();
    let net_classes = resolve_listen_net_classes(listen_addrs, endpoints, port_offset);
    for (&addr, net_class) in listen_addrs.iter().zip(net_classes) {
      match self.wire_mode_with(net_class, strict_public, self.has_server_mtls())? {
        PeerWireMode::PlainCrc32c => {
          if !split.plain_addrs.contains(&addr) {
            split.plain_addrs.push(addr);
          }
        }
        PeerWireMode::MtlsAead => {
          if !split.mtls_addrs.contains(&addr) {
            split.mtls_addrs.push(addr);
          }
        }
      }
    }
    Ok(split)
  }

  /// Binds plaintext and mTLS listener sets according to `split` behind one [`PeerRpcSetServer`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] or [`Error::Server`] if `split` is empty, mTLS addresses are
  /// requested without `server_mtls`, or socket binding fails.
  pub fn bind_peer_server<D: UdpDriver + 'static>(
    &self,
    core: DriverNetCore<D>,
    split: &PeerListenSplit,
    limits: ServerLimits,
  ) -> Result<PeerRpcSetServer<D>> {
    if split.is_empty() {
      return Err(Error::Invalid(String::from(
        "peer RPC server requires at least one listen address",
      )));
    }
    let plain_set = if split.plain_addrs.is_empty() {
      None
    } else {
      Some(
        PlainEndpointSet::bind_all(core.clone(), &split.plain_addrs, self.plain_cfg)
          .map_err(|err| Error::Server(format!("bind plaintext peer listener failed: {err}")))?,
      )
    };
    let mtls_set = if split.mtls_addrs.is_empty() {
      None
    } else {
      let srv_cfg = self.server_mtls.clone().ok_or_else(|| {
        Error::Invalid(String::from(
          "mTLS listen addresses require server_mtls configuration",
        ))
      })?;
      Some(
        QuicEndpointSet::bind_all(core, &split.mtls_addrs, srv_cfg)
          .map_err(|err| Error::Server(format!("bind mTLS peer listener failed: {err}")))?,
      )
    };
    Ok(PeerRpcSetServer::with_limits(plain_set, mtls_set, limits))
  }
}

struct MtlsClientSlot<D: UdpDriver> {
  ep: Rc<Endpoint<D>>,
  abort: AbortSource,
  exited: Rc<Cell<bool>>,
  task: Option<JoinHandle<()>>,
}

impl<D: UdpDriver> Drop for MtlsClientSlot<D> {
  fn drop(&mut self) {
    self.abort.abort();
    self.ep.close_now();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

/// Lazily bound per-core client endpoint pool dialing [`PeerRpcConn::Plain`] for private paths
/// and [`PeerRpcConn::Mtls`] for public paths across both IPv4 and IPv6.
pub struct PeerClientEndpoint<D: UdpDriver> {
  core: DriverNetCore<D>,
  cfg: PeerTransportCfg,
  plain_v4: RefCell<Option<Rc<PlainEndpoint<D>>>>,
  plain_v6: RefCell<Option<Rc<PlainEndpoint<D>>>>,
  mtls_v4: RefCell<Option<MtlsClientSlot<D>>>,
  mtls_v6: RefCell<Option<MtlsClientSlot<D>>>,
}

impl<D: UdpDriver + 'static> PeerClientEndpoint<D> {
  /// Creates a client endpoint dialer backed by `core` and `cfg`.
  #[must_use]
  pub fn new(core: DriverNetCore<D>, cfg: PeerTransportCfg) -> Self {
    Self {
      core,
      cfg,
      plain_v4: RefCell::new(None),
      plain_v6: RefCell::new(None),
      mtls_v4: RefCell::new(None),
      mtls_v6: RefCell::new(None),
    }
  }

  /// Convenience wrapper around [`Self::connect`] deriving `server_name` from `addr`'s IP.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if `net_class == NetClass::Public` under `strict_public` without
  /// mTLS credentials, or [`Error::Server`] if socket binding or handshake fails.
  pub async fn connect_addr(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
    strict_public: bool,
  ) -> Result<PeerRpcConn<D>> {
    let server_name = addr.ip().to_string();
    self
      .connect(addr, net_class, &server_name, strict_public)
      .await
  }

  /// Dials `addr` using plaintext CRC32C or mTLS/AEAD according to `net_class` and returns a
  /// unified [`PeerRpcConn`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if `net_class == NetClass::Public` under `strict_public` without
  /// mTLS credentials, or [`Error::Server`] if socket binding or handshake fails.
  pub async fn connect(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
    server_name: &str,
    strict_public: bool,
  ) -> Result<PeerRpcConn<D>> {
    match self
      .cfg
      .wire_mode_with(net_class, strict_public, self.cfg.has_client_mtls())?
    {
      PeerWireMode::PlainCrc32c => self.connect_plain(addr).await,
      PeerWireMode::MtlsAead => self.connect_mtls(addr, server_name).await,
    }
  }

  async fn connect_plain(&self, addr: SocketAddr) -> Result<PeerRpcConn<D>> {
    let ep = {
      let slot = if addr.is_ipv4() {
        &self.plain_v4
      } else {
        &self.plain_v6
      };
      let existing = slot.borrow().clone();
      match existing {
        Some(ep) => ep,
        None => {
          let bind_addr = ephemeral_bind_for(addr);
          let cfg = self.cfg.plain_cfg.with_accept_enabled(false);
          let bound = Rc::new(
            PlainEndpoint::bind(self.core.clone(), bind_addr, cfg).map_err(|err| {
              Error::Server(format!("bind plaintext client endpoint failed: {err}"))
            })?,
          );
          *slot.borrow_mut() = Some(Rc::clone(&bound));
          bound
        }
      }
    };
    let conn = ep
      .connect(addr)
      .await
      .map_err(|err| Error::Server(format!("plaintext peer connect failed: {err}")))?;
    Ok(PeerRpcConn::Plain(conn))
  }

  async fn connect_mtls(&self, addr: SocketAddr, server_name: &str) -> Result<PeerRpcConn<D>> {
    let ep = {
      let slot = if addr.is_ipv4() {
        &self.mtls_v4
      } else {
        &self.mtls_v6
      };
      let existing = slot
        .borrow()
        .as_ref()
        .filter(|entry| !entry.exited.get())
        .map(|entry| Rc::clone(&entry.ep));
      match existing {
        Some(ep) => ep,
        None => {
          let cli_cfg = self.cfg.client_mtls.clone().ok_or_else(|| {
            Error::Invalid(String::from(
              "mTLS peer connect requires client_mtls configuration",
            ))
          })?;
          let bind_addr = ephemeral_bind_for(addr);
          let bound = Rc::new(
            Endpoint::bind_client(self.core.clone(), bind_addr, cli_cfg)
              .map_err(|err| Error::Server(format!("bind mTLS client endpoint failed: {err}")))?,
          );
          let abort = AbortSource::new();
          let exited = Rc::new(Cell::new(false));
          let ep_run = Rc::clone(&bound);
          let abort_tok = abort.token();
          let exited_run = Rc::clone(&exited);
          let task = spawn_local(async move {
            let _ = ep_run.run_with_abort(&abort_tok).await;
            exited_run.set(true);
            ep_run.begin_drain();
          });
          *slot.borrow_mut() = Some(MtlsClientSlot {
            ep: Rc::clone(&bound),
            abort,
            exited,
            task: Some(task),
          });
          bound
        }
      }
    };
    let conn = ep
      .connect(addr, server_name)
      .await
      .map_err(|err| Error::Server(format!("mTLS peer connect failed: {err}")))?;
    Ok(PeerRpcConn::Mtls(conn))
  }
}

/// [`PeerDialer`] adapter bridging [`PeerClientEndpoint`] into [`anydb_obj_server::ObjPeerConn`].
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub struct PeerClientDialer<D: UdpDriver> {
  endpoint: Rc<PeerClientEndpoint<D>>,
  strict_public: bool,
}

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
impl<D: UdpDriver> Clone for PeerClientDialer<D> {
  fn clone(&self) -> Self {
    Self {
      endpoint: Rc::clone(&self.endpoint),
      strict_public: self.strict_public,
    }
  }
}

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
impl<D: UdpDriver> PeerClientDialer<D> {
  /// Wraps `endpoint` for dialing [`PeerRpcConn`] links with optional `strict_public` enforcement.
  #[must_use]
  pub fn new(endpoint: Rc<PeerClientEndpoint<D>>, strict_public: bool) -> Self {
    Self {
      endpoint,
      strict_public,
    }
  }
}

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
impl<D: UdpDriver + 'static> PeerDialer<PeerRpcConn<D>> for PeerClientDialer<D> {
  fn dial(
    &self,
    addr: SocketAddr,
    net_class: RpcNetClass,
  ) -> Pin<Box<dyn Future<Output = ObjResult<PeerRpcConn<D>>> + '_>> {
    let spi_class = match net_class {
      RpcNetClass::Private => NetClass::Private,
      RpcNetClass::Public => NetClass::Public,
    };
    Box::pin(async move {
      self
        .endpoint
        .connect_addr(addr, spi_class, self.strict_public)
        .await
        .map_err(|err| ObjErr::Backend(format!("obj peer {addr} connect failed: {err}").into()))
    })
  }
}
