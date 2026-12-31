//! Endpoint policy: identity in the routing layout, advertised flow-control
//! windows, timers and the ALPN list.

use core::time::Duration;
use std::path::Path;

pub(crate) use hio_cert::SharedCfg;
use hio_cert::builder;
pub(crate) use hio_exec::deadline_after;
use hio_quic_core::recovery::CcMode;
use rustls::{
  ClientConfig, RootCertStore, ServerConfig,
  pki_types::{CertificateDer, PrivateKeyDer},
};

use crate::{
  dcid::DcidRoute,
  error::Result,
  transport::{
    DEFAULT_MAX_ACK_DELAY_MS, DEFAULT_MAX_IDLE_MS, DEFAULT_MAX_STREAMS, DEFAULT_MAX_UDP,
    TransportParam,
  },
  varint,
};

/// Default drain window after a shutdown request, in milliseconds.
pub const DEFAULT_DRAIN_MS: u64 = 3_000;

/// Default handshake deadline, in milliseconds.
pub const DEFAULT_HANDSHAKE_MS: u64 = 10_000;

/// Default cap on the connections one endpoint admits.
///
/// A connection waiting for the handshake already holds a rustls session and a
/// dozen containers, so this bounds the memory an endpoint can be made to
/// allocate from unauthenticated Initial packets.
pub const MAX_CONN: usize = 1 << 14;

/// Largest datagram a two-byte long-header length field can describe.
pub const MAX_UDP: usize = varint::MAX_2 as usize;

/// Policy shared by every connection of one endpoint.
#[derive(Debug, Clone)]
pub struct EndpointCfg {
  /// Generation and core this process serves in the hot-restart layout.
  pub route: DcidRoute,
  /// Idle timeout advertised, in milliseconds.
  pub max_idle_ms: u64,
  /// Largest datagram this endpoint accepts.
  ///
  /// Must be inside `MIN_MAX_UDP..=MAX_UDP`; endpoint construction
  /// fails otherwise. The upper bound is the two-byte long-header length field.
  pub max_udp: usize,
  /// Connection-level receive window.
  pub initial_max_data: u64,
  /// Stream-level receive window for bidirectional streams.
  pub initial_max_stream_data_bidi: u64,
  /// Stream-level receive window for unidirectional streams.
  pub initial_max_stream_data_uni: u64,
  /// Bidirectional streams a peer may open.
  pub max_stream_bidi: u64,
  /// Unidirectional streams a peer may open.
  pub max_stream_uni: u64,
  /// Maximum acknowledgement delay advertised, in milliseconds.
  pub max_ack_delay_ms: u64,
  /// How long established connections drain after shutdown, in milliseconds.
  pub drain_ms: u64,
  /// Handshake deadline, in milliseconds.
  pub handshake_ms: u64,
  /// Largest number of connections this endpoint keeps at once.
  ///
  /// The cap covers handshaking and established connections alike, because
  /// both own the same per-connection state. A server drops an Initial that
  /// would exceed it; clients are not limited here.
  pub max_conn: usize,
  /// Whether an unknown destination connection ID earns a stateless reset.
  pub stateless_reset: bool,
  /// Congestion control strategy for connections on this endpoint.
  pub cc_mode: CcMode,
}

impl Default for EndpointCfg {
  fn default() -> Self {
    Self {
      route: DcidRoute::new(0, 0),
      max_idle_ms: DEFAULT_MAX_IDLE_MS,
      max_udp: DEFAULT_MAX_UDP as usize,
      initial_max_data: 1 << 20,
      initial_max_stream_data_bidi: 1 << 18,
      initial_max_stream_data_uni: 1 << 18,
      max_stream_bidi: DEFAULT_MAX_STREAMS,
      max_stream_uni: DEFAULT_MAX_STREAMS,
      max_ack_delay_ms: DEFAULT_MAX_ACK_DELAY_MS,
      drain_ms: DEFAULT_DRAIN_MS,
      handshake_ms: DEFAULT_HANDSHAKE_MS,
      max_conn: MAX_CONN,
      stateless_reset: true,
      cc_mode: CcMode::IntraDcCubic,
    }
  }
}

impl EndpointCfg {
  /// Binds the endpoint identity used for hot-restart DCIDs.
  #[inline]
  pub fn with_identity(mut self, route: DcidRoute) -> Self {
    self.route = route;
    self
  }

  /// Overrides the connection-level receive window.
  #[inline]
  pub fn with_max_data(mut self, byte: u64) -> Self {
    self.initial_max_data = byte;
    self
  }

  /// Overrides the per-stream receive windows.
  #[inline]
  pub fn with_stream_window(mut self, byte: u64) -> Self {
    self.initial_max_stream_data_bidi = byte;
    self.initial_max_stream_data_uni = byte;
    self
  }

  /// Overrides the stream concurrency limits.
  #[inline]
  pub fn with_max_stream(mut self, bidi: u64, uni: u64) -> Self {
    self.max_stream_bidi = bidi;
    self.max_stream_uni = uni;
    self
  }

  /// Overrides the idle timeout.
  #[inline]
  pub fn with_idle_ms(mut self, ms: u64) -> Self {
    self.max_idle_ms = ms;
    self
  }

  /// Overrides the drain window used after shutdown.
  #[inline]
  pub fn with_drain_ms(mut self, ms: u64) -> Self {
    self.drain_ms = ms;
    self
  }

  /// Overrides the handshake completion timeout.
  #[inline]
  pub const fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
    let ms = timeout.as_millis();
    self.handshake_ms = if ms == 0 {
      1
    } else if ms > u64::MAX as u128 {
      u64::MAX
    } else {
      ms as u64
    };
    self
  }

  /// Overrides the number of connections this endpoint admits.
  #[inline]
  pub fn with_max_conn(mut self, cnt: usize) -> Self {
    self.max_conn = cnt;
    self
  }

  /// Overrides the congestion control mode used by connections on this endpoint.
  #[inline]
  pub fn with_cc_mode(mut self, cc_mode: CcMode) -> Self {
    self.cc_mode = cc_mode;
    self
  }

  /// Transport parameters this endpoint advertises before role-specific fields
  /// are filled in.
  pub fn base_param(&self) -> TransportParam {
    TransportParam {
      max_idle_timeout: self.max_idle_ms,
      max_udp_payload_size: self.max_udp as u64,
      initial_max_data: self.initial_max_data,
      initial_max_stream_data_bidi_local: self.initial_max_stream_data_bidi,
      initial_max_stream_data_bidi_remote: self.initial_max_stream_data_bidi,
      initial_max_stream_data_uni: self.initial_max_stream_data_uni,
      initial_max_streams_bidi: self.max_stream_bidi,
      initial_max_streams_uni: self.max_stream_uni,
      max_ack_delay: self.max_ack_delay_ms,
      ..TransportParam::default()
    }
  }
}

/// Client TLS configuration paired with endpoint policy.
#[derive(Clone)]
pub struct ClientCfg {
  /// Endpoint policy.
  pub cfg: EndpointCfg,
  /// rustls configuration shared by every connection.
  pub tls: SharedCfg<ClientConfig>,
}

impl ClientCfg {
  /// Decodes one or more PEM-encoded certificates from raw bytes.
  pub fn parse_pem_certs(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    Ok(builder::parse_pem_certs(pem)?)
  }

  /// Decodes a PEM-encoded private key from raw bytes.
  pub fn parse_pem_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>> {
    Ok(builder::parse_pem_key(pem)?)
  }

  /// Loads PEM-encoded certificates from a file path.
  pub fn load_pem_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    Ok(builder::load_pem_certs(path)?)
  }

  /// Loads a PEM-encoded private key from a file path.
  pub fn load_pem_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    Ok(builder::load_pem_key(path)?)
  }

  /// Loads a PEM CA bundle file into a [`RootCertStore`].
  pub fn load_pem_root_store(path: &Path) -> Result<RootCertStore> {
    Ok(builder::load_pem_root_store(path)?)
  }

  /// Builds a [`RootCertStore`] from DER-encoded trust anchors.
  pub fn root_store(
    certs: impl IntoIterator<Item = CertificateDer<'static>>,
  ) -> Result<RootCertStore> {
    Ok(builder::root_store(certs)?)
  }

  /// Builds a server-authenticated TLS client configuration without a client certificate.
  pub fn tls(cfg: EndpointCfg, ca_roots: RootCertStore, alpn: &[&[u8]]) -> Result<Self> {
    Ok(Self {
      cfg,
      tls: builder::client_config(ca_roots, alpn)?.into(),
    })
  }

  /// Builds a mutual-TLS (mTLS) client configuration verifying server certificates
  /// against `ca_roots` and presenting `(cert_chain, key_der)` to the server.
  pub fn mtls(
    cfg: EndpointCfg,
    ca_roots: RootCertStore,
    cert_chain: Vec<CertificateDer<'static>>,
    key_der: PrivateKeyDer<'static>,
    alpn: &[&[u8]],
  ) -> Result<Self> {
    Ok(Self {
      cfg,
      tls: builder::mtls_client_config(ca_roots, cert_chain, key_der, alpn)?.into(),
    })
  }

  /// Builds a mutual-TLS (mTLS) client configuration from raw PEM byte slices.
  pub fn mtls_from_pem_bytes(
    cfg: EndpointCfg,
    ca_pem: &[u8],
    cert_pem: &[u8],
    key_pem: &[u8],
    alpn: &[&[u8]],
  ) -> Result<Self> {
    let ca_roots = Self::root_store(Self::parse_pem_certs(ca_pem)?)?;
    let cert_chain = Self::parse_pem_certs(cert_pem)?;
    let key_der = Self::parse_pem_key(key_pem)?;
    Self::mtls(cfg, ca_roots, cert_chain, key_der, alpn)
  }

  /// Loads PEM files and builds a mutual-TLS (mTLS) client configuration.
  pub fn mtls_from_pem_files(
    cfg: EndpointCfg,
    ca_path: &Path,
    cert_path: &Path,
    key_path: &Path,
    alpn: &[&[u8]],
  ) -> Result<Self> {
    let ca_roots = Self::load_pem_root_store(ca_path)?;
    let cert_chain = Self::load_pem_certs(cert_path)?;
    let key_der = Self::load_pem_key(key_path)?;
    Self::mtls(cfg, ca_roots, cert_chain, key_der, alpn)
  }
}

/// Server TLS configuration paired with endpoint policy.
#[derive(Clone)]
pub struct ServerCfg {
  /// Endpoint policy.
  pub cfg: EndpointCfg,
  /// rustls configuration shared by every connection.
  pub tls: SharedCfg<ServerConfig>,
}

impl ServerCfg {
  /// Builds a server-only TLS configuration without client certificate authentication.
  pub fn tls(
    cfg: EndpointCfg,
    cert_chain: Vec<CertificateDer<'static>>,
    key_der: PrivateKeyDer<'static>,
    alpn: &[&[u8]],
  ) -> Result<Self> {
    Ok(Self {
      cfg,
      tls: builder::server_config(cert_chain, key_der, alpn)?.into(),
    })
  }

  /// Builds a mutual-TLS (mTLS) server configuration requiring client certificates
  /// signed by `client_ca_roots` and presenting `(cert_chain, key_der)`.
  pub fn mtls(
    cfg: EndpointCfg,
    client_ca_roots: RootCertStore,
    cert_chain: Vec<CertificateDer<'static>>,
    key_der: PrivateKeyDer<'static>,
    alpn: &[&[u8]],
  ) -> Result<Self> {
    Ok(Self {
      cfg,
      tls: builder::mtls_server_config(client_ca_roots, cert_chain, key_der, alpn)?.into(),
    })
  }

  /// Builds a mutual-TLS (mTLS) server configuration from raw PEM byte slices.
  pub fn mtls_from_pem_bytes(
    cfg: EndpointCfg,
    client_ca_pem: &[u8],
    cert_pem: &[u8],
    key_pem: &[u8],
    alpn: &[&[u8]],
  ) -> Result<Self> {
    let client_ca_roots = ClientCfg::root_store(ClientCfg::parse_pem_certs(client_ca_pem)?)?;
    let cert_chain = ClientCfg::parse_pem_certs(cert_pem)?;
    let key_der = ClientCfg::parse_pem_key(key_pem)?;
    Self::mtls(cfg, client_ca_roots, cert_chain, key_der, alpn)
  }

  /// Loads PEM files and builds a mutual-TLS (mTLS) server configuration.
  pub fn mtls_from_pem_files(
    cfg: EndpointCfg,
    client_ca_path: &Path,
    cert_path: &Path,
    key_path: &Path,
    alpn: &[&[u8]],
  ) -> Result<Self> {
    let client_ca_roots = ClientCfg::load_pem_root_store(client_ca_path)?;
    let cert_chain = ClientCfg::load_pem_certs(cert_path)?;
    let key_der = ClientCfg::load_pem_key(key_path)?;
    Self::mtls(cfg, client_ca_roots, cert_chain, key_der, alpn)
  }
}
