//! Self-signed TLS material shared by the TLS and HTTP request scenes.
//!
//! Both suites need one trusted certificate pair with session resumption and
//! tickets under their own control, so the construction lives here instead of
//! being copied beside each scene.

use std::sync::Arc;

use rustls::{
  ClientConfig, RootCertStore, ServerConfig,
  client::Resumption,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
  version::TLS13,
};
use rustls_graviola_quic::default_provider;

/// One client and server configuration built from a shared certificate.
pub(crate) struct CertPair {
  /// Configuration handed to the client.
  pub client: ClientConfig,
  /// Configuration every server handler terminates with.
  pub server: Arc<ServerConfig>,
}

/// Knobs that differ between the TLS and HTTP scenes.
pub(crate) struct CertOpt {
  /// ALPN protocol both peers negotiate, when the scene uses one.
  pub alpn: Option<&'static [u8]>,
  /// Restrict both peers to TLS 1.3.
  pub tls13_only: bool,
  /// Let the server issue tickets and the client keep its session.
  pub resume: bool,
}

/// Builds one self-signed certificate pair trusted by both peers.
pub(crate) fn build(opt: CertOpt) -> CertPair {
  let cert_der = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
  let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));

  let mut root_li = RootCertStore::empty();
  root_li.add(cert_der.clone()).expect("tls trust anchor");
  let mut client = if opt.tls13_only {
    ClientConfig::builder_with_provider(Arc::new(default_provider()))
      .with_protocol_versions(&[&TLS13])
      .expect("TLS 1.3 protocol versions")
      .with_root_certificates(root_li)
      .with_no_client_auth()
  } else {
    ClientConfig::builder_with_provider(Arc::new(default_provider()))
      .with_safe_default_protocol_versions()
      .expect("safe protocol versions")
      .with_root_certificates(root_li)
      .with_no_client_auth()
  };
  if let Some(alpn) = opt.alpn {
    client.alpn_protocols = vec![alpn.to_vec()];
  }
  if !opt.resume {
    // Without a ticket the client never has a session to resume, so this only
    // makes the full-handshake intent explicit on both sides.
    client.resumption = Resumption::disabled();
  }

  let mut server = if opt.tls13_only {
    ServerConfig::builder_with_provider(Arc::new(default_provider()))
      .with_protocol_versions(&[&TLS13])
      .expect("TLS 1.3 protocol versions")
      .with_no_client_auth()
      .with_single_cert(vec![cert_der], key)
      .expect("tls server config")
  } else {
    ServerConfig::builder_with_provider(Arc::new(default_provider()))
      .with_safe_default_protocol_versions()
      .expect("safe protocol versions")
      .with_no_client_auth()
      .with_single_cert(vec![cert_der], key)
      .expect("tls server config")
  };
  if let Some(alpn) = opt.alpn {
    server.alpn_protocols = vec![alpn.to_vec()];
  }
  if !opt.resume {
    // A session ticket would let a later connection skip the full handshake a
    // scene measures, so a non-resuming pair never issues one.
    server.send_tls13_tickets = 0;
  }
  CertPair {
    client,
    server: Arc::new(server),
  }
}
