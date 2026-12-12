//! Client-side TLS connector, trust-store loading and certificate verifiers.
//!
//! rustls owns its configuration behind a shared handle. The `From` and `Into`
//! conversions keep that handle at this boundary, so no banned synchronization
//! type is named elsewhere in the crate. The custom verifiers are handed to
//! rustls as trait objects, which is the shape its verifier API requires.

#![expect(
  deprecated,
  reason = "ring is the only TLS backend compiled into this build"
)]

use core::{fmt, result::Result as StdResult};
use std::{env, fs, io, path::Path, rc::Rc};

use hio::{buf::BufPool, tls::TlsConnector};
use rustls::{
  ClientConfig, ConfigBuilder, DigitallySignedStruct, RootCertStore, SignatureScheme,
  WantsVerifier,
  client::{
    danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    verify_server_cert_signed_by_trust_anchor,
  },
  crypto::{
    CryptoProvider, WebPkiSupportedAlgorithms, ring::default_provider, verify_tls12_signature,
    verify_tls13_signature,
  },
  pki_types::{CertificateDer, ServerName, UnixTime},
  server::ParsedCertificate,
};

use crate::error::{Error, Result};

/// Installs the ring TLS provider once for this process.
///
/// rustls 0.23.48 deprecated the direct ring constructor in favour of the
/// post-quantum-capable aws-lc-rs backend, which this build does not compile.
/// Installing the ring provider once keeps every configuration bound to the
/// backend this crate enables.
pub(crate) fn ensure_crypto_provider() {
  let _ = CryptoProvider::install_default(default_provider());
}

/// Starts a client configuration on the process TLS provider.
pub fn client_config_builder() -> ConfigBuilder<ClientConfig, WantsVerifier> {
  ensure_crypto_provider();
  ClientConfig::builder_with_provider(
    CryptoProvider::get_default()
      .expect("TLS provider installed above")
      .clone(),
  )
  .with_safe_default_protocol_versions()
  .expect("the ring provider supports the safe default protocol versions")
}

/// Default TLS certificate bundles probed by the verifying modes.
const DEFAULT_CA_FILE_LI: &[&str] = &[
  "/etc/ssl/certs/ca-certificates.crt",
  "/etc/pki/tls/certs/ca-bundle.crt",
  "/etc/ssl/cert.pem",
  "/etc/ssl/ca-bundle.pem",
];

/// Certificate verification policy of one outbound TLS connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsClientMode {
  /// Encrypt without verifying the server certificate.
  NoVerify,
  /// Verify the certificate chain but not the host name.
  VerifyCa,
  /// Verify both the certificate chain and the host name.
  VerifyFull,
}

/// Builds the connector for one verifying or non-verifying mode.
///
/// `SSL_CERT_FILE` and `SSL_CERT_DIR` take precedence over the system bundles
/// for the two verifying modes.
///
/// # Errors
///
/// Returns [`Error::TlsTrust`] when a verifying mode finds no usable trust
/// anchor, or [`Error::Tls`] when rustls rejects the configuration.
pub fn tls_connector(mode: TlsClientMode, pool: Rc<BufPool>) -> Result<TlsConnector> {
  ensure_crypto_provider();
  // Resolve the process provider installed at the top of this function.
  let alg = CryptoProvider::get_default()
    .expect("TLS provider installed by client_config_builder")
    .signature_verification_algorithms;
  let config = match mode {
    TlsClientMode::VerifyFull => client_config_builder()
      .with_root_certificates(load_root_store()?)
      .with_no_client_auth(),
    TlsClientMode::VerifyCa => {
      let verifier = VerifyChain {
        root: load_root_store()?,
        alg,
      };
      client_config_builder()
        .dangerous()
        .with_custom_certificate_verifier(verifier_box(verifier).into())
        .with_no_client_auth()
    }
    TlsClientMode::NoVerify => client_config_builder()
      .dangerous()
      .with_custom_certificate_verifier(verifier_box(NoVerify { alg }).into())
      .with_no_client_auth(),
  };
  Ok(TlsConnector::new(config.into(), pool))
}

/// Hands one verifier to rustls, whose API stores verifiers as trait objects.
fn verifier_box<V>(verifier: V) -> Box<dyn ServerCertVerifier>
where
  V: ServerCertVerifier + 'static,
{
  Box::new(verifier)
}

/// Loads trust anchors from `SSL_CERT_FILE`, `SSL_CERT_DIR`, then the OS bundle.
///
/// `SSL_CERT_DIR` is a colon-separated list; every entry that yields a usable
/// certificate contributes to the same store, so two split bundles authenticate
/// each other's peers.
fn load_root_store() -> Result<RootCertStore> {
  if let Some(path) = env::var_os("SSL_CERT_FILE") {
    return load_pem_file(Path::new(&path));
  }
  if let Some(dir_li) = env::var_os("SSL_CERT_DIR") {
    let text = dir_li.to_string_lossy();
    let mut cert_li = Vec::new();
    for dir in text.split(':').filter(|item| !item.is_empty()) {
      collect_pem_dir(Path::new(dir), &mut cert_li);
    }
    let label = format!("SSL_CERT_DIR `{text}`");
    return add_parsable(cert_li, &label);
  }
  for path in DEFAULT_CA_FILE_LI {
    if let Ok(store) = load_pem_file(Path::new(path)) {
      return Ok(store);
    }
  }
  Err(Error::TlsTrust(format!(
    "no CA bundle found in {DEFAULT_CA_FILE_LI:?}"
  )))
}

fn load_pem_file(path: &Path) -> Result<RootCertStore> {
  let file = fs::File::open(path)
    .map_err(|error| Error::TlsTrust(format!("{}: {error}", path.display())))?;
  let mut reader = io::BufReader::new(file);
  let cert_li = rustls_pemfile::certs(&mut reader)
    .collect::<StdResult<Vec<_>, _>>()
    .map_err(|error| Error::TlsTrust(format!("{}: {error}", path.display())))?;
  add_parsable(cert_li, &path.display().to_string())
}

/// Appends every certificate of one directory entry to `cert_li`.
///
/// Only regular files are read; unreadable entries and non-certificate files
/// are skipped so one stray file cannot invalidate a whole bundle.
fn collect_pem_dir(dir: &Path, cert_li: &mut Vec<CertificateDer<'static>>) {
  let Ok(entry_li) = fs::read_dir(dir) else {
    return;
  };
  for entry in entry_li.flatten() {
    let path = entry.path();
    if !path.is_file() {
      continue;
    }
    let Ok(file) = fs::File::open(&path) else {
      continue;
    };
    let mut reader = io::BufReader::new(file);
    if let Ok(file_cert_li) = rustls_pemfile::certs(&mut reader).collect::<StdResult<Vec<_>, _>>() {
      cert_li.extend(file_cert_li);
    }
  }
}

/// Adds every parseable certificate and fails only when none was usable.
fn add_parsable(cert_li: Vec<CertificateDer<'static>>, label: &str) -> Result<RootCertStore> {
  let mut store = RootCertStore::empty();
  let (valid_cnt, _ignored) = store.add_parsable_certificates(cert_li);
  if valid_cnt == 0 {
    return Err(Error::TlsTrust(format!(
      "{label} contains no usable certificate"
    )));
  }
  Ok(store)
}

/// Certificate verifier used by the non-verifying TLS mode.
struct NoVerify {
  /// Signature algorithms accepted by the process crypto provider.
  alg: WebPkiSupportedAlgorithms,
}

impl fmt::Debug for NoVerify {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("NoVerify").finish_non_exhaustive()
  }
}

impl ServerCertVerifier for NoVerify {
  fn verify_server_cert(
    &self,
    _end_entity: &CertificateDer<'_>,
    _intermediate_li: &[CertificateDer<'_>],
    _server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    _now: UnixTime,
  ) -> StdResult<ServerCertVerified, rustls::Error> {
    Ok(ServerCertVerified::assertion())
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> StdResult<HandshakeSignatureValid, rustls::Error> {
    verify_tls12_signature(message, cert, dss, &self.alg)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> StdResult<HandshakeSignatureValid, rustls::Error> {
    verify_tls13_signature(message, cert, dss, &self.alg)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.alg.supported_schemes()
  }
}

/// Chain-only verifier used by `TlsClientMode::VerifyCa`.
struct VerifyChain {
  /// Trust anchors loaded from the configured bundle.
  root: RootCertStore,
  /// Signature algorithms accepted by the crypto provider.
  alg: WebPkiSupportedAlgorithms,
}

impl fmt::Debug for VerifyChain {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("VerifyChain").finish_non_exhaustive()
  }
}

impl ServerCertVerifier for VerifyChain {
  fn verify_server_cert(
    &self,
    end_entity: &CertificateDer<'_>,
    intermediate_li: &[CertificateDer<'_>],
    _server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    now: UnixTime,
  ) -> StdResult<ServerCertVerified, rustls::Error> {
    let cert = ParsedCertificate::try_from(end_entity)?;
    verify_server_cert_signed_by_trust_anchor(
      &cert,
      &self.root,
      intermediate_li,
      now,
      self.alg.all,
    )?;
    Ok(ServerCertVerified::assertion())
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> StdResult<HandshakeSignatureValid, rustls::Error> {
    verify_tls12_signature(message, cert, dss, &self.alg)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> StdResult<HandshakeSignatureValid, rustls::Error> {
    verify_tls13_signature(message, cert, dss, &self.alg)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.alg.supported_schemes()
  }
}
