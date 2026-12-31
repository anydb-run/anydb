//! Lightweight TLS and mTLS configuration builders shared by hio transports.

use std::{fs, path::Path};

use rustls::{
  ClientConfig, ConfigBuilder, RootCertStore, ServerConfig, WantsVerifier,
  crypto::CryptoProvider,
  pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
  server::WebPkiClientVerifier,
};
use rustls_graviola_quic::default_provider;

use crate::{SharedCfg, error::CertError};

/// Decodes every certificate section of a PEM byte slice.
///
/// # Errors
///
/// Returns [`CertError::Pem`] for malformed PEM input and
/// [`CertError::EmptyChain`] when no certificate section is present.
pub fn parse_pem_certs(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, CertError> {
  let cert_li = CertificateDer::pem_slice_iter(pem)
    .collect::<Result<Vec<_>, _>>()
    .map_err(CertError::Pem)?;
  if cert_li.is_empty() {
    return Err(CertError::EmptyChain);
  }
  Ok(cert_li)
}

/// Decodes one PEM private key.
///
/// # Errors
///
/// Returns [`CertError::Pem`] when the input holds no supported private key.
pub fn parse_pem_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, CertError> {
  PrivateKeyDer::from_pem_slice(pem).map_err(CertError::Pem)
}

/// Loads PEM certificates from `path`.
///
/// # Errors
///
/// Returns [`CertError::Io`] when the file cannot be read or [`CertError::Pem`]
/// when it contains no valid certificate.
pub fn load_pem_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, CertError> {
  let raw = fs::read(path)?;
  parse_pem_certs(&raw)
}

/// Loads one PEM private key from `path`.
///
/// # Errors
///
/// Returns [`CertError::Io`] when the file cannot be read or [`CertError::Pem`]
/// when it contains no supported private key.
pub fn load_pem_key(path: &Path) -> Result<PrivateKeyDer<'static>, CertError> {
  let raw = fs::read(path)?;
  parse_pem_key(&raw)
}

/// Loads a PEM CA bundle file into a [`RootCertStore`].
///
/// # Errors
///
/// Returns [`CertError`] when the file cannot be read or holds no usable
/// trust anchor.
pub fn load_pem_root_store(path: &Path) -> Result<RootCertStore, CertError> {
  root_store(load_pem_certs(path)?)
}

/// Appends DER-encoded trust anchors to an existing [`RootCertStore`].
///
/// # Errors
///
/// Returns [`CertError::TrustStore`] when any certificate is rejected.
pub fn add_root_certs(
  store: &mut RootCertStore,
  certs: impl IntoIterator<Item = CertificateDer<'static>>,
) -> Result<(), CertError> {
  for cert in certs {
    store
      .add(cert)
      .map_err(|_| CertError::TrustStore("invalid CA certificate in trust store".into()))?;
  }
  Ok(())
}

/// Builds a [`RootCertStore`] from DER-encoded trust anchors.
///
/// # Errors
///
/// Returns [`CertError::TrustStore`] when any certificate is rejected or no
/// trust anchor is present.
pub fn root_store(
  certs: impl IntoIterator<Item = CertificateDer<'static>>,
) -> Result<RootCertStore, CertError> {
  let mut store = RootCertStore::empty();
  add_root_certs(&mut store, certs)?;
  if store.is_empty() {
    return Err(CertError::TrustStore("empty CA trust store".into()));
  }
  Ok(store)
}

/// Starts a client configuration builder on the workspace TLS provider.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when the provider cannot serve the safe
/// default protocol versions.
pub fn client_config_builder() -> Result<ConfigBuilder<ClientConfig, WantsVerifier>, CertError> {
  client_config_builder_with(default_provider())
}

/// Starts a client configuration builder from an explicit crypto provider.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when the provider cannot serve the safe
/// default protocol versions.
pub fn client_config_builder_with(
  provider: CryptoProvider,
) -> Result<ConfigBuilder<ClientConfig, WantsVerifier>, CertError> {
  Ok(
    ClientConfig::builder_with_provider(SharedCfg::new(provider))
      .with_safe_default_protocol_versions()?,
  )
}

/// Starts a server configuration builder on the workspace TLS provider.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when the provider cannot serve the safe
/// default protocol versions.
pub fn server_config_builder() -> Result<ConfigBuilder<ServerConfig, WantsVerifier>, CertError> {
  server_config_builder_with(default_provider())
}

/// Starts a server configuration builder from an explicit crypto provider.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when the provider cannot serve the safe
/// default protocol versions.
pub fn server_config_builder_with(
  provider: CryptoProvider,
) -> Result<ConfigBuilder<ServerConfig, WantsVerifier>, CertError> {
  Ok(
    ServerConfig::builder_with_provider(SharedCfg::new(provider))
      .with_safe_default_protocol_versions()?,
  )
}

/// Copies an ALPN protocol list into the owned vector rustls expects.
fn alpn_vec(alpn: &[&[u8]]) -> Vec<Vec<u8>> {
  alpn.iter().map(|proto| proto.to_vec()).collect()
}

/// Builds a server-authenticated TLS client configuration without a client certificate.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when rustls rejects the configuration.
pub fn client_config(ca_roots: RootCertStore, alpn: &[&[u8]]) -> Result<ClientConfig, CertError> {
  client_config_with_provider(default_provider(), ca_roots, alpn)
}

/// Builds a server-authenticated TLS client configuration on an explicit provider.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when rustls rejects the configuration.
pub fn client_config_with_provider(
  provider: CryptoProvider,
  ca_roots: RootCertStore,
  alpn: &[&[u8]],
) -> Result<ClientConfig, CertError> {
  let mut cfg = client_config_builder_with(provider)?
    .with_root_certificates(ca_roots)
    .with_no_client_auth();
  cfg.alpn_protocols = alpn_vec(alpn);
  Ok(cfg)
}

/// Builds a mutual-TLS client configuration verifying server certificates
/// against `ca_roots` and presenting `(cert_chain, key_der)` to the server.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when rustls rejects the certificate or key.
pub fn mtls_client_config(
  ca_roots: RootCertStore,
  cert_chain: Vec<CertificateDer<'static>>,
  key_der: PrivateKeyDer<'static>,
  alpn: &[&[u8]],
) -> Result<ClientConfig, CertError> {
  let mut cfg = client_config_builder()?
    .with_root_certificates(ca_roots)
    .with_client_auth_cert(cert_chain, key_der)?;
  cfg.alpn_protocols = alpn_vec(alpn);
  Ok(cfg)
}

/// Builds a server-only TLS configuration without client certificate authentication.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when rustls rejects the certificate or key.
pub fn server_config(
  cert_chain: Vec<CertificateDer<'static>>,
  key_der: PrivateKeyDer<'static>,
  alpn: &[&[u8]],
) -> Result<ServerConfig, CertError> {
  let mut cfg = server_config_builder()?
    .with_no_client_auth()
    .with_single_cert(cert_chain, key_der)?;
  cfg.alpn_protocols = alpn_vec(alpn);
  Ok(cfg)
}

/// Builds a mutual-TLS server configuration requiring client certificates
/// signed by `client_ca_roots` and presenting `(cert_chain, key_der)`.
///
/// # Errors
///
/// Returns [`CertError::TrustStore`] when the client CA store is rejected or
/// [`CertError::Rustls`] when rustls rejects the configuration.
pub fn mtls_server_config(
  client_ca_roots: RootCertStore,
  cert_chain: Vec<CertificateDer<'static>>,
  key_der: PrivateKeyDer<'static>,
  alpn: &[&[u8]],
) -> Result<ServerConfig, CertError> {
  let verifier = WebPkiClientVerifier::builder_with_provider(
    SharedCfg::new(client_ca_roots),
    SharedCfg::new(default_provider()),
  )
  .build()
  .map_err(|_| CertError::TrustStore("invalid client CA trust store".into()))?;
  let mut cfg = server_config_builder()?
    .with_client_cert_verifier(verifier)
    .with_single_cert(cert_chain, key_der)?;
  cfg.alpn_protocols = alpn_vec(alpn);
  Ok(cfg)
}
