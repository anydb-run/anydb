//! Turns one loaded bundle into reusable TCP and QUIC server configurations.

use std::time::SystemTime;

use graviola_quic::hashing::{Hash, Sha256};
use hio_cert_trait::{CertBundle, CertChain, PrivateKey};
use rustls::{
  ConfigBuilder, ServerConfig, WantsVerifier,
  crypto::CryptoProvider,
  pki_types::{CertificateDer, PrivateKeyDer, pem::Error as PemError},
  sign::{CertifiedKey, SingleCertAndKey},
};
use rustls_graviola_quic::default_provider;

use crate::{
  CertStoreCfg, SharedCfg, SharedQuicServerConfig,
  builder::{
    parse_pem_certs, parse_pem_key, server_config,
    server_config_builder as base_server_config_builder,
    server_config_builder_with as base_server_config_builder_with,
  },
  der::parse_not_after,
  error::CertError,
};

/// Verified key material shared across TCP and QUIC configurations.
pub struct PreparedMaterial {
  /// Verified leaf-first certificate chain and signing key.
  pub certified: SharedCfg<CertifiedKey>,
  /// Shared crypto provider used when constructing server configurations.
  pub provider: SharedCfg<CryptoProvider>,
  /// Leaf certificate expiry.
  pub not_after: SystemTime,
  /// SHA-256 digest of the leaf certificate DER.
  pub sha256: [u8; 32],
}

/// Certificate material shared by both cached server configurations.
pub struct Prepared {
  /// Configuration for a TCP TLS listener.
  pub tcp: SharedCfg<ServerConfig>,
  /// Configuration for a QUIC TLS endpoint.
  pub quic: SharedQuicServerConfig,
  /// Leaf certificate expiry.
  pub not_after: SystemTime,
  /// SHA-256 digest of the leaf certificate DER.
  pub sha256: [u8; 32],
}

/// Parses and pairs pre-decoded DER certificate chain and private key into
/// reusable verified key material without building listener configs yet.
///
/// The inputs are `Send`, so [`crate::CertStore`] runs this CPU-heavy asymmetric
/// verification off-core in the blocking pool.
///
/// # Errors
///
/// Returns [`CertError`] when the chain or key cannot be parsed or paired.
pub fn parse_material(
  chain: Vec<CertificateDer<'static>>,
  key: PrivateKeyDer<'static>,
) -> Result<PreparedMaterial, CertError> {
  let provider = default_provider();
  let certified = CertifiedKey::from_der(chain, key, &provider)?;
  let leaf = certified.cert.first().ok_or(CertError::EmptyChain)?;
  let not_after = parse_not_after(leaf.as_ref()).ok_or(CertError::InvalidValidity)?;
  let mut sha256 = [0_u8; 32];
  sha256.copy_from_slice(Sha256::hash(leaf.as_ref()).as_ref());
  Ok(PreparedMaterial {
    certified: SharedCfg::new(certified),
    provider: SharedCfg::new(provider),
    not_after,
    sha256,
  })
}

/// Builds a TCP or QUIC server configuration from pre-verified [`PreparedMaterial`].
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when rustls rejects the configuration.
pub fn build_cfg_for(
  material: &PreparedMaterial,
  alpn: Vec<Vec<u8>>,
  ktls: bool,
) -> Result<SharedCfg<ServerConfig>, CertError> {
  build_cfg_with(&material.certified, &material.provider, alpn, ktls)
}

/// Builds the shared configurations one bundle describes.
///
/// The private key is loaded and matched against the leaf certificate through
/// the graviola provider, the leaf expiry is parsed from DER without an X.509
/// dependency, and both configurations share the parsed
/// [`CertifiedKey`].
///
/// # Errors
///
/// Returns [`CertError`] when the chain or key cannot be decoded or paired, or
/// when rustls rejects the configuration.
pub fn prepare(bundle: CertBundle, cfg: &CertStoreCfg) -> Result<Prepared, CertError> {
  let CertBundle { chain, key, .. } = bundle;
  let chain = chain_der(chain)?;
  let key = key_der(key)?;
  let material = parse_material(chain, key)?;
  let tcp = build_cfg_for(&material, cfg.alpn_tcp.clone(), cfg.ktls)?;
  let quic = build_cfg_for(&material, cfg.alpn_quic.clone(), false)?;
  Ok(Prepared {
    tcp,
    quic,
    not_after: material.not_after,
    sha256: material.sha256,
  })
}

/// Decodes the certificate chain into DER entries, leaf first.
///
/// # Errors
///
/// Returns [`CertError::Pem`] for invalid PEM data or [`CertError::EmptyChain`]
/// when no certificate is present.
pub fn chain_der(chain: CertChain) -> Result<Vec<CertificateDer<'static>>, CertError> {
  let der_li = match chain {
    CertChain::Pem(pem) => parse_pem_certs(pem.as_bytes())?,
    CertChain::Der(der_li) => der_li
      .into_iter()
      .map(|der| CertificateDer::from(der.into_vec()))
      .collect(),
    CertChain::SharedDer(der_li) => der_li
      .into_iter()
      .map(|der| CertificateDer::from(der.to_vec()))
      .collect(),
  };
  if der_li.is_empty() {
    return Err(CertError::EmptyChain);
  }
  Ok(der_li)
}

/// Decodes the private key into a rustls key handle.
///
/// # Errors
///
/// Returns [`CertError::Pem`], [`CertError::MissingKey`], or
/// [`CertError::InvalidKey`].
pub fn key_der(key: PrivateKey) -> Result<PrivateKeyDer<'static>, CertError> {
  match &key {
    PrivateKey::Pem(pem) => match parse_pem_key(pem.as_bytes()) {
      Ok(key) => Ok(key),
      Err(CertError::Pem(PemError::NoItemsFound)) => Err(CertError::MissingKey),
      Err(err) => Err(err),
    },
    PrivateKey::Der(der) => {
      PrivateKeyDer::try_from(der.to_vec()).map_err(|_| CertError::InvalidKey)
    }
    PrivateKey::SharedDer(der) => {
      PrivateKeyDer::try_from(der.to_vec()).map_err(|_| CertError::InvalidKey)
    }
  }
}

/// Starts a server configuration builder using an explicit shared provider.
fn server_cfg_builder_with(
  provider: SharedCfg<CryptoProvider>,
) -> Result<ConfigBuilder<ServerConfig, WantsVerifier>, CertError> {
  base_server_config_builder_with(provider.as_ref().clone())
}

/// Starts a server configuration builder on the workspace TLS provider.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when the provider cannot serve the safe
/// default protocol versions.
pub fn server_config_builder() -> Result<ConfigBuilder<ServerConfig, WantsVerifier>, CertError> {
  base_server_config_builder()
}

/// Builds a server configuration from one certificate bundle and ALPN list.
///
/// # Errors
///
/// Returns [`CertError`] when the bundle material or configuration is invalid.
pub fn build_server_config(
  bundle: CertBundle,
  alpn: Vec<Vec<u8>>,
) -> Result<ServerConfig, CertError> {
  let chain = chain_der(bundle.chain)?;
  let key = key_der(bundle.key)?;
  let alpn_ref = alpn.iter().map(Vec::as_slice).collect::<Vec<_>>();
  server_config(chain, key, &alpn_ref)
}

/// Applies the kTLS secret-extraction and ticket suppression policy to `cfg`.
fn apply_ktls(cfg: &mut ServerConfig, ktls: bool) {
  if ktls {
    // kTLS needs the traffic secrets, and a TLS 1.3 ticket is a post-handshake
    // record the kernel cannot hand back to userspace once it owns the socket.
    cfg.enable_secret_extraction = true;
    cfg.send_tls13_tickets = 0;
  }
}

/// Builds a shared kTLS-ready server configuration with traffic-secret
/// extraction enabled and TLS 1.3 session tickets disabled.
///
/// # Errors
///
/// Returns [`CertError`] when the bundle material or configuration is invalid.
pub fn build_ktls_server_cfg(
  bundle: CertBundle,
  alpn: Vec<Vec<u8>>,
) -> Result<SharedCfg<ServerConfig>, CertError> {
  let mut cfg = build_server_config(bundle, alpn)?;
  apply_ktls(&mut cfg, true);
  Ok(SharedCfg::new(cfg))
}

/// Builds one server configuration around the shared certified key using an
/// explicit shared crypto provider.
fn build_cfg_with(
  certified: &SharedCfg<CertifiedKey>,
  provider: &SharedCfg<CryptoProvider>,
  alpn: Vec<Vec<u8>>,
  ktls: bool,
) -> Result<SharedCfg<ServerConfig>, CertError> {
  let mut cfg = server_cfg_builder_with(SharedCfg::clone(provider))?
    .with_no_client_auth()
    .with_cert_resolver(SharedCfg::new(SingleCertAndKey::from(SharedCfg::clone(
      certified,
    ))));
  cfg.alpn_protocols = alpn;
  apply_ktls(&mut cfg, ktls);
  Ok(SharedCfg::new(cfg))
}

/// Builds one server configuration around the shared certified key.
///
/// # Errors
///
/// Returns [`CertError::Rustls`] when rustls rejects the configuration.
pub fn build_cfg(
  certified: &SharedCfg<CertifiedKey>,
  alpn: Vec<Vec<u8>>,
) -> Result<SharedCfg<ServerConfig>, CertError> {
  build_cfg_with(certified, &SharedCfg::new(default_provider()), alpn, false)
}
