//! `rustls` DANE certificate verifier and `ClientConfig` builder.

use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  iter::once,
  result::Result as CoreResult,
};
use std::sync::Arc;

use rustls::{
  CertificateError, ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore,
  SignatureScheme,
  client::{
    danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    verify_server_cert_signed_by_trust_anchor, verify_server_name,
  },
  crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature},
  pki_types::{CertificateDer, ServerName, UnixTime},
  server::ParsedCertificate,
};

use crate::{TLSA_USAGE_DANE_EE, TLSA_USAGE_DANE_TA, TlsaEntry, entry::CertDigestCache};

/// Custom `rustls` [`ServerCertVerifier`] validating RFC 6698 / RFC 7672 `DANE-EE` (`3`)
/// and `DANE-TA` (`2`) policies.
pub struct DaneCertVerifier {
  entry_li: Vec<TlsaEntry>,
  alg: WebPkiSupportedAlgorithms,
}

impl DaneCertVerifier {
  /// Creates a DANE verifier checking `entry_li` with signature algorithms `alg`.
  #[must_use]
  pub const fn new(entry_li: Vec<TlsaEntry>, alg: WebPkiSupportedAlgorithms) -> Self {
    Self { entry_li, alg }
  }
}

impl Debug for DaneCertVerifier {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("DaneCertVerifier")
      .field("entry_cnt", &self.entry_li.len())
      .finish_non_exhaustive()
  }
}

impl ServerCertVerifier for DaneCertVerifier {
  fn verify_server_cert(
    &self,
    end_entity: &CertificateDer<'_>,
    intermediate_li: &[CertificateDer<'_>],
    server_name: &ServerName<'_>,
    _ocsp_response: &[u8],
    now: UnixTime,
  ) -> CoreResult<ServerCertVerified, RustlsError> {
    let mut ee_cache = CertDigestCache::new(end_entity.as_ref());
    if self
      .entry_li
      .iter()
      .filter(|entry| entry.usage == TLSA_USAGE_DANE_EE)
      .any(|entry| ee_cache.matches(entry))
    {
      return Ok(ServerCertVerified::assertion());
    }

    let parsed_ee = ParsedCertificate::try_from(end_entity)?;
    let has_ta = self
      .entry_li
      .iter()
      .any(|entry| entry.usage == TLSA_USAGE_DANE_TA);
    if !has_ta {
      return Err(RustlsError::InvalidCertificate(
        CertificateError::UnknownIssuer,
      ));
    }

    let mut last_err: Option<RustlsError> = None;
    for candidate in once(end_entity).chain(intermediate_li.iter()) {
      let mut cache = CertDigestCache::new(candidate.as_ref());
      let matched = self
        .entry_li
        .iter()
        .filter(|entry| entry.usage == TLSA_USAGE_DANE_TA)
        .any(|entry| cache.matches(entry));
      if !matched {
        continue;
      }

      let mut root = RootCertStore::empty();
      if let Err(err) = root.add(candidate.clone().into_owned()) {
        last_err = Some(err);
        continue;
      }
      match verify_server_cert_signed_by_trust_anchor(
        &parsed_ee,
        &root,
        intermediate_li,
        now,
        self.alg.all,
      ) {
        Ok(()) => {
          verify_server_name(&parsed_ee, server_name)?;
          return Ok(ServerCertVerified::assertion());
        }
        Err(err) => last_err = Some(err),
      }
    }

    Err(match last_err {
      Some(err) => err,
      None => RustlsError::InvalidCertificate(CertificateError::UnknownIssuer),
    })
  }

  fn verify_tls12_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> CoreResult<HandshakeSignatureValid, RustlsError> {
    verify_tls12_signature(message, cert, dss, &self.alg)
  }

  fn verify_tls13_signature(
    &self,
    message: &[u8],
    cert: &CertificateDer<'_>,
    dss: &DigitallySignedStruct,
  ) -> CoreResult<HandshakeSignatureValid, RustlsError> {
    verify_tls13_signature(message, cert, dss, &self.alg)
  }

  fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
    self.alg.supported_schemes()
  }
}

/// Builds a [`ClientConfig`] enforcing `entry_li` using `base_cfg`'s crypto provider.
///
/// # Errors
///
/// Returns [`rustls::Error`] if `base_cfg`'s crypto provider does not support
/// `rustls`'s safe default protocol versions.
pub fn build_dane_client_cfg(
  entry_li: Vec<TlsaEntry>,
  base_cfg: &ClientConfig,
) -> CoreResult<Arc<ClientConfig>, RustlsError> {
  let provider = Arc::clone(base_cfg.crypto_provider());
  let alg = provider.signature_verification_algorithms;
  let verifier: Arc<dyn ServerCertVerifier> = Arc::new(DaneCertVerifier::new(entry_li, alg));
  let cfg = ClientConfig::builder_with_provider(provider)
    .with_safe_default_protocol_versions()?
    .dangerous()
    .with_custom_certificate_verifier(verifier)
    .with_no_client_auth();
  Ok(Arc::new(cfg))
}
