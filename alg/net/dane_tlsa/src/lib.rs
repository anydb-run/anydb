//! RFC 6698 / RFC 7672 DANE (`TLSA`) certificate verification and SPKI DER extraction.
//!
//! This crate provides pure, zero-I/O DANE `TLSA` record matching, X.509
//! `SubjectPublicKeyInfo` DER extraction, a [`rustls`] [`ServerCertVerifier`],
//! and a helper to build a [`rustls::ClientConfig`] enforcing DANE policies.
//!
//! [`ServerCertVerifier`]: rustls::client::danger::ServerCertVerifier

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod der;
mod entry;
mod verifier;

pub use der::extract_spki_der;
pub use entry::{
  TLSA_MATCH_EXACT, TLSA_MATCH_SHA256, TLSA_MATCH_SHA512, TLSA_SELECTOR_CERT, TLSA_SELECTOR_SPKI,
  TLSA_USAGE_DANE_EE, TLSA_USAGE_DANE_TA, TlsaEntry, matches_tlsa,
};
pub use verifier::{DaneCertVerifier, build_dane_client_cfg};
