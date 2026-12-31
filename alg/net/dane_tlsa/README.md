[![crates.io](https://img.shields.io/crates/v/dane_tlsa.svg)](https://crates.io/crates/dane_tlsa) [![docs.rs](https://img.shields.io/docsrs/dane_tlsa)](https://docs.rs/dane_tlsa) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# dane_tlsa

Pure zero-I/O RFC 6698 / RFC 7672 DANE (`TLSA`) certificate verifier, X.509 `SubjectPublicKeyInfo` DER extractor, and `rustls::ClientConfig` builder.

- [Features](#features)
- [Usage Demo](#usage-demo)
- [API Overview](#api-overview)

## Features

- Pure X.509 `SubjectPublicKeyInfo` DER extraction (`extract_spki_der`) supporting v1/v2/v3 certificates with canonical DER length checks and zero unsafe code
- Full `TLSA` selector (`0` Cert / `1` SPKI) and matching-type (`0` Exact / `1` SHA-256 via `sha2` / `2` SHA-512 via `sha2`) verification (`matches_tlsa`, `TlsaEntry`)
- Custom `rustls::client::danger::ServerCertVerifier` (`DaneCertVerifier`) supporting `DANE-EE` (usage `3`) and `DANE-TA` (usage `2`, with trust-anchor chain and server-name validation)
- Zero-boilerplate `rustls::ClientConfig` helper (`build_dane_client_cfg`) preserving the caller's `CryptoProvider`
- Optional `dns_wire` feature enabling direct `TlsaEntry::from_rdata` conversion without intermediate glue

## Usage Demo

```rust
use core::time::Duration;
use std::sync::Arc;

use dane_tlsa::{
  DaneCertVerifier, TLSA_MATCH_SHA256, TLSA_SELECTOR_SPKI, TLSA_USAGE_DANE_EE, TlsaEntry,
  build_dane_client_cfg, extract_spki_der, matches_tlsa,
};
use rustls::{
  ClientConfig, RootCertStore,
  client::danger::ServerCertVerifier as _,
  pki_types::{CertificateDer, ServerName, UnixTime},
};
use sha2::{Digest as _, Sha256};

fn verify_dane(cert_der: &[u8]) -> Result<(), rustls::Error> {
  let Some(spki) = extract_spki_der(cert_der) else {
    return Err(rustls::Error::General(String::from("invalid certificate")));
  };
  let entry = TlsaEntry::new(
    TLSA_USAGE_DANE_EE,
    TLSA_SELECTOR_SPKI,
    TLSA_MATCH_SHA256,
    Sha256::digest(spki).to_vec(),
  );
  assert!(entry.is_usable());
  assert!(matches_tlsa(&entry, cert_der));

  let provider = Arc::new(rustls_graviola_quic::default_provider());
  let verifier = DaneCertVerifier::new(
    vec![entry.clone()],
    provider.signature_verification_algorithms,
  );
  let ee = CertificateDer::from(cert_der.to_vec());
  let server_name = ServerName::try_from("mail.example.test")
    .map_err(|err| rustls::Error::General(err.to_string()))?;
  let now = UnixTime::since_unix_epoch(Duration::from_secs(1_893_456_000));
  verifier.verify_server_cert(&ee, &[], &server_name, &[], now)?;

  let base_cfg = ClientConfig::builder_with_provider(provider)
    .with_safe_default_protocol_versions()?
    .with_root_certificates(RootCertStore::empty())
    .with_no_client_auth();
  let _dane_cfg = build_dane_client_cfg(vec![entry], &base_cfg)?;
  Ok(())
}
```

## API Overview

- `TlsaEntry`: parsed `TLSA` record fields (`usage`, `selector`, `matching_type`, `cert_data`) with `new`, `parse_wire`, `is_valid_digest_len`, `is_usable`, and optional `from_rdata` (`dns_wire` feature)
- `DaneCertVerifier`: implements `rustls::client::danger::ServerCertVerifier` for `DANE-EE` (`3`) and `DANE-TA` (`2`)
- `matches_tlsa`: evaluates whether a DER certificate matches a `TlsaEntry`
- `extract_spki_der`: extracts the full `SubjectPublicKeyInfo` TLV slice from an X.509 DER certificate
- `build_dane_client_cfg`: constructs `Arc<rustls::ClientConfig>` enforcing `DaneCertVerifier` while keeping `base_cfg`'s `CryptoProvider`
