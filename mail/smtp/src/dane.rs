//! RFC 6698 / RFC 7672 DANE (`TLSA`) verification and DNSSEC policy resolver.

use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  iter::once,
  result::Result as CoreResult,
};
use std::net::SocketAddr;

use hio_cert::SharedCfg;
use hio_dns::{DnsClient, DnsError, QueryMode, TlsaRecord, dns_wire::RCode};
use hio_trait::{TcpDriver, UdpDriver};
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

use crate::error::{Result, SmtpError};

/// Certificate usage: DANE-TA (trust anchor assertion).
const TLSA_USAGE_DANE_TA: u8 = 2;
/// Certificate usage: DANE-EE (domain-issued end-entity certificate).
const TLSA_USAGE_DANE_EE: u8 = 3;

/// DNSSEC + TLSA lookup outcome for one destination MX host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DanePolicy {
  /// No DNSSEC-authenticated TLSA records exist; opportunistic TLS applies.
  None,
  /// DNSSEC validation failed or returned unusable records; defer without downgrade.
  Bogus(String),
  /// DNSSEC-authenticated TLSA records mandate DANE verification.
  Secure(Vec<TlsaRecord>),
}

/// Evaluates whether `mx_host:port` publishes DNSSEC-authenticated DANE `TLSA` records.
pub async fn resolve_dane_policy<D: UdpDriver + TcpDriver>(
  dns: &DnsClient<D>,
  dns_server: SocketAddr,
  mx_host: &str,
  port: u16,
) -> DanePolicy {
  let owner = format!("_{port}._tcp.{mx_host}");
  let reply = match dns
    .query_tlsa_at(dns_server, &owner, QueryMode::Cached)
    .await
  {
    Ok(reply) => reply,
    Err(DnsError::InvalidName) => return DanePolicy::None,
    Err(err) => {
      return DanePolicy::Bogus(format!("DNSSEC/TLSA lookup failed for {owner}: {err}"));
    }
  };

  if !reply.ad {
    return DanePolicy::None;
  }
  if reply.rcode == RCode::NxDomain.code() {
    return DanePolicy::None;
  }
  if reply.rcode != RCode::NoError.code() {
    return DanePolicy::Bogus(format!("TLSA DNS query returned rcode {}", reply.rcode));
  }
  if reply.tlsa_li.is_empty() {
    return DanePolicy::None;
  }

  let usable: Vec<TlsaRecord> = reply
    .tlsa_li
    .into_iter()
    .filter(|rec| {
      matches!(rec.usage, TLSA_USAGE_DANE_TA | TLSA_USAGE_DANE_EE)
        && rec.selector <= 1
        && rec.matching_type <= 2
        && rec.is_valid_digest_len()
    })
    .collect();

  if usable.is_empty() {
    return DanePolicy::Bogus(format!(
      "DNSSEC-signed TLSA RRset at {owner} has no usable DANE-TA/DANE-EE record"
    ));
  }
  DanePolicy::Secure(usable)
}

/// Builds a [`ClientConfig`] enforcing `tlsa_li` using `base_cfg`'s crypto provider.
pub(crate) fn build_dane_client_config(
  tlsa_li: Vec<TlsaRecord>,
  base_cfg: &ClientConfig,
) -> Result<SharedCfg<ClientConfig>> {
  let provider = SharedCfg::clone(base_cfg.crypto_provider());
  let alg = provider.signature_verification_algorithms;
  let verifier: SharedCfg<dyn ServerCertVerifier> =
    SharedCfg::new(DaneCertVerifier::new(tlsa_li, alg));
  let cfg = ClientConfig::builder_with_provider(provider)
    .with_safe_default_protocol_versions()
    .map_err(|err| SmtpError::Protocol(format!("DANE TLS builder failed: {err}")))?
    .dangerous()
    .with_custom_certificate_verifier(verifier)
    .with_no_client_auth();
  Ok(SharedCfg::new(cfg))
}

/// Custom rustls [`ServerCertVerifier`] validating RFC 6698 / RFC 7672 `DANE-EE` (3) and `DANE-TA` (2).
pub struct DaneCertVerifier {
  tlsa_li: Vec<TlsaRecord>,
  alg: WebPkiSupportedAlgorithms,
}

impl DaneCertVerifier {
  /// Creates a DANE verifier checking `tlsa_li` with signature algorithms `alg`.
  #[must_use]
  pub fn new(tlsa_li: Vec<TlsaRecord>, alg: WebPkiSupportedAlgorithms) -> Self {
    Self { tlsa_li, alg }
  }
}

impl Debug for DaneCertVerifier {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("DaneCertVerifier")
      .field("record_cnt", &self.tlsa_li.len())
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
    if self
      .tlsa_li
      .iter()
      .filter(|rec| rec.usage == TLSA_USAGE_DANE_EE)
      .any(|rec| matches_tlsa_record(rec, end_entity.as_ref()))
    {
      return Ok(ServerCertVerified::assertion());
    }

    let parsed_ee = ParsedCertificate::try_from(end_entity)?;
    for rec in self
      .tlsa_li
      .iter()
      .filter(|rec| rec.usage == TLSA_USAGE_DANE_TA)
    {
      for candidate in once(end_entity).chain(intermediate_li.iter()) {
        if !matches_tlsa_record(rec, candidate.as_ref()) {
          continue;
        }
        let mut root = RootCertStore::empty();
        if root.add(candidate.clone().into_owned()).is_err() {
          continue;
        }
        if verify_server_cert_signed_by_trust_anchor(
          &parsed_ee,
          &root,
          intermediate_li,
          now,
          self.alg.all,
        )
        .is_ok()
          && verify_server_name(&parsed_ee, server_name).is_ok()
        {
          return Ok(ServerCertVerified::assertion());
        }
      }
    }

    Err(RustlsError::InvalidCertificate(
      CertificateError::UnknownIssuer,
    ))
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

/// Checks whether DER certificate `cert_der` satisfies a single `TLSA` record.
pub fn matches_tlsa_record(rec: &TlsaRecord, cert_der: &[u8]) -> bool {
  let selected = match rec.selector {
    0 => cert_der,
    1 => match extract_spki_der(cert_der) {
      Some(spki) => spki,
      None => return false,
    },
    _ => return false,
  };
  match rec.matching_type {
    0 => selected == rec.cert_data.as_slice(),
    1 => sha256(selected).as_slice() == rec.cert_data.as_slice(),
    2 => sha512(selected).as_slice() == rec.cert_data.as_slice(),
    _ => false,
  }
}

/// Extracts the full `SubjectPublicKeyInfo` DER TLV slice from an X.509 certificate.
pub fn extract_spki_der(cert_der: &[u8]) -> Option<&[u8]> {
  let mut outer = DerReader::new(cert_der);
  let (tag, cert_seq) = outer.tlv()?;
  if tag != 0x30 {
    return None;
  }
  let mut cert = DerReader::new(cert_seq);
  let (tag, tbs) = cert.tlv()?;
  if tag != 0x30 {
    return None;
  }
  let mut reader = DerReader::new(tbs);
  let (first_tag, _) = reader.tlv()?;
  if first_tag == 0xa0 {
    // Explicit [0] version present; consume serialNumber next.
    reader.tlv()?;
  }
  reader.tlv()?; // signature AlgorithmIdentifier
  reader.tlv()?; // issuer Name
  reader.tlv()?; // validity SEQUENCE
  reader.tlv()?; // subject Name
  let (spki_tag, spki_tlv) = reader.tlv_with_header()?;
  (spki_tag == 0x30).then_some(spki_tlv)
}

struct DerReader<'a> {
  buf: &'a [u8],
}

impl<'a> DerReader<'a> {
  #[inline]
  fn new(buf: &'a [u8]) -> Self {
    Self { buf }
  }

  fn tlv(&mut self) -> Option<(u8, &'a [u8])> {
    let (&tag, rest) = self.buf.split_first()?;
    let (len, rest) = der_len(rest)?;
    let (val, rest) = rest.split_at_checked(len)?;
    self.buf = rest;
    Some((tag, val))
  }

  fn tlv_with_header(&mut self) -> Option<(u8, &'a [u8])> {
    let start = self.buf;
    let (&tag, rest) = self.buf.split_first()?;
    let (len, rest) = der_len(rest)?;
    let (_val, tail) = rest.split_at_checked(len)?;
    let total = start.len() - tail.len();
    self.buf = tail;
    Some((tag, &start[..total]))
  }
}

fn der_len(buf: &[u8]) -> Option<(usize, &[u8])> {
  let (&first, rest) = buf.split_first()?;
  if first & 0x80 == 0 {
    return Some((usize::from(first), rest));
  }
  let cnt = usize::from(first & 0x7f);
  if cnt == 0 || cnt > 4 {
    return None;
  }
  let (head, rest) = rest.split_at_checked(cnt)?;
  let len = head
    .iter()
    .fold(0usize, |acc, &b| (acc << 8) | usize::from(b));
  Some((len, rest))
}

/// Computes FIPS 180-4 SHA-256 digest of `data`.
fn sha256(data: &[u8]) -> [u8; 32] {
  const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
  ];
  let mut h: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
  ];
  let bit_len = (data.len() as u64).wrapping_mul(8);
  let pad_len = (64 - ((data.len() + 9) % 64)) % 64;
  let mut padded = Vec::with_capacity(data.len() + 9 + pad_len);
  padded.extend_from_slice(data);
  padded.push(0x80);
  padded.resize(padded.len() + pad_len, 0);
  padded.extend_from_slice(&bit_len.to_be_bytes());

  for block in padded.as_chunks::<64>().0 {
    let mut w = [0u32; 64];
    for (idx, word) in block.as_chunks::<4>().0.iter().enumerate() {
      w[idx] = u32::from_be_bytes(*word);
    }
    for i in 16..64 {
      let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
      let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
      w[i] = w[i - 16]
        .wrapping_add(s0)
        .wrapping_add(w[i - 7])
        .wrapping_add(s1);
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
    for i in 0..64 {
      let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
      let ch = (e & f) ^ ((!e) & g);
      let t1 = hh
        .wrapping_add(s1)
        .wrapping_add(ch)
        .wrapping_add(K[i])
        .wrapping_add(w[i]);
      let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
      let maj = (a & b) ^ (a & c) ^ (b & c);
      let t2 = s0.wrapping_add(maj);
      hh = g;
      g = f;
      f = e;
      e = d.wrapping_add(t1);
      d = c;
      c = b;
      b = a;
      a = t1.wrapping_add(t2);
    }
    let next = [a, b, c, d, e, f, g, hh];
    for (dst, src) in h.iter_mut().zip(next) {
      *dst = dst.wrapping_add(src);
    }
  }
  let mut out = [0u8; 32];
  for (idx, word) in h.iter().enumerate() {
    out[idx * 4..idx * 4 + 4].copy_from_slice(&word.to_be_bytes());
  }
  out
}

/// Computes FIPS 180-4 SHA-512 digest of `data`.
fn sha512(data: &[u8]) -> [u8; 64] {
  const K: [u64; 80] = [
    0x428a2f98d728ae22,
    0x7137449123ef65cd,
    0xb5c0fbcfec4d3b2f,
    0xe9b5dba58189dbbc,
    0x3956c25bf348b538,
    0x59f111f1b605d019,
    0x923f82a4af194f9b,
    0xab1c5ed5da6d8118,
    0xd807aa98a3030242,
    0x12835b0145706fbe,
    0x243185be4ee4b28c,
    0x550c7dc3d5ffb4e2,
    0x72be5d74f27b896f,
    0x80deb1fe3b1696b1,
    0x9bdc06a725c71235,
    0xc19bf174cf692694,
    0xe49b69c19ef14ad2,
    0xefbe4786384f25e3,
    0x0fc19dc68b8cd5b5,
    0x240ca1cc77ac9c65,
    0x2de92c6f592b0275,
    0x4a7484aa6ea6e483,
    0x5cb0a9dcbd41fbd4,
    0x76f988da831153b5,
    0x983e5152ee66dfab,
    0xa831c66d2db43210,
    0xb00327c898fb213f,
    0xbf597fc7beef0ee4,
    0xc6e00bf33da88fc2,
    0xd5a79147930aa725,
    0x06ca6351e003826f,
    0x142929670a0e6e70,
    0x27b70a8546d22ffc,
    0x2e1b21385c26c926,
    0x4d2c6dfc5ac42aed,
    0x53380d139d95b3df,
    0x650a73548baf63de,
    0x766a0abb3c77b2a8,
    0x81c2c92e47edaee6,
    0x92722c851482353b,
    0xa2bfe8a14cf10364,
    0xa81a664bbc423001,
    0xc24b8b70d0f89791,
    0xc76c51a30654be30,
    0xd192e819d6ef5218,
    0xd69906245565a910,
    0xf40e35855771202a,
    0x106aa07032bbd1b8,
    0x19a4c116b8d2d0c8,
    0x1e376c085141ab53,
    0x2748774cdf8eeb99,
    0x34b0bcb5e19b48a8,
    0x391c0cb3c5c95a63,
    0x4ed8aa4ae3418acb,
    0x5b9cca4f7763e373,
    0x682e6ff3d6b2b8a3,
    0x748f82ee5defb2fc,
    0x78a5636f43172f60,
    0x84c87814a1f0ab72,
    0x8cc702081a6439ec,
    0x90befffa23631e28,
    0xa4506cebde82bde9,
    0xbef9a3f7b2c67915,
    0xc67178f2e372532b,
    0xca273eceea26619c,
    0xd186b8c721c0c207,
    0xeada7dd6cde0eb1e,
    0xf57d4f7fee6ed178,
    0x06f067aa72176fba,
    0x0a637dc5a2c898a6,
    0x113f9804bef90dae,
    0x1b710b35131c471b,
    0x28db77f523047d84,
    0x32caab7b40c72493,
    0x3c9ebe0a15c9bebc,
    0x431d67c49c100d4c,
    0x4cc5d4becb3e42b6,
    0x597f299cfc657e2a,
    0x5fcb6fab3ad6faec,
    0x6c44198c4a475817,
  ];
  let mut h: [u64; 8] = [
    0x6a09e667f3bcc908,
    0xbb67ae8584caa73b,
    0x3c6ef372fe94f82b,
    0xa54ff53a5f1d36f1,
    0x510e527fade682d1,
    0x9b05688c2b3e6c1f,
    0x1f83d9abfb41bd6b,
    0x5be0cd19137e2179,
  ];
  let bit_len = (data.len() as u128).wrapping_mul(8);
  let pad_len = (128 - ((data.len() + 17) % 128)) % 128;
  let mut padded = Vec::with_capacity(data.len() + 17 + pad_len);
  padded.extend_from_slice(data);
  padded.push(0x80);
  padded.resize(padded.len() + pad_len, 0);
  padded.extend_from_slice(&bit_len.to_be_bytes());

  for block in padded.as_chunks::<128>().0 {
    let mut w = [0u64; 80];
    for (idx, word) in block.as_chunks::<8>().0.iter().enumerate() {
      w[idx] = u64::from_be_bytes(*word);
    }
    for i in 16..80 {
      let s0 = w[i - 15].rotate_right(1) ^ w[i - 15].rotate_right(8) ^ (w[i - 15] >> 7);
      let s1 = w[i - 2].rotate_right(19) ^ w[i - 2].rotate_right(61) ^ (w[i - 2] >> 6);
      w[i] = w[i - 16]
        .wrapping_add(s0)
        .wrapping_add(w[i - 7])
        .wrapping_add(s1);
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
    for i in 0..80 {
      let s1 = e.rotate_right(14) ^ e.rotate_right(18) ^ e.rotate_right(41);
      let ch = (e & f) ^ ((!e) & g);
      let t1 = hh
        .wrapping_add(s1)
        .wrapping_add(ch)
        .wrapping_add(K[i])
        .wrapping_add(w[i]);
      let s0 = a.rotate_right(28) ^ a.rotate_right(34) ^ a.rotate_right(39);
      let maj = (a & b) ^ (a & c) ^ (b & c);
      let t2 = s0.wrapping_add(maj);
      hh = g;
      g = f;
      f = e;
      e = d.wrapping_add(t1);
      d = c;
      c = b;
      b = a;
      a = t1.wrapping_add(t2);
    }
    let next = [a, b, c, d, e, f, g, hh];
    for (dst, src) in h.iter_mut().zip(next) {
      *dst = dst.wrapping_add(src);
    }
  }
  let mut out = [0u8; 64];
  for (idx, word) in h.iter().enumerate() {
    out[idx * 8..idx * 8 + 8].copy_from_slice(&word.to_be_bytes());
  }
  out
}
