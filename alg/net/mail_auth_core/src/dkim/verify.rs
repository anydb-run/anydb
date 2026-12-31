//! Zero-regex DKIM signature parsing and hardened verification (`verify` feature).

use ed25519_dalek::{Signature as EdSignature, VerifyingKey};
use ihash::{HashMap, HashMapExt};
use num_bigint_dig::BigUint;
use rsa::{PublicKey, pkcs8::DecodePublicKey, traits::PublicKeyParts};
use sha2::{Digest, Sha256};

use crate::{
  ascii::match_domain_suffix_ascii_ci,
  crypto::ct_eq,
  dkim::{
    DkimAlg, DkimCanon, ED25519_PUB_LEN, ED25519_SIG_LEN,
    canon::{
      build_header_buckets, decode_b64_fws, feed_header, for_each_unique_tag, hash_body_checked,
      split_msg, strip_b_tag_value, strip_fws, trim_fws,
    },
    rsa_pkcs1v15_sha256_verify,
  },
  error::{Error, Result},
};

/// Minimum unconditional RSA key size enforced on parsing to reject broken 512/768-bit keys.
const MIN_RSA_PARSE_BITS: usize = 1024;
/// Default strict minimum RSA key size recommended for modern mail acceptance.
pub const DEFAULT_MIN_RSA_BITS: usize = 2048;

/// Verification policy controls for DKIM signature validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DkimVerifyOpts {
  /// Optional current Unix timestamp for checking `x=` expiration and `t=` future skew.
  pub now_unix_sec: Option<u64>,
  /// Maximum tolerated clock skew for `t=` timestamps ahead of `now_unix_sec`.
  pub max_clock_skew_sec: u64,
  /// Minimum accepted RSA modulus bit length.
  pub min_rsa_bits: usize,
  /// Reject signatures specifying `l=` smaller than the full message body length.
  pub reject_body_truncation: bool,
}

impl Default for DkimVerifyOpts {
  fn default() -> Self {
    Self {
      now_unix_sec: None,
      max_clock_skew_sec: 300,
      min_rsa_bits: DEFAULT_MIN_RSA_BITS,
      reject_body_truncation: false,
    }
  }
}

/// Parsed DKIM DNS TXT key record including policy flags (`t=y`, `t=s`).
#[derive(Debug, Clone)]
pub struct DkimTxtRecord {
  pub pub_key: DkimPublicKey,
  /// `t=y` testing mode flag.
  pub testing: bool,
  /// `t=s` strict alignment flag requiring `i=` domain to match `d=` exactly.
  pub strict_domain: bool,
}

impl DkimTxtRecord {
  /// Parses a DKIM DNS TXT record (`v=DKIM1; k=rsa|ed25519; p=...`), rejecting
  /// duplicate tags, revoked empty `p=`, and unknown service constraints.
  pub fn parse_txt(txt: &str) -> Result<Self> {
    let mut alg_kind = "rsa";
    let mut p_val: Option<&str> = None;
    let mut testing = false;
    let mut strict_domain = false;
    let mut is_first = true;

    for_each_unique_tag(
      txt,
      trim_fws,
      || Error::InvalidPublicKey,
      || Error::InvalidPublicKey,
      |name, val| {
        let is_v = name.eq_ignore_ascii_case("v");
        if is_first && is_v && !val.eq_ignore_ascii_case("DKIM1") {
          return Err(Error::InvalidPublicKey);
        }
        is_first = false;

        if is_v {
          if !val.eq_ignore_ascii_case("DKIM1") {
            return Err(Error::InvalidPublicKey);
          }
        } else if name.eq_ignore_ascii_case("k") {
          alg_kind = val;
        } else if name.eq_ignore_ascii_case("p") {
          p_val = Some(val);
        } else if name.eq_ignore_ascii_case("s") {
          let email_ok = val
            .split(':')
            .any(|s| matches!(trim_fws(s).to_ascii_lowercase().as_str(), "*" | "email"));
          if !email_ok {
            return Err(Error::InvalidPublicKey);
          }
        } else if name.eq_ignore_ascii_case("t") {
          for flag in val.split(':') {
            let f = trim_fws(flag);
            if f.eq_ignore_ascii_case("y") {
              testing = true;
            } else if f.eq_ignore_ascii_case("s") {
              strict_domain = true;
            }
          }
        }
        Ok(())
      },
    )?;

    let p_str = p_val.ok_or(Error::InvalidPublicKey)?;
    if p_str.is_empty() {
      // Empty p= indicates a revoked key (RFC 6376 §3.6.1).
      return Err(Error::InvalidPublicKey);
    }
    let key_byte_li = decode_b64_fws(p_str)?;

    let pub_key = if alg_kind.eq_ignore_ascii_case("rsa") {
      DkimPublicKey::from_raw(DkimAlg::Rsa2048Sha256, &key_byte_li)?
    } else if alg_kind.eq_ignore_ascii_case("ed25519") {
      DkimPublicKey::from_raw(DkimAlg::Ed25519Sha256, &key_byte_li)?
    } else {
      return Err(Error::UnsupportedAlg);
    };

    Ok(Self {
      pub_key,
      testing,
      strict_domain,
    })
  }
}

/// Parsed DKIM-Signature header retaining original raw header line for canonicalized verification.
#[derive(Debug, Clone)]
pub struct DkimSignature<'a> {
  pub alg: DkimAlg,
  pub header_canon: DkimCanon,
  pub body_canon: DkimCanon,
  pub domain: &'a str,
  pub selector: &'a str,
  pub header_li: Vec<String>,
  pub body_hash: Vec<u8>,
  pub sig: Vec<u8>,
  pub body_limit: Option<usize>,
  pub timestamp: Option<u64>,
  pub expire: Option<u64>,
  pub identity: Option<&'a str>,
  pub raw_line: &'a str,
}

impl<'a> DkimSignature<'a> {
  /// Parses a `DKIM-Signature` header line, enforcing `v=1` first and rejecting duplicate tags.
  pub fn parse(input: &'a str) -> Result<Self> {
    let trimmed = input.trim_end_matches(['\r', '\n']);
    let (raw_line, value) = match split_sig_header(trimmed) {
      Some(val) => (trimmed, val),
      None => return Err(Error::InvalidDkimTag),
    };

    let mut is_first = true;
    let mut alg: Option<DkimAlg> = None;
    let mut header_canon = DkimCanon::Simple;
    let mut body_canon = DkimCanon::Simple;
    let mut domain: Option<&'a str> = None;
    let mut selector: Option<&'a str> = None;
    let mut header_li: Option<Vec<String>> = None;
    let mut body_hash: Option<Vec<u8>> = None;
    let mut sig: Option<Vec<u8>> = None;
    let mut body_limit: Option<usize> = None;
    let mut timestamp: Option<u64> = None;
    let mut expire: Option<u64> = None;
    let mut identity: Option<&'a str> = None;

    for_each_unique_tag(
      value,
      trim_fws,
      || Error::InvalidDkimTag,
      || Error::InvalidDkimTag,
      |tag_name, val| {
        if is_first {
          if !tag_name.eq_ignore_ascii_case("v") || val != "1" {
            return Err(Error::InvalidDkimTag);
          }
          is_first = false;
          return Ok(());
        }

        if tag_name.eq_ignore_ascii_case("v") {
          return Err(Error::InvalidDkimTag);
        } else if tag_name.eq_ignore_ascii_case("a") {
          alg = Some(DkimAlg::from_tag(val)?);
        } else if tag_name.eq_ignore_ascii_case("c") {
          let (hc, bc) = parse_canon(val)?;
          header_canon = hc;
          body_canon = bc;
        } else if tag_name.eq_ignore_ascii_case("d") {
          if val.is_empty() {
            return Err(Error::InvalidDkimTag);
          }
          domain = Some(val);
        } else if tag_name.eq_ignore_ascii_case("s") {
          if val.is_empty() {
            return Err(Error::InvalidDkimTag);
          }
          selector = Some(val);
        } else if tag_name.eq_ignore_ascii_case("h") {
          let list: Vec<String> = val
            .split(':')
            .map(|h| strip_fws(h).to_ascii_lowercase())
            .filter(|h| !h.is_empty())
            .collect();
          if list.is_empty() || !list.iter().any(|h| h == "from") {
            return Err(Error::HeaderMissing);
          }
          header_li = Some(list);
        } else if tag_name.eq_ignore_ascii_case("bh") {
          let decoded = decode_b64_fws(val)?;
          if decoded.is_empty() {
            return Err(Error::InvalidDkimTag);
          }
          body_hash = Some(decoded);
        } else if tag_name.eq_ignore_ascii_case("b") {
          let decoded = decode_b64_fws(val)?;
          if decoded.is_empty() {
            return Err(Error::InvalidDkimTag);
          }
          sig = Some(decoded);
        } else if tag_name.eq_ignore_ascii_case("l") {
          let n = val.parse::<usize>().map_err(|_| Error::InvalidDkimTag)?;
          body_limit = Some(n);
        } else if tag_name.eq_ignore_ascii_case("t") {
          let n = val.parse::<u64>().map_err(|_| Error::InvalidDkimTag)?;
          timestamp = Some(n);
        } else if tag_name.eq_ignore_ascii_case("x") {
          let n = val.parse::<u64>().map_err(|_| Error::InvalidDkimTag)?;
          expire = Some(n);
        } else if tag_name.eq_ignore_ascii_case("i") {
          identity = Some(val);
        }
        Ok(())
      },
    )?;

    if is_first {
      return Err(Error::InvalidDkimTag);
    }

    Ok(Self {
      alg: alg.ok_or(Error::InvalidDkimTag)?,
      header_canon,
      body_canon,
      domain: domain.ok_or(Error::InvalidDkimTag)?,
      selector: selector.ok_or(Error::InvalidDkimTag)?,
      header_li: header_li.ok_or(Error::InvalidDkimTag)?,
      body_hash: body_hash.ok_or(Error::InvalidDkimTag)?,
      sig: sig.ok_or(Error::InvalidDkimTag)?,
      body_limit,
      timestamp,
      expire,
      identity,
      raw_line,
    })
  }
}

/// Parsed DKIM public key from DNS TXT record or raw key bytes.
#[derive(Debug, Clone)]
pub enum DkimPublicKey {
  Rsa { n: BigUint, e: BigUint },
  Ed25519(VerifyingKey),
}

impl DkimPublicKey {
  /// Parses a DKIM DNS TXT record (`v=DKIM1; k=rsa|ed25519; p=...`).
  pub fn parse_txt(txt: &str) -> Result<Self> {
    Ok(DkimTxtRecord::parse_txt(txt)?.pub_key)
  }

  /// Constructs a public key from raw DER (RSA SPKI) or raw 32-byte key (Ed25519).
  /// Rejects weak RSA moduli below 1024 bits.
  pub fn from_raw(alg: DkimAlg, byte_li: &[u8]) -> Result<Self> {
    match alg {
      DkimAlg::Rsa2048Sha256 => {
        let pk = PublicKey::from_public_key_der(byte_li).map_err(|_| Error::InvalidPublicKey)?;
        let n = BigUint::from_bytes_be(&pk.n_bytes());
        if n.bits() < MIN_RSA_PARSE_BITS {
          return Err(Error::WeakKey);
        }
        let e = BigUint::from_bytes_be(&pk.e_bytes());
        Ok(Self::Rsa { n, e })
      }
      DkimAlg::Ed25519Sha256 => {
        let arr: [u8; ED25519_PUB_LEN] =
          byte_li.try_into().map_err(|_| Error::InvalidEd25519Key)?;
        let vk = VerifyingKey::from_bytes(&arr).map_err(|_| Error::InvalidEd25519Key)?;
        Ok(Self::Ed25519(vk))
      }
    }
  }
}

/// Outcome of verifying a single `DKIM-Signature` header within a multi-signature message.
#[derive(Debug)]
pub struct DkimSigCheck<'a> {
  pub sig: Result<DkimSignature<'a>>,
  /// Whether the resolved DKIM DNS TXT key record had `t=y` testing mode enabled.
  pub testing: bool,
  pub result: Result<()>,
}

/// Verifies a parsed DKIM signature using explicit [`DkimTxtRecord`] policy flags
/// (`t=s` strict alignment) and [`DkimVerifyOpts`].
pub fn verify_dkim_with_opts(
  raw_msg: &[u8],
  sig: &DkimSignature<'_>,
  txt: &DkimTxtRecord,
  opts: &DkimVerifyOpts,
) -> Result<()> {
  verify_sig_constraints(sig, txt.strict_domain, opts)?;
  verify_dkim_crypto(raw_msg, sig, &txt.pub_key, opts)
}

/// Verifies a parsed DKIM signature against `raw_msg` using a pre-parsed `DkimPublicKey`.
pub fn verify_dkim_signature(
  raw_msg: &[u8],
  sig: &DkimSignature<'_>,
  pub_key: &DkimPublicKey,
) -> Result<()> {
  let opts = DkimVerifyOpts::default();
  verify_sig_constraints(sig, false, &opts)?;
  verify_dkim_crypto(raw_msg, sig, pub_key, &opts)
}

/// Verifies a parsed DKIM signature using explicit [`DkimVerifyOpts`] against `pub_key`.
pub fn verify_dkim_signature_with_opts(
  raw_msg: &[u8],
  sig: &DkimSignature<'_>,
  pub_key: &DkimPublicKey,
  opts: &DkimVerifyOpts,
) -> Result<()> {
  verify_sig_constraints(sig, false, opts)?;
  verify_dkim_crypto(raw_msg, sig, pub_key, opts)
}

/// Verifies a parsed DKIM signature using a DNS TXT record value (`v=DKIM1; ...`).
pub fn verify_dkim_txt(raw_msg: &[u8], sig: &DkimSignature<'_>, txt: &str) -> Result<()> {
  let record = DkimTxtRecord::parse_txt(txt)?;
  let opts = DkimVerifyOpts::default();
  verify_dkim_with_opts(raw_msg, sig, &record, &opts)
}

/// Verifies a parsed DKIM signature using raw public key bytes (SPKI DER for RSA, 32B for Ed25519).
pub fn verify_dkim_raw(raw_msg: &[u8], sig: &DkimSignature<'_>, key_byte_li: &[u8]) -> Result<()> {
  let pub_key = DkimPublicKey::from_raw(sig.alg, key_byte_li)?;
  verify_dkim_signature(raw_msg, sig, &pub_key)
}

/// Locates the first `DKIM-Signature` header inside `raw_msg` and verifies it against `txt`.
pub fn verify_dkim_msg(raw_msg: &[u8], txt: &str) -> Result<()> {
  let (header_li, _) = split_msg(raw_msg);
  let sig_line = header_li
    .iter()
    .find(|h| h.name.eq_ignore_ascii_case(b"dkim-signature"))
    .ok_or(Error::HeaderMissing)?;
  let sig_str = str::from_utf8(sig_line.line).map_err(|_| Error::InvalidDkimTag)?;
  let sig = DkimSignature::parse(sig_str)?;
  verify_dkim_txt(raw_msg, &sig, txt)
}

/// Iterates and verifies every `DKIM-Signature` header inside `raw_msg` using caller-supplied
/// DNS TXT resolution `(domain, selector) -> Result<String>`, rather than stopping at the first.
pub fn verify_dkim_all<'a>(
  raw_msg: &'a [u8],
  opts: &DkimVerifyOpts,
  mut resolve_txt: impl FnMut(&str, &str) -> Result<String>,
) -> Vec<DkimSigCheck<'a>> {
  let (header_li, body) = split_msg(raw_msg);
  let mut bucket_map: Option<HashMap<Vec<u8>, Vec<&[u8]>>> = None;
  let mut outcomes = Vec::new();
  for hdr in &header_li {
    if !hdr.name.eq_ignore_ascii_case(b"dkim-signature") {
      continue;
    }
    let Ok(sig_str) = str::from_utf8(hdr.line) else {
      outcomes.push(DkimSigCheck {
        sig: Err(Error::InvalidDkimTag),
        testing: false,
        result: Err(Error::InvalidDkimTag),
      });
      continue;
    };
    let parsed = match DkimSignature::parse(sig_str) {
      Ok(s) => s,
      Err(err) => {
        outcomes.push(DkimSigCheck {
          sig: Err(err.clone()),
          testing: false,
          result: Err(err),
        });
        continue;
      }
    };
    let buckets = bucket_map.get_or_insert_with(|| build_header_buckets(&header_li, false));
    let mut testing = false;
    let res = resolve_txt(parsed.domain, parsed.selector)
      .and_then(|txt| DkimTxtRecord::parse_txt(&txt))
      .and_then(|rec| {
        testing = rec.testing;
        verify_sig_constraints(&parsed, rec.strict_domain, opts)?;
        verify_dkim_parsed(buckets, body, &parsed, &rec.pub_key, opts)
      });
    outcomes.push(DkimSigCheck {
      sig: Ok(parsed),
      testing,
      result: res,
    });
  }
  outcomes
}

fn verify_sig_constraints(
  sig: &DkimSignature<'_>,
  strict_domain: bool,
  opts: &DkimVerifyOpts,
) -> Result<()> {
  if let (Some(t), Some(x)) = (sig.timestamp, sig.expire)
    && x <= t
  {
    return Err(Error::SignatureExpired);
  }
  if let Some(now) = opts.now_unix_sec {
    if let Some(x) = sig.expire
      && now > x
    {
      return Err(Error::SignatureExpired);
    }
    if let Some(t) = sig.timestamp
      && t > now.saturating_add(opts.max_clock_skew_sec)
    {
      return Err(Error::SignatureExpired);
    }
  }
  if let Some(identity) = sig.identity {
    let (_, idomain) = identity.rsplit_once('@').ok_or(Error::IdentityMismatch)?;
    let idom = idomain.trim_end_matches('.');
    let ddom = sig.domain.trim_end_matches('.');
    if idom.is_empty() || ddom.is_empty() {
      return Err(Error::IdentityMismatch);
    }
    let aligned = if strict_domain {
      idom.eq_ignore_ascii_case(ddom)
    } else {
      match_domain_suffix_ascii_ci(idom, ddom).is_some()
    };
    if !aligned {
      return Err(Error::IdentityMismatch);
    }
  }
  Ok(())
}

fn verify_dkim_crypto(
  raw_msg: &[u8],
  sig: &DkimSignature<'_>,
  pub_key: &DkimPublicKey,
  opts: &DkimVerifyOpts,
) -> Result<()> {
  let (msg_header_li, body) = split_msg(raw_msg);
  let bucket_map = build_header_buckets(&msg_header_li, false);
  verify_dkim_parsed(&bucket_map, body, sig, pub_key, opts)
}

fn verify_dkim_parsed(
  bucket_map: &HashMap<Vec<u8>, Vec<&[u8]>>,
  body: &[u8],
  sig: &DkimSignature<'_>,
  pub_key: &DkimPublicKey,
  opts: &DkimVerifyOpts,
) -> Result<()> {
  let computed_bh = hash_body_checked(
    body,
    sig.body_canon,
    sig.body_limit,
    opts.reject_body_truncation,
  )?;
  if !ct_eq(&computed_bh, &sig.body_hash) {
    return Err(Error::BodyHashMismatch);
  }

  let mut consumed: HashMap<&[u8], usize> = HashMap::new();
  let mut hasher = Sha256::new();
  let mut scratch = Vec::with_capacity(256);
  for name in &sig.header_li {
    if let Some(line_li) = bucket_map.get(name.as_bytes()) {
      let used = consumed
        .entry(name.as_bytes())
        .and_modify(|c| *c += 1)
        .or_insert(0);
      if let Some(idx) = line_li.len().checked_sub(1 + *used) {
        feed_header(
          &mut hasher,
          line_li[idx],
          sig.header_canon,
          &mut scratch,
          true,
        );
      }
    }
  }

  let stripped_sig_line = strip_b_tag_value(sig.raw_line)?;
  feed_header(
    &mut hasher,
    stripped_sig_line.as_bytes(),
    sig.header_canon,
    &mut scratch,
    false,
  );
  let digest: [u8; 32] = hasher.finalize().into();

  verify_digest_with_key(sig.alg, pub_key, &digest, &sig.sig, opts.min_rsa_bits)
}

/// Verifies a 32-byte SHA-256 signature digest against `pub_key` while enforcing `min_rsa_bits`.
pub(crate) fn verify_digest_with_key(
  alg: DkimAlg,
  pub_key: &DkimPublicKey,
  digest: &[u8; 32],
  sig: &[u8],
  min_rsa_bits: usize,
) -> Result<()> {
  match (alg, pub_key) {
    (DkimAlg::Rsa2048Sha256, DkimPublicKey::Rsa { n, e }) => {
      if n.bits() < min_rsa_bits.max(MIN_RSA_PARSE_BITS) {
        return Err(Error::WeakKey);
      }
      rsa_pkcs1v15_sha256_verify(n, e, digest, sig)
    }
    (DkimAlg::Ed25519Sha256, DkimPublicKey::Ed25519(vk)) => {
      let arr: [u8; ED25519_SIG_LEN] = sig.try_into().map_err(|_| Error::InvalidSignature)?;
      let ed_sig = EdSignature::from_bytes(&arr);
      vk.verify_strict(digest, &ed_sig)
        .map_err(|_| Error::SignatureMismatch)
    }
    _ => Err(Error::UnsupportedAlg),
  }
}

fn split_sig_header(input: &str) -> Option<&str> {
  if let Some((name, val)) = input.split_once(':')
    && name.trim().eq_ignore_ascii_case("dkim-signature")
  {
    return Some(val);
  }
  None
}

fn parse_canon(val: &str) -> Result<(DkimCanon, DkimCanon)> {
  match val.split_once('/') {
    Some((hc, bc)) => Ok((
      DkimCanon::from_tag(trim_fws(hc))?,
      DkimCanon::from_tag(trim_fws(bc))?,
    )),
    None => Ok((DkimCanon::from_tag(val)?, DkimCanon::Simple)),
  }
}
