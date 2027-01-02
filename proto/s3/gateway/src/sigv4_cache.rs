//! Per-core `!Send` SigV4 signing-key cache and streaming canonical-request verifier.

use core::{cell::RefCell, cmp::Ordering};

use aws_sigv4::{
  CanonicalInput, Error, HeaderLookup, MAX_SIGNED_HEADERS_BYTES, MAX_SIGNED_HEADERS_COUNT,
  ParsedSigV4, Result, UNSIGNED_PAYLOAD, canonical_query_string, canonical_uri, ct_eq,
  derive_signing_key, hmac_sha256, parse_amz_date, parse_sha256_hex,
};
use byte_hex::encode_hex_32;
use sha2::{Digest, Sha256};
use wsieve::WSieve;

/// Default bounded capacity of the per-core `!Send` SigV4 signing-key cache.
pub const SIGNING_KEY_CACHE_CAP: usize = 256;

const SIGNING_KEY_CACHE_DOMAIN: &[u8] = b"anydb-s3-sigv4-k-signing-cache-v1";

#[derive(Clone, PartialEq, Eq, Hash)]
struct SigningKeyCacheKey {
  secret_digest: [u8; 32],
  date: [u8; 8],
  region: Box<str>,
  service: Box<str>,
}

/// Bounded per-core `!Send` SIEVE cache mapping `(secret_digest, yyyymmdd, region, service)`
/// to derived 32-byte SigV4 `kSigning` keys, eliminating 4 HMAC-SHA256 rounds per hit.
pub struct SigningKeyCache {
  entries: WSieve<SigningKeyCacheKey, [u8; 32]>,
  hits: u64,
  misses: u64,
}

impl SigningKeyCache {
  /// Creates a bounded signing-key cache with at most `cap` entries (`cap >= 1`).
  #[must_use]
  pub fn new(cap: usize) -> Self {
    Self {
      entries: WSieve::with_capacity_clamped(cap),
      hits: 0,
      misses: 0,
    }
  }

  /// Returns `(hits, misses)` observed by this cache instance.
  #[must_use]
  pub const fn stats(&self) -> (u64, u64) {
    (self.hits, self.misses)
  }

  /// Returns the cached `kSigning` key or derives and caches it on miss.
  ///
  /// Retains only an HMAC digest of `secret` in the cache key so invalid secrets never false-hit
  /// and raw secret bytes are never stored in the cache arena.
  pub fn get_or_derive(
    &mut self,
    secret: &[u8],
    date: &str,
    region: &str,
    service: &str,
  ) -> [u8; 32] {
    let Ok(date_bytes) = <[u8; 8]>::try_from(date.as_bytes()) else {
      self.misses = self.misses.saturating_add(1);
      return derive_signing_key(secret, date, region, service);
    };
    let secret_digest = hmac_sha256(SIGNING_KEY_CACHE_DOMAIN, secret);
    let key = SigningKeyCacheKey {
      secret_digest,
      date: date_bytes,
      region: Box::from(region),
      service: Box::from(service),
    };
    if let Some(&k_signing) = self.entries.get(&key) {
      self.hits = self.hits.saturating_add(1);
      return k_signing;
    }
    self.misses = self.misses.saturating_add(1);
    let k_signing = derive_signing_key(secret, date, region, service);
    // reason: WSieve insertion only fails when max_weight is zero, which is prevented in SigningKeyCache::new.
    let _ = self
      .entries
      .insert_on_evict(key, k_signing, 1, |_, _, _| {});
    k_signing
  }
}

thread_local! {
  static LOCAL_SIGNING_KEY_CACHE: RefCell<SigningKeyCache> =
    RefCell::new(SigningKeyCache::new(SIGNING_KEY_CACHE_CAP));
}

/// Looks up or derives the SigV4 `kSigning` key from the current core's `!Send` cache.
#[must_use]
pub fn cached_signing_key(secret: &[u8], date: &str, region: &str, service: &str) -> [u8; 32] {
  LOCAL_SIGNING_KEY_CACHE.with(|cell| {
    cell
      .borrow_mut()
      .get_or_derive(secret, date, region, service)
  })
}

#[inline]
const fn is_unreserved(b: u8) -> bool {
  b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~')
}

#[inline]
const fn is_uri_safe_or_slash(b: u8) -> bool {
  is_unreserved(b) || b == b'/'
}

#[inline]
fn cmp_ascii_lower(a: &str, b: &str) -> Ordering {
  for (x, y) in a.bytes().zip(b.bytes()) {
    let ord = x.to_ascii_lowercase().cmp(&y.to_ascii_lowercase());
    if ord != Ordering::Equal {
      return ord;
    }
  }
  a.len().cmp(&b.len())
}

#[inline]
fn feed_ascii_lower(hasher: &mut Sha256, raw: &str) {
  let bytes = raw.as_bytes();
  let mut buf = [0_u8; 128];
  let mut off = 0_usize;
  while off < bytes.len() {
    let take = (bytes.len() - off).min(buf.len());
    for (dst, &src) in buf[..take].iter_mut().zip(&bytes[off..off + take]) {
      *dst = src.to_ascii_lowercase();
    }
    hasher.update(&buf[..take]);
    off += take;
  }
}

#[inline]
fn feed_collapsed_ows(hasher: &mut Sha256, raw: &str) {
  let trimmed = raw.trim().as_bytes();
  let mut prev_space = false;
  let mut seg_start = 0_usize;
  for (idx, &b) in trimmed.iter().enumerate() {
    if b == b' ' || b == b'\t' {
      if idx > seg_start {
        hasher.update(&trimmed[seg_start..idx]);
      }
      if !prev_space {
        hasher.update(b" ");
        prev_space = true;
      }
      seg_start = idx + 1;
    } else {
      prev_space = false;
    }
  }
  if seg_start < trimmed.len() {
    hasher.update(&trimmed[seg_start..]);
  }
}

fn stream_canonical_uri(hasher: &mut Sha256, raw_path: &str) -> Result<()> {
  if raw_path.is_empty() || raw_path == "/" {
    hasher.update(b"/");
    return Ok(());
  }
  if raw_path.starts_with('/') && raw_path.bytes().all(is_uri_safe_or_slash) {
    hasher.update(raw_path.as_bytes());
    return Ok(());
  }
  let canon = canonical_uri(raw_path)?;
  hasher.update(canon.as_bytes());
  Ok(())
}

fn stream_canonical_query(
  hasher: &mut Sha256,
  raw_pairs: &[(String, String)],
  exclude_signature: bool,
) -> Result<()> {
  if raw_pairs.is_empty() {
    return Ok(());
  }
  if let [(k_raw, v_raw)] = raw_pairs {
    if exclude_signature && k_raw == "X-Amz-Signature" {
      return Ok(());
    }
    if k_raw.bytes().all(is_unreserved) && v_raw.bytes().all(is_unreserved) {
      hasher.update(k_raw.as_bytes());
      hasher.update(b"=");
      hasher.update(v_raw.as_bytes());
      return Ok(());
    }
  }
  let canon = canonical_query_string(raw_pairs, exclude_signature)?;
  hasher.update(canon.as_bytes());
  Ok(())
}

fn stream_canonical_headers<H: HeaderLookup + ?Sized>(
  hasher: &mut Sha256,
  headers: &H,
  signed_headers: &str,
  presigned: bool,
  payload_sha256: &str,
) -> Result<()> {
  if signed_headers.is_empty() {
    return Err(Error::MalformedAuth("empty SignedHeaders"));
  }
  if signed_headers.len() > MAX_SIGNED_HEADERS_BYTES {
    return Err(Error::MalformedAuth("SignedHeaders exceeds maximum length"));
  }

  let mut signed_names: Vec<&str> = Vec::with_capacity(12);
  let mut has_host = false;
  let mut has_amz_date = false;
  let mut has_security_token = false;
  let mut has_content_sha256 = false;

  for name in signed_headers.split(';') {
    if name.is_empty() {
      return Err(Error::MalformedAuth("empty entry in SignedHeaders"));
    }
    if signed_names.len() >= MAX_SIGNED_HEADERS_COUNT {
      return Err(Error::MalformedAuth("SignedHeaders exceeds maximum count"));
    }
    if let Some(prev) = signed_names.last()
      && cmp_ascii_lower(name, prev) != Ordering::Greater
    {
      return Err(Error::MalformedAuth(
        "SignedHeaders must be strictly ascending without duplicates",
      ));
    }
    if name.eq_ignore_ascii_case("host") {
      has_host = true;
    } else if name.eq_ignore_ascii_case("x-amz-date") {
      has_amz_date = true;
    } else if name.eq_ignore_ascii_case("x-amz-security-token") {
      has_security_token = true;
    } else if name.eq_ignore_ascii_case("x-amz-content-sha256") {
      has_content_sha256 = true;
    }
    signed_names.push(name);
  }

  if !has_host {
    return Err(Error::MalformedAuth(
      "host must be included in SignedHeaders",
    ));
  }
  if !presigned && !has_amz_date {
    return Err(Error::MalformedAuth(
      "x-amz-date must be included in SignedHeaders",
    ));
  }
  if headers.header("x-amz-security-token").is_some() && !has_security_token {
    return Err(Error::MalformedAuth(
      "x-amz-security-token must be included in SignedHeaders",
    ));
  }
  if let Some(hdr_sha) = headers.header("x-amz-content-sha256") {
    if !presigned || !payload_sha256.eq_ignore_ascii_case(UNSIGNED_PAYLOAD) {
      if !has_content_sha256 {
        return Err(Error::MalformedAuth(
          "x-amz-content-sha256 must be included in SignedHeaders",
        ));
      }
      if !hdr_sha.trim().eq_ignore_ascii_case(payload_sha256) {
        return Err(Error::ContentSha256Mismatch);
      }
    } else if !hdr_sha.trim().eq_ignore_ascii_case(UNSIGNED_PAYLOAD) {
      return Err(Error::ContentSha256Mismatch);
    }
  }

  let mut all_hdrs: Vec<(&str, &str)> = Vec::with_capacity(16);
  headers.collect_headers(&mut all_hdrs);
  all_hdrs.sort_by(|a, b| cmp_ascii_lower(a.0, b.0));

  let mut cursor = 0_usize;
  for sname in &signed_names {
    while cursor < all_hdrs.len() && cmp_ascii_lower(all_hdrs[cursor].0, sname) == Ordering::Less {
      cursor += 1;
    }
    if cursor >= all_hdrs.len() || cmp_ascii_lower(all_hdrs[cursor].0, sname) != Ordering::Equal {
      return Err(Error::SignatureDoesNotMatch("missing signed header"));
    }
    feed_ascii_lower(hasher, sname);
    hasher.update(b":");
    let mut first = true;
    while cursor < all_hdrs.len() && cmp_ascii_lower(all_hdrs[cursor].0, sname) == Ordering::Equal {
      if !first {
        hasher.update(b",");
      }
      feed_collapsed_ows(hasher, all_hdrs[cursor].1);
      first = false;
      cursor += 1;
    }
    hasher.update(b"\n");
  }

  hasher.update(b"\n");
  feed_ascii_lower(hasher, signed_headers);
  Ok(())
}

/// Verifies a parsed SigV4 request using streaming canonicalization and `cache`,
/// returning `(seed_signature, k_signing)`.
pub fn verify_request_with_cache<H: HeaderLookup + ?Sized>(
  parsed: &ParsedSigV4<'_>,
  req: &CanonicalInput<'_, H>,
  secret: &[u8],
  now_sec: i64,
  max_skew_sec: Option<u64>,
  cache: &mut SigningKeyCache,
) -> Result<([u8; 32], [u8; 32])> {
  let req_sec = parse_amz_date(parsed.amz_date())?;
  if parsed.presigned() {
    if let Some(skew) = max_skew_sec
      && req_sec > now_sec.saturating_add_unsigned(skew)
    {
      return Err(Error::RequestTimeTooSkewed(
        "presigned request timestamp is too far in the future",
      ));
    }
    if now_sec > req_sec.saturating_add_unsigned(parsed.expires_sec()) {
      return Err(Error::Expired);
    }
  } else if let Some(skew) = max_skew_sec
    && now_sec.abs_diff(req_sec) > skew
  {
    return Err(Error::RequestTimeTooSkewed(
      "request timestamp outside allowed clock skew",
    ));
  }

  let mut req_hasher = Sha256::new();
  req_hasher.update(req.method.as_bytes());
  req_hasher.update(b"\n");
  stream_canonical_uri(&mut req_hasher, req.raw_path)?;
  req_hasher.update(b"\n");
  stream_canonical_query(&mut req_hasher, req.query_pairs, parsed.presigned())?;
  req_hasher.update(b"\n");
  stream_canonical_headers(
    &mut req_hasher,
    req.headers,
    parsed.signed_headers(),
    parsed.presigned(),
    req.payload_sha256,
  )?;
  req_hasher.update(b"\n");
  req_hasher.update(req.payload_sha256.as_bytes());

  let req_digest: [u8; 32] = req_hasher.finalize().into();
  let req_hash_hex = encode_hex_32(&req_digest);

  let k_signing = cache.get_or_derive(secret, parsed.date(), parsed.region(), parsed.service());

  // Stack-format StringToSign for standard region/service lengths to avoid heap allocation.
  const STS_PREFIX: &[u8] = b"AWS4-HMAC-SHA256\n";
  const SCOPE_SUFFIX: &[u8] = b"/aws4_request\n";
  let sts_len = STS_PREFIX.len()
    + parsed.amz_date().len()
    + 1
    + parsed.date().len()
    + 1
    + parsed.region().len()
    + 1
    + parsed.service().len()
    + SCOPE_SUFFIX.len()
    + req_hash_hex.len();

  let expected_sig = if sts_len <= 256 {
    let mut buf = [0_u8; 256];
    let mut off = 0_usize;
    let mut push = |s: &[u8]| {
      buf[off..off + s.len()].copy_from_slice(s);
      off += s.len();
    };
    push(STS_PREFIX);
    push(parsed.amz_date().as_bytes());
    push(b"\n");
    push(parsed.date().as_bytes());
    push(b"/");
    push(parsed.region().as_bytes());
    push(b"/");
    push(parsed.service().as_bytes());
    push(SCOPE_SUFFIX);
    push(&req_hash_hex);
    hmac_sha256(&k_signing, &buf[..off])
  } else {
    let mut sts = Vec::with_capacity(sts_len);
    sts.extend_from_slice(STS_PREFIX);
    sts.extend_from_slice(parsed.amz_date().as_bytes());
    sts.push(b'\n');
    sts.extend_from_slice(parsed.date().as_bytes());
    sts.push(b'/');
    sts.extend_from_slice(parsed.region().as_bytes());
    sts.push(b'/');
    sts.extend_from_slice(parsed.service().as_bytes());
    sts.extend_from_slice(SCOPE_SUFFIX);
    sts.extend_from_slice(&req_hash_hex);
    hmac_sha256(&k_signing, &sts)
  };

  let Some(provided_sig) = parse_sha256_hex(parsed.signature()) else {
    return Err(Error::SignatureDoesNotMatch("SigV4 signature mismatch"));
  };
  if !ct_eq(&expected_sig, &provided_sig) {
    return Err(Error::SignatureDoesNotMatch("SigV4 signature mismatch"));
  }
  Ok((expected_sig, k_signing))
}

/// Verifies a parsed SigV4 request using the current core's `!Send` signing-key cache.
pub(crate) fn verify_request_cached<H: HeaderLookup + ?Sized>(
  parsed: &ParsedSigV4<'_>,
  req: &CanonicalInput<'_, H>,
  secret: &[u8],
  now_sec: i64,
  max_skew_sec: Option<u64>,
) -> Result<([u8; 32], [u8; 32])> {
  LOCAL_SIGNING_KEY_CACHE.with(|cell| {
    verify_request_with_cache(
      parsed,
      req,
      secret,
      now_sec,
      max_skew_sec,
      &mut cell.borrow_mut(),
    )
  })
}
