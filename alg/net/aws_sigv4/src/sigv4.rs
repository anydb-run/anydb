use core::cmp::Ordering;
use std::borrow::Cow;

use crate::{
  Error, Result,
  crypto::{ct_eq, derive_signing_key, hmac_sha256, parse_sha256_hex, sha256_hex},
  date::parse_amz_date,
  uri::{canonical_query_string, canonical_uri, percent_decode, push_collapsed_ows},
};

/// Maximum allowed presigned URL lifetime (7 days in seconds).
pub const MAX_PRESIGN_EXPIRES_SEC: u64 = 604_800;
/// Maximum allowed number of headers listed in `SignedHeaders`.
pub const MAX_SIGNED_HEADERS_COUNT: usize = 128;
/// Maximum allowed byte length of the `SignedHeaders` parameter.
pub const MAX_SIGNED_HEADERS_BYTES: usize = 8 * 1024;
/// `x-amz-content-sha256` marker for unsigned payloads.
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// `x-amz-content-sha256` marker for signed `aws-chunked` uploads.
pub const STREAMING_SIGNED: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
/// `x-amz-content-sha256` marker for signed `aws-chunked` uploads with signed trailers.
pub const STREAMING_SIGNED_TRAILER: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";
/// `x-amz-content-sha256` marker for unsigned `aws-chunked` uploads with checksum trailers.
pub const STREAMING_UNSIGNED_TRAILER: &str = "STREAMING-UNSIGNED-PAYLOAD-TRAILER";

/// Case-insensitive HTTP header lookup abstraction used during SigV4 parsing and canonicalization.
pub trait HeaderLookup {
  /// Returns the first header value whose name matches `lower_name` (ASCII case-insensitive).
  fn header(&self, lower_name: &str) -> Option<&str>;

  /// Appends all `(name, value)` header pairs in wire order into `out`.
  fn collect_headers<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>);
}

impl<T: HeaderLookup + ?Sized> HeaderLookup for &T {
  fn header(&self, lower_name: &str) -> Option<&str> {
    (*self).header(lower_name)
  }

  fn collect_headers<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
    (*self).collect_headers(out);
  }
}

impl HeaderLookup for [(&str, &str)] {
  fn header(&self, lower_name: &str) -> Option<&str> {
    self
      .iter()
      .find(|(k, _)| k.trim().eq_ignore_ascii_case(lower_name))
      .map(|(_, v)| *v)
  }

  fn collect_headers<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
    out.extend(self.iter().map(|&(k, v)| (k.trim(), v)));
  }
}

impl HeaderLookup for [(String, String)] {
  fn header(&self, lower_name: &str) -> Option<&str> {
    self
      .iter()
      .find(|(k, _)| k.trim().eq_ignore_ascii_case(lower_name))
      .map(|(_, v)| v.as_str())
  }

  fn collect_headers<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
    out.extend(self.iter().map(|(k, v)| (k.trim(), v.as_str())));
  }
}

impl HeaderLookup for Vec<(&str, &str)> {
  fn header(&self, lower_name: &str) -> Option<&str> {
    self.as_slice().header(lower_name)
  }

  fn collect_headers<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
    self.as_slice().collect_headers(out);
  }
}

impl HeaderLookup for Vec<(String, String)> {
  fn header(&self, lower_name: &str) -> Option<&str> {
    self.as_slice().header(lower_name)
  }

  fn collect_headers<'a>(&'a self, out: &mut Vec<(&'a str, &'a str)>) {
    self.as_slice().collect_headers(out);
  }
}

/// Parsed SigV4 authentication parameters extracted from HTTP headers or presigned query parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSigV4<'a> {
  access_key: Cow<'a, str>,
  date: Cow<'a, str>,
  region: Cow<'a, str>,
  service: Cow<'a, str>,
  amz_date: Cow<'a, str>,
  req_sec: i64,
  signed_headers: Cow<'a, str>,
  signature: Cow<'a, str>,
  presigned: bool,
  expires_sec: u64,
  security_token: Option<Cow<'a, str>>,
  content_sha256: Option<String>,
}

impl<'a> ParsedSigV4<'a> {
  /// Access key identifier from `Credential`.
  #[must_use]
  pub fn access_key(&self) -> &str {
    &self.access_key
  }

  /// Credential date (`YYYYMMDD`).
  #[must_use]
  pub fn date(&self) -> &str {
    &self.date
  }

  /// Signing region (for example `us-east-1`).
  #[must_use]
  pub fn region(&self) -> &str {
    &self.region
  }

  /// Signing service name (for example `s3`, `kms`, `sts`).
  #[must_use]
  pub fn service(&self) -> &str {
    &self.service
  }

  /// Full SigV4 timestamp (`YYYYMMDDTHHMMSSZ`).
  #[must_use]
  pub fn amz_date(&self) -> &str {
    &self.amz_date
  }

  /// Semicolon-delimited signed headers string.
  #[must_use]
  pub fn signed_headers(&self) -> &str {
    &self.signed_headers
  }

  /// Hexadecimal signature string supplied by the client.
  #[must_use]
  pub fn signature(&self) -> &str {
    &self.signature
  }

  /// Whether the request uses presigned URL query parameters.
  #[must_use]
  pub const fn presigned(&self) -> bool {
    self.presigned
  }

  /// Presigned URL expiration window in seconds (`0` for header-signed requests).
  #[must_use]
  pub const fn expires_sec(&self) -> u64 {
    self.expires_sec
  }

  /// Optional temporary session token (`X-Amz-Security-Token`).
  #[must_use]
  pub fn security_token(&self) -> Option<&str> {
    self.security_token.as_deref()
  }

  /// Optional `x-amz-content-sha256` header value, if sent by the client.
  #[must_use]
  pub fn content_sha256(&self) -> Option<&str> {
    self.content_sha256.as_deref()
  }

  /// Returns `<date>/<region>/<service>/aws4_request`.
  #[must_use]
  pub fn credential_scope(&self) -> String {
    format!(
      "{}/{}/{}/aws4_request",
      self.date, self.region, self.service
    )
  }
}

/// Canonical request inputs passed to [`verify_request`].
pub struct CanonicalInput<'a, H: HeaderLookup + ?Sized = dyn HeaderLookup> {
  /// HTTP method (`GET`, `PUT`, `POST`, `DELETE`, `HEAD`).
  pub method: &'a str,
  /// Raw HTTP request path (without query string).
  pub raw_path: &'a str,
  /// Raw wire query `(key, value)` pairs.
  pub query_pairs: &'a [(String, String)],
  /// HTTP request headers.
  pub headers: &'a H,
  /// Canonical payload hash (64-char hex digest, `UNSIGNED-PAYLOAD`, or `STREAMING-*`).
  pub payload_sha256: &'a str,
}

impl<'a, H: HeaderLookup + ?Sized> Clone for CanonicalInput<'a, H> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<'a, H: HeaderLookup + ?Sized> Copy for CanonicalInput<'a, H> {}

fn decode_query_cow<'a>(raw: &'a str) -> Result<Cow<'a, str>> {
  if !raw.as_bytes().contains(&b'%') {
    return Ok(Cow::Borrowed(raw));
  }
  Ok(Cow::Owned(percent_decode(raw)?))
}

fn cow_slice<'a>(src: &Cow<'a, str>, start: usize, end: usize) -> Cow<'a, str> {
  match src {
    Cow::Borrowed(s) => Cow::Borrowed(&s[start..end]),
    Cow::Owned(s) => Cow::Owned(s[start..end].to_owned()),
  }
}

struct CredentialScope<'a> {
  access_key: Cow<'a, str>,
  date: Cow<'a, str>,
  region: Cow<'a, str>,
  service: Cow<'a, str>,
}

fn split_credential_scope<'a>(cred: &Cow<'a, str>) -> Result<CredentialScope<'a>> {
  let raw = cred.as_ref();
  let mut parts = [0_usize; 5];
  let mut idx = 0_usize;
  for (off, b) in raw.bytes().enumerate() {
    if b == b'/' {
      if idx >= 4 {
        return Err(Error::MalformedAuth("invalid SigV4 Credential scope"));
      }
      parts[idx] = off;
      idx += 1;
    }
  }
  if idx != 4 {
    return Err(Error::MalformedAuth("invalid SigV4 Credential scope"));
  }
  let s0 = parts[0];
  let s1 = parts[1];
  let s2 = parts[2];
  let s3 = parts[3];
  let access_key = &raw[..s0];
  let date = &raw[s0 + 1..s1];
  let region = &raw[s1 + 1..s2];
  let service = &raw[s2 + 1..s3];
  let terminal = &raw[s3 + 1..];
  if terminal != "aws4_request"
    || access_key.is_empty()
    || date.len() != 8
    || !date.bytes().all(|b| b.is_ascii_digit())
    || region.is_empty()
    || service.is_empty()
  {
    return Err(Error::MalformedAuth("invalid SigV4 Credential scope"));
  }
  Ok(CredentialScope {
    access_key: cow_slice(cred, 0, s0),
    date: cow_slice(cred, s0 + 1, s1),
    region: cow_slice(cred, s1 + 1, s2),
    service: cow_slice(cred, s2 + 1, s3),
  })
}

fn parse_expires_sec(raw: &str) -> Result<u64> {
  if raw.is_empty() || raw.starts_with('0') || !raw.bytes().all(|b| b.is_ascii_digit()) {
    return Err(Error::MalformedAuth("invalid X-Amz-Expires"));
  }
  let expires_sec = raw
    .parse::<u64>()
    .map_err(|_| Error::MalformedAuth("invalid X-Amz-Expires"))?;
  if expires_sec == 0 || expires_sec > MAX_PRESIGN_EXPIRES_SEC {
    return Err(Error::MalformedAuth("X-Amz-Expires out of range"));
  }
  Ok(expires_sec)
}

fn parse_auth_header(auth_header: &str) -> Result<(&str, &str, &str)> {
  let Some(after_scheme) = auth_header.strip_prefix("AWS4-HMAC-SHA256") else {
    return Err(Error::MalformedAuth("unsupported Authorization scheme"));
  };
  if !after_scheme.is_empty() && !after_scheme.starts_with([' ', '\t']) {
    return Err(Error::MalformedAuth("unsupported Authorization scheme"));
  }
  let rest = after_scheme.trim();
  if rest.is_empty() {
    return Err(Error::MalformedAuth(
      "missing Credential, SignedHeaders, or Signature",
    ));
  }
  let mut credential = None;
  let mut signed_headers = None;
  let mut signature = None;
  for part in rest.split(',') {
    let part = part.trim();
    if part.is_empty() {
      return Err(Error::MalformedAuth(
        "empty segment in Authorization header",
      ));
    }
    if let Some(val) = part.strip_prefix("Credential=") {
      if credential.is_some() {
        return Err(Error::MalformedAuth("duplicate Credential parameter"));
      }
      credential = Some(val.trim());
    } else if let Some(val) = part.strip_prefix("SignedHeaders=") {
      if signed_headers.is_some() {
        return Err(Error::MalformedAuth("duplicate SignedHeaders parameter"));
      }
      signed_headers = Some(val.trim());
    } else if let Some(val) = part.strip_prefix("Signature=") {
      if signature.is_some() {
        return Err(Error::MalformedAuth("duplicate Signature parameter"));
      }
      signature = Some(val.trim());
    } else {
      return Err(Error::MalformedAuth(
        "unknown parameter in Authorization header",
      ));
    }
  }
  match (credential, signed_headers, signature) {
    (Some(c), Some(s), Some(sig)) => Ok((c, s, sig)),
    _ => Err(Error::MalformedAuth(
      "missing Credential, SignedHeaders, or Signature",
    )),
  }
}

fn cmp_ascii_lower(a: &str, b: &str) -> Ordering {
  for (x, y) in a.bytes().zip(b.bytes()) {
    let ord = x.to_ascii_lowercase().cmp(&y.to_ascii_lowercase());
    if ord != Ordering::Equal {
      return ord;
    }
  }
  a.len().cmp(&b.len())
}

fn canonical_headers<H: HeaderLookup + ?Sized>(
  headers: &H,
  signed_headers: &str,
  presigned: bool,
  payload_sha256: &str,
) -> Result<(String, String)> {
  if signed_headers.is_empty() {
    return Err(Error::MalformedAuth("empty SignedHeaders"));
  }
  if signed_headers.len() > MAX_SIGNED_HEADERS_BYTES {
    return Err(Error::MalformedAuth("SignedHeaders exceeds maximum length"));
  }

  let mut signed_names: Vec<&str> = Vec::new();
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

  let mut all_hdrs: Vec<(&str, &str)> = Vec::new();
  headers.collect_headers(&mut all_hdrs);
  all_hdrs.sort_by(|a, b| cmp_ascii_lower(a.0, b.0));

  let mut canonical_hdrs = String::with_capacity(signed_headers.len() * 2);
  let mut cursor = 0_usize;
  for sname in &signed_names {
    while cursor < all_hdrs.len() && cmp_ascii_lower(all_hdrs[cursor].0, sname) == Ordering::Less {
      cursor += 1;
    }
    if cursor >= all_hdrs.len() || cmp_ascii_lower(all_hdrs[cursor].0, sname) != Ordering::Equal {
      return Err(Error::SignatureDoesNotMatch("missing signed header"));
    }
    for b in sname.bytes() {
      canonical_hdrs.push(b.to_ascii_lowercase() as char);
    }
    canonical_hdrs.push(':');
    let mut first = true;
    while cursor < all_hdrs.len() && cmp_ascii_lower(all_hdrs[cursor].0, sname) == Ordering::Equal {
      if !first {
        canonical_hdrs.push(',');
      }
      push_collapsed_ows(&mut canonical_hdrs, all_hdrs[cursor].1);
      first = false;
      cursor += 1;
    }
    canonical_hdrs.push('\n');
  }

  let signed_hdr_list = if signed_headers.bytes().any(|b| b.is_ascii_uppercase()) {
    signed_headers.to_ascii_lowercase()
  } else {
    signed_headers.to_owned()
  };
  Ok((canonical_hdrs, signed_hdr_list))
}

pub(crate) fn compute_signature_bytes(
  secret: &[u8],
  date: &str,
  region: &str,
  service: &str,
  amz_date: &str,
  canonical_req: &str,
) -> [u8; 32] {
  let scope = format!("{date}/{region}/{service}/aws4_request");
  let req_hash = sha256_hex(canonical_req.as_bytes());
  let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{req_hash}");
  let k_signing = derive_signing_key(secret, date, region, service);
  hmac_sha256(&k_signing, string_to_sign.as_bytes())
}

/// Parses AWS SigV4 credentials from presigned query parameters or `Authorization` header.
pub fn parse_request<'a>(
  query_pairs: &'a [(String, String)],
  headers: &impl HeaderLookup,
) -> Result<ParsedSigV4<'a>> {
  let mut algo: Option<Cow<'a, str>> = None;
  let mut cred: Option<Cow<'a, str>> = None;
  let mut amz_date: Option<Cow<'a, str>> = None;
  let mut expires_raw: Option<Cow<'a, str>> = None;
  let mut signed_headers: Option<Cow<'a, str>> = None;
  let mut signature: Option<Cow<'a, str>> = None;
  let mut q_token: Option<Cow<'a, str>> = None;

  for (k_raw, v_raw) in query_pairs {
    let k = decode_query_cow(k_raw)?;
    match k.as_ref() {
      "X-Amz-Algorithm" => {
        if algo.is_some() {
          return Err(Error::MalformedAuth("duplicate X-Amz-Algorithm"));
        }
        algo = Some(decode_query_cow(v_raw)?);
      }
      "X-Amz-Credential" => {
        if cred.is_some() {
          return Err(Error::MalformedAuth("duplicate X-Amz-Credential"));
        }
        cred = Some(decode_query_cow(v_raw)?);
      }
      "X-Amz-Date" => {
        if amz_date.is_some() {
          return Err(Error::MalformedAuth("duplicate X-Amz-Date"));
        }
        amz_date = Some(decode_query_cow(v_raw)?);
      }
      "X-Amz-Expires" => {
        if expires_raw.is_some() {
          return Err(Error::MalformedAuth("duplicate X-Amz-Expires"));
        }
        expires_raw = Some(decode_query_cow(v_raw)?);
      }
      "X-Amz-SignedHeaders" => {
        if signed_headers.is_some() {
          return Err(Error::MalformedAuth("duplicate X-Amz-SignedHeaders"));
        }
        signed_headers = Some(decode_query_cow(v_raw)?);
      }
      "X-Amz-Signature" => {
        if signature.is_some() {
          return Err(Error::MalformedAuth("duplicate X-Amz-Signature"));
        }
        signature = Some(decode_query_cow(v_raw)?);
      }
      "X-Amz-Security-Token" => {
        if q_token.is_some() {
          return Err(Error::MalformedAuth("duplicate X-Amz-Security-Token"));
        }
        q_token = Some(decode_query_cow(v_raw)?);
      }
      _ => {}
    }
  }

  let has_presign_param = algo.is_some()
    || cred.is_some()
    || amz_date.is_some()
    || expires_raw.is_some()
    || signed_headers.is_some()
    || signature.is_some()
    || q_token.is_some();
  let auth_header = headers.header("authorization");
  if auth_header.is_some() && has_presign_param {
    return Err(Error::MalformedAuth(
      "cannot mix Authorization header with presigned query parameters",
    ));
  }

  let content_sha256 = headers.header("x-amz-content-sha256").map(str::to_owned);

  let parsed = if let Some(algo_val) = algo {
    if algo_val != "AWS4-HMAC-SHA256" {
      return Err(Error::MalformedAuth("unsupported X-Amz-Algorithm"));
    }
    let cred_val = cred.ok_or(Error::MalformedAuth("missing X-Amz-Credential"))?;
    let date_val = amz_date.ok_or(Error::MalformedAuth("missing X-Amz-Date"))?;
    let exp_val = expires_raw.ok_or(Error::MalformedAuth("missing X-Amz-Expires"))?;
    let expires_sec = parse_expires_sec(&exp_val)?;
    let sh_val = signed_headers.ok_or(Error::MalformedAuth("missing X-Amz-SignedHeaders"))?;
    let sig_val = signature.ok_or(Error::MalformedAuth("missing X-Amz-Signature"))?;
    let scope = split_credential_scope(&cred_val)?;
    let req_sec = parse_amz_date(&date_val)?;
    let hdr_token = headers.header("x-amz-security-token");
    if let (Some(qt), Some(ht)) = (&q_token, hdr_token)
      && qt.as_ref() != ht
    {
      return Err(Error::MalformedAuth(
        "conflicting X-Amz-Security-Token in query and header",
      ));
    }
    let security_token = q_token.or_else(|| hdr_token.map(|s| Cow::Owned(s.to_owned())));
    ParsedSigV4 {
      access_key: scope.access_key,
      date: scope.date,
      region: scope.region,
      service: scope.service,
      amz_date: date_val,
      req_sec,
      signed_headers: sh_val,
      signature: sig_val,
      presigned: true,
      expires_sec,
      security_token,
      content_sha256,
    }
  } else if let Some(auth_hdr) = auth_header {
    let (cred_raw, sh_raw, sig_raw) = parse_auth_header(auth_hdr)?;
    let cred_cow = Cow::Owned(cred_raw.to_owned());
    let scope = split_credential_scope(&cred_cow)?;
    let date_hdr = headers
      .header("x-amz-date")
      .ok_or(Error::MissingSecurityHeader("missing x-amz-date header"))?;
    let req_sec = parse_amz_date(date_hdr)?;
    let security_token = headers
      .header("x-amz-security-token")
      .map(|s| Cow::Owned(s.to_owned()));
    ParsedSigV4 {
      access_key: scope.access_key,
      date: scope.date,
      region: scope.region,
      service: scope.service,
      amz_date: Cow::Owned(date_hdr.to_owned()),
      req_sec,
      signed_headers: Cow::Owned(sh_raw.to_owned()),
      signature: Cow::Owned(sig_raw.to_owned()),
      presigned: false,
      expires_sec: 0,
      security_token,
      content_sha256,
    }
  } else if has_presign_param {
    return Err(Error::MalformedAuth("missing X-Amz-Algorithm"));
  } else {
    return Err(Error::Anonymous);
  };

  if parsed.amz_date.as_bytes().get(..8) != Some(parsed.date.as_bytes()) {
    return Err(Error::MalformedAuth(
      "credential date does not match x-amz-date",
    ));
  }
  Ok(parsed)
}

/// Verifies a parsed SigV4 request against `secret`, returning the 32-byte seed signature.
pub fn verify_request<H: HeaderLookup + ?Sized>(
  parsed: &ParsedSigV4<'_>,
  req: &CanonicalInput<'_, H>,
  secret: &[u8],
  now_sec: i64,
  max_skew_sec: Option<u64>,
) -> Result<[u8; 32]> {
  if parsed.presigned {
    if let Some(skew) = max_skew_sec {
      let skew_i64 = i64::try_from(skew).unwrap_or(i64::MAX);
      if parsed.req_sec > now_sec.saturating_add(skew_i64) {
        return Err(Error::RequestTimeTooSkewed(
          "presigned request timestamp is too far in the future",
        ));
      }
    }
    let exp_i64 = i64::try_from(parsed.expires_sec).unwrap_or(i64::MAX);
    if now_sec > parsed.req_sec.saturating_add(exp_i64) {
      return Err(Error::Expired);
    }
  } else if let Some(skew) = max_skew_sec
    && now_sec.abs_diff(parsed.req_sec) > skew
  {
    return Err(Error::RequestTimeTooSkewed(
      "request timestamp outside allowed clock skew",
    ));
  }

  let canon_uri = canonical_uri(req.raw_path)?;
  let canon_qs = canonical_query_string(req.query_pairs, parsed.presigned)?;
  let (canon_hdrs, signed_hdr_list) = canonical_headers(
    req.headers,
    parsed.signed_headers(),
    parsed.presigned,
    req.payload_sha256,
  )?;
  let canonical_req = format!(
    "{}\n{canon_uri}\n{canon_qs}\n{canon_hdrs}\n{signed_hdr_list}\n{}",
    req.method, req.payload_sha256
  );

  let expected_sig = compute_signature_bytes(
    secret,
    parsed.date(),
    parsed.region(),
    parsed.service(),
    parsed.amz_date(),
    &canonical_req,
  );
  let Some(provided_sig) = parse_sha256_hex(parsed.signature()) else {
    return Err(Error::SignatureDoesNotMatch("SigV4 signature mismatch"));
  };
  if !ct_eq(&expected_sig, &provided_sig) {
    return Err(Error::SignatureDoesNotMatch("SigV4 signature mismatch"));
  }
  Ok(expected_sig)
}
