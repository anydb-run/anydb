use std::collections::BTreeMap;

use crate::{
  Error, Result,
  crypto::{ct_eq, derive_signing_key, encode_hex, hmac_sha256, parse_sha256_hex, sha256_hex},
  date::format_amz_date,
  sigv4::{MAX_PRESIGN_EXPIRES_SEC, UNSIGNED_PAYLOAD, compute_signature_bytes},
  uri::{
    canonical_query_string, canonical_uri, collapse_ows, percent_decode, split_raw_query,
    uri_encode,
  },
};

/// Inputs for [`sign_headers`].
#[derive(Debug, Clone, Copy)]
pub struct SignReq<'a> {
  /// HTTP method (`GET`, `PUT`, `POST`, `DELETE`, `HEAD`).
  pub method: &'a str,
  /// HTTP `Host` header value.
  pub host: &'a str,
  /// Raw request path (without query string).
  pub path: &'a str,
  /// Raw query string (without leading `?`).
  pub raw_query: &'a str,
  /// Access key identifier.
  pub access_key: &'a str,
  /// Secret access key bytes.
  pub secret: &'a [u8],
  /// Signing region (for example `us-east-1`).
  pub region: &'a str,
  /// Signing service name (for example `s3`, `sts`, `kms`).
  pub service: &'a str,
  /// Request body bytes (ignored if `payload_sha256` is `Some`).
  pub body: &'a [u8],
  /// Optional explicit `x-amz-content-sha256` override.
  pub payload_sha256: Option<&'a str>,
  /// Optional temporary session token (`x-amz-security-token`).
  pub security_token: Option<&'a str>,
  /// Extra HTTP headers `(name, value)` to include in the signature.
  pub extra_headers: &'a [(&'a str, &'a str)],
}

/// Output headers produced by [`sign_headers`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedHeaders {
  /// Complete `Authorization` header value.
  pub authorization: String,
  /// Formatted `x-amz-date` header value (`YYYYMMDDTHHMMSSZ`).
  pub amz_date: String,
  /// `x-amz-content-sha256` header value.
  pub content_sha256: String,
  /// Optional `x-amz-security-token` value echoed when configured.
  pub security_token: Option<String>,
  /// Lowercase hexadecimal SigV4 signature.
  pub signature: String,
}

/// Inputs for [`presign_query`].
#[derive(Debug, Clone, Copy)]
pub struct PresignReq<'a> {
  /// HTTP method (`GET`, `PUT`, `POST`, `DELETE`, `HEAD`).
  pub method: &'a str,
  /// HTTP `Host` header value.
  pub host: &'a str,
  /// Raw request path (without query string).
  pub path: &'a str,
  /// Optional extra raw query string (without leading `?`) to preserve and sign.
  pub raw_query: &'a str,
  /// Access key identifier.
  pub access_key: &'a str,
  /// Secret access key bytes.
  pub secret: &'a [u8],
  /// Signing region (for example `us-east-1`).
  pub region: &'a str,
  /// Signing service name (for example `s3`).
  pub service: &'a str,
  /// Optional payload hash override (defaults to `UNSIGNED-PAYLOAD` unless overridden).
  pub payload_sha256: Option<&'a str>,
  /// Optional temporary session token (`X-Amz-Security-Token`).
  pub security_token: Option<&'a str>,
  /// Extra HTTP headers `(name, value)` to sign alongside `host`.
  pub extra_headers: &'a [(&'a str, &'a str)],
}

fn build_canonical_headers_map(
  host: &str,
  extra_headers: &[(&str, &str)],
  fixed_headers: &[(&str, String)],
) -> Result<(String, String, Option<String>)> {
  let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();
  map.insert(String::from("host"), vec![collapse_ows(host)]);
  for &(k, v) in extra_headers {
    let lower = k.trim().to_ascii_lowercase();
    if lower.is_empty() {
      return Err(Error::MalformedAuth("empty header name"));
    }
    map.entry(lower).or_default().push(collapse_ows(v));
  }
  for (k, v) in fixed_headers {
    map.insert((*k).to_owned(), vec![collapse_ows(v)]);
  }
  let content_sha_hdr = map
    .get("x-amz-content-sha256")
    .and_then(|v| v.first())
    .cloned();
  let mut canonical_hdrs = String::new();
  let mut names: Vec<&str> = Vec::with_capacity(map.len());
  for (k, vals) in &map {
    canonical_hdrs.push_str(k);
    canonical_hdrs.push(':');
    for (idx, val) in vals.iter().enumerate() {
      if idx > 0 {
        canonical_hdrs.push(',');
      }
      canonical_hdrs.push_str(val);
    }
    canonical_hdrs.push('\n');
    names.push(k.as_str());
  }
  let signed_headers = names.join(";");
  Ok((canonical_hdrs, signed_headers, content_sha_hdr))
}

/// Signs an HTTP request using AWS SigV4 `Authorization` headers at `now_sec`.
pub fn sign_headers(req: &SignReq<'_>, now_sec: i64) -> Result<SignedHeaders> {
  if req.access_key.is_empty() || req.region.is_empty() || req.service.is_empty() {
    return Err(Error::MalformedAuth("empty credential scope field"));
  }
  let (date, amz_date) = format_amz_date(now_sec);
  let payload_hash = match req.payload_sha256 {
    Some(h) => h.to_owned(),
    None => sha256_hex(req.body),
  };

  let mut fixed = vec![
    ("x-amz-content-sha256", payload_hash.clone()),
    ("x-amz-date", amz_date.clone()),
  ];
  if let Some(tok) = req.security_token {
    fixed.push(("x-amz-security-token", tok.to_owned()));
  }

  let (canonical_hdrs, signed_headers_str, _) =
    build_canonical_headers_map(req.host, req.extra_headers, &fixed)?;
  let raw_pairs = split_raw_query(req.raw_query);
  let canonical_qs = canonical_query_string(&raw_pairs, false)?;
  let canonical_uri_str = canonical_uri(req.path)?;
  let canonical_req = format!(
    "{}\n{canonical_uri_str}\n{canonical_qs}\n{canonical_hdrs}\n{signed_headers_str}\n{payload_hash}",
    req.method
  );

  let sig_bytes = compute_signature_bytes(
    req.secret,
    &date,
    req.region,
    req.service,
    &amz_date,
    &canonical_req,
  );
  let signature = encode_hex(&sig_bytes);
  let authorization = format!(
    "AWS4-HMAC-SHA256 Credential={}/{date}/{}/{}/aws4_request, SignedHeaders={signed_headers_str}, Signature={signature}",
    req.access_key, req.region, req.service
  );
  Ok(SignedHeaders {
    authorization,
    amz_date,
    content_sha256: payload_hash,
    security_token: req.security_token.map(str::to_owned),
    signature,
  })
}

fn is_reserved_presign_param(key: &str) -> bool {
  matches!(
    key,
    "X-Amz-Algorithm"
      | "X-Amz-Credential"
      | "X-Amz-Date"
      | "X-Amz-Expires"
      | "X-Amz-SignedHeaders"
      | "X-Amz-Signature"
      | "X-Amz-Security-Token"
  )
}

/// Builds a SigV4 presigned query string (without leading `?`), preserving extra query parameters.
pub fn presign_query(req: &PresignReq<'_>, now_sec: i64, expires_sec: u64) -> Result<String> {
  if expires_sec == 0 || expires_sec > MAX_PRESIGN_EXPIRES_SEC {
    return Err(Error::MalformedAuth("X-Amz-Expires out of range"));
  }
  if req.access_key.is_empty() || req.region.is_empty() || req.service.is_empty() {
    return Err(Error::MalformedAuth("empty credential scope field"));
  }

  let (date, amz_date) = format_amz_date(now_sec);
  let cred_raw = format!(
    "{}/{date}/{}/{}/aws4_request",
    req.access_key, req.region, req.service
  );
  let (canonical_hdrs, signed_headers_str, hdr_content_sha) =
    build_canonical_headers_map(req.host, req.extra_headers, &[])?;

  let raw_pairs = split_raw_query(req.raw_query);
  let mut encoded_pairs: Vec<(String, String)> = Vec::with_capacity(raw_pairs.len() + 6);
  for (k_raw, v_raw) in raw_pairs {
    let k_dec = percent_decode(&k_raw)?;
    if is_reserved_presign_param(&k_dec) {
      continue;
    }
    let v_dec = percent_decode(&v_raw)?;
    encoded_pairs.push((uri_encode(&k_dec, true), uri_encode(&v_dec, true)));
  }

  encoded_pairs.push((
    String::from("X-Amz-Algorithm"),
    String::from("AWS4-HMAC-SHA256"),
  ));
  encoded_pairs.push((
    String::from("X-Amz-Credential"),
    uri_encode(&cred_raw, true),
  ));
  encoded_pairs.push((String::from("X-Amz-Date"), uri_encode(&amz_date, true)));
  encoded_pairs.push((String::from("X-Amz-Expires"), expires_sec.to_string()));
  encoded_pairs.push((
    String::from("X-Amz-SignedHeaders"),
    uri_encode(&signed_headers_str, true),
  ));
  if let Some(tok) = req.security_token {
    encoded_pairs.push((String::from("X-Amz-Security-Token"), uri_encode(tok, true)));
  }
  encoded_pairs.sort();

  let mut canonical_qs = String::new();
  for (idx, (k, v)) in encoded_pairs.iter().enumerate() {
    if idx > 0 {
      canonical_qs.push('&');
    }
    canonical_qs.push_str(k);
    canonical_qs.push('=');
    canonical_qs.push_str(v);
  }

  let payload_hash = req
    .payload_sha256
    .or(hdr_content_sha.as_deref())
    .unwrap_or(UNSIGNED_PAYLOAD);
  let canonical_uri_str = canonical_uri(req.path)?;
  let canonical_req = format!(
    "{}\n{canonical_uri_str}\n{canonical_qs}\n{canonical_hdrs}\n{signed_headers_str}\n{payload_hash}",
    req.method
  );
  let sig_bytes = compute_signature_bytes(
    req.secret,
    &date,
    req.region,
    req.service,
    &amz_date,
    &canonical_req,
  );
  let sig_hex = encode_hex(&sig_bytes);
  Ok(format!("{canonical_qs}&X-Amz-Signature={sig_hex}"))
}

/// Signs a Base64-encoded S3 POST Policy document with AWS SigV4.
#[must_use]
pub fn sign_post_policy(
  secret: &[u8],
  date: &str,
  region: &str,
  service: &str,
  policy_b64: &str,
) -> String {
  let k_signing = derive_signing_key(secret, date, region, service);
  encode_hex(&hmac_sha256(&k_signing, policy_b64.as_bytes()))
}

/// Verifies a Base64-encoded S3 POST Policy signature in constant time.
pub fn verify_post_policy(
  secret: &[u8],
  date: &str,
  region: &str,
  service: &str,
  policy_b64: &str,
  provided_sig: &str,
) -> Result<()> {
  let k_signing = derive_signing_key(secret, date, region, service);
  let expected = hmac_sha256(&k_signing, policy_b64.as_bytes());
  let Some(provided) = parse_sha256_hex(provided_sig.trim()) else {
    return Err(Error::SignatureDoesNotMatch(
      "POST policy signature mismatch",
    ));
  };
  if !ct_eq(&expected, &provided) {
    return Err(Error::SignatureDoesNotMatch(
      "POST policy signature mismatch",
    ));
  }
  Ok(())
}
