use aok::{OK, Void};
use aws_sigv4::{
  CanonicalInput, Error, MAX_PRESIGN_EXPIRES_SEC, PresignReq, SignReq, canonical_query_string,
  canonical_uri, format_amz_date, parse_amz_date, parse_request, percent_decode, presign_query,
  sign_headers, split_raw_query, unix_secs_from_utc, uri_encode, verify_request,
};

const AK: &str = "AKTEST00000000000001";
const SK: &[u8] = b"test-secret-key-0123456789";

#[test]
fn uri_and_percent_encoding_preserves_slashes_and_encoded_slash() -> Void {
  assert_eq!(canonical_uri("")?, "/");
  assert_eq!(canonical_uri("/")?, "/");
  assert_eq!(
    canonical_uri("/keys-bkt/a//b/space%20plus%2Bpct%252F%E4%B8%AD%E6%96%87.txt")?,
    "/keys-bkt/a//b/space%20plus%2Bpct%252F%E4%B8%AD%E6%96%87.txt"
  );
  // Literal %2F inside a segment stays %2F rather than collapsing into a path separator.
  assert_eq!(canonical_uri("/bkt/a/b%2fc")?, "/bkt/a/b%2Fc");
  assert_eq!(canonical_uri("//lead//double.txt")?, "//lead//double.txt");
  assert_eq!(percent_decode("a%20b+c%2F%E4%B8%AD")?, "a b+c/中");
  assert_eq!(uri_encode("a b+c/~-._", true), "a%20b%2Bc%2F~-._");
  assert_eq!(uri_encode("a/b", false), "a/b");

  assert!(matches!(percent_decode("abc%2"), Err(Error::InvalidUri(_))));
  assert!(matches!(
    percent_decode("abc%ZZ"),
    Err(Error::InvalidUri(_))
  ));
  assert!(matches!(
    percent_decode("%FF%FE"),
    Err(Error::InvalidUri(_))
  ));

  let pairs = split_raw_query("b=2&a=1&a=0&empty&X-Amz-Signature=deadbeef");
  assert_eq!(canonical_query_string(&pairs, true)?, "a=0&a=1&b=2&empty=");
  assert_eq!(
    canonical_query_string(&pairs, false)?,
    "X-Amz-Signature=deadbeef&a=0&a=1&b=2&empty="
  );
  OK
}

#[test]
fn amz_date_and_utc_calendar_validation() -> Void {
  let leap = parse_amz_date("20240229T235959Z")?;
  assert_eq!(
    format_amz_date(leap),
    (String::from("20240229"), String::from("20240229T235959Z"))
  );
  assert!(unix_secs_from_utc(2023, 2, 29, 0, 0, 0).is_none());
  assert!(unix_secs_from_utc(2000, 2, 29, 0, 0, 0).is_some());
  assert!(unix_secs_from_utc(1900, 2, 29, 0, 0, 0).is_none());

  for bad in [
    "",
    "20240229T235959",
    "20240229X235959Z",
    "20230229T000000Z",
    "20241301T000000Z",
    "20240101T240000Z",
    "20240101T006000Z",
    "20240101T000060Z",
  ] {
    assert!(matches!(parse_amz_date(bad), Err(Error::MalformedAuth(_))));
  }
  OK
}

#[test]
fn unix_secs_from_utc_checks_mul_and_add_overflow() {
  assert_eq!(unix_secs_from_utc(1970, 1, 1, 0, 0, 0), Some(0));
  assert_eq!(unix_secs_from_utc(1969, 12, 31, 23, 59, 59), Some(-1));
  // Largest representable calendar day and the exact checked_add boundary.
  assert_eq!(
    unix_secs_from_utc(292_277_026_596, 12, 4, 15, 30, 7),
    Some(i64::MAX)
  );
  assert_eq!(unix_secs_from_utc(292_277_026_596, 12, 4, 15, 30, 8), None);
  // checked_mul and year-range guards must reject without panicking.
  assert_eq!(unix_secs_from_utc(292_277_026_596, 12, 5, 0, 0, 0), None);
  assert_eq!(unix_secs_from_utc(292_277_026_597, 1, 1, 0, 0, 0), None);
  assert_eq!(unix_secs_from_utc(1_000_000_000_000, 1, 1, 0, 0, 0), None);
  assert_eq!(unix_secs_from_utc(i64::MAX, 1, 1, 0, 0, 0), None);
  assert_eq!(unix_secs_from_utc(i64::MIN, 1, 1, 0, 0, 0), None);
}

#[test]
fn presign_query_passthrough_headers_security_token_and_tamper_checks() -> Void {
  let now_sec = 1_766_383_200;
  let qs = presign_query(
    &PresignReq {
      method: "GET",
      host: "s3.example.test:9000",
      path: "/bkt/dir/a%2Fb%20c%2B%E4%B8%AD.bin",
      raw_query: "response-content-disposition=attachment%3B%20filename%3D%22a.bin%22&response-content-type=application%2Fpdf&uploadId=u1&partNumber=2&X-Amz-Signature=stale",
      access_key: AK,
      secret: SK,
      region: "us-east-1",
      service: "s3",
      payload_sha256: Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
      security_token: Some("tok-123/abc"),
      extra_headers: &[
        ("If-None-Match", "*"),
        (
          "x-amz-content-sha256",
          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
      ],
    },
    now_sec,
    300,
  )?;

  let q_pairs = split_raw_query(&qs);
  let hdrs = [
    ("Host", "s3.example.test:9000"),
    ("If-None-Match", "*"),
    (
      "x-amz-content-sha256",
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    ),
  ];
  let parsed = parse_request(&q_pairs, &hdrs.as_slice())?;
  assert!(parsed.presigned());
  assert_eq!(parsed.security_token(), Some("tok-123/abc"));
  verify_request(
    &parsed,
    &CanonicalInput {
      method: "GET",
      raw_path: "/bkt/dir/a%2Fb%20c%2B%E4%B8%AD.bin",
      query_pairs: &q_pairs,
      headers: &hdrs.as_slice(),
      payload_sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    },
    SK,
    now_sec + 299,
    Some(900),
  )?;

  // Tampering any signed query parameter must fail signature check.
  let tampered_qs = qs.replace("partNumber=2", "partNumber=3");
  let tampered_pairs = split_raw_query(&tampered_qs);
  let parsed_t = parse_request(&tampered_pairs, &hdrs.as_slice())?;
  let res_t = verify_request(
    &parsed_t,
    &CanonicalInput {
      method: "GET",
      raw_path: "/bkt/dir/a%2Fb%20c%2B%E4%B8%AD.bin",
      query_pairs: &tampered_pairs,
      headers: &hdrs.as_slice(),
      payload_sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    },
    SK,
    now_sec,
    Some(900),
  );
  assert!(matches!(res_t, Err(Error::SignatureDoesNotMatch(_))));

  // Expired presigned URL -> Error::Expired.
  let res_exp = verify_request(
    &parsed,
    &CanonicalInput {
      method: "GET",
      raw_path: "/bkt/dir/a%2Fb%20c%2B%E4%B8%AD.bin",
      query_pairs: &q_pairs,
      headers: &hdrs.as_slice(),
      payload_sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    },
    SK,
    now_sec + 301,
    Some(900),
  );
  assert_eq!(res_exp, Err(Error::Expired));

  // Future skew > max_skew_sec -> RequestTimeTooSkewed.
  let res_skew = verify_request(
    &parsed,
    &CanonicalInput {
      method: "GET",
      raw_path: "/bkt/dir/a%2Fb%20c%2B%E4%B8%AD.bin",
      query_pairs: &q_pairs,
      headers: &hdrs.as_slice(),
      payload_sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    },
    SK,
    now_sec - 1_000,
    Some(900),
  );
  assert!(matches!(res_skew, Err(Error::RequestTimeTooSkewed(_))));

  // Out-of-range expires_sec rejected.
  let req_base = PresignReq {
    method: "GET",
    host: "s3.example.test",
    path: "/a",
    raw_query: "",
    access_key: AK,
    secret: SK,
    region: "us-east-1",
    service: "s3",
    payload_sha256: None,
    security_token: None,
    extra_headers: &[],
  };
  assert!(matches!(
    presign_query(&req_base, now_sec, 0),
    Err(Error::MalformedAuth(_))
  ));
  assert!(matches!(
    presign_query(&req_base, now_sec, MAX_PRESIGN_EXPIRES_SEC + 1),
    Err(Error::MalformedAuth(_))
  ));
  OK
}

#[test]
fn header_auth_malformed_and_skew_errors() -> Void {
  let empty_q: Vec<(String, String)> = Vec::new();
  let no_hdrs: [(&str, &str); 1] = [("host", "s3.example.test")];
  assert_eq!(
    parse_request(&empty_q, &no_hdrs.as_slice()),
    Err(Error::Anonymous)
  );

  for bad_auth in [
    "",
    "Bearer tok",
    "AWS4-HMAC-SHA256FOO Credential=a/20250101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00",
    "AWS4-HMAC-SHA256 Credential=a/20250101/us-east-1/s3/aws4_request, SignedHeaders=host",
    "AWS4-HMAC-SHA256 Credential=badscope, SignedHeaders=host, Signature=00",
    "AWS4-HMAC-SHA256 Credential=a/20250101/us-east-1/s3/aws4_request, Credential=a/20250101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00",
  ] {
    let hdrs = [
      ("host", "s3.example.test"),
      ("authorization", bad_auth),
      ("x-amz-date", "20250101T000000Z"),
    ];
    assert!(matches!(
      parse_request(&empty_q, &hdrs.as_slice()),
      Err(Error::MalformedAuth(_))
    ));
  }

  let missing_date = [
    ("host", "s3.example.test"),
    (
      "authorization",
      "AWS4-HMAC-SHA256 Credential=AK/20250101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00",
    ),
  ];
  assert!(matches!(
    parse_request(&empty_q, &missing_date.as_slice()),
    Err(Error::MissingSecurityHeader(_))
  ));

  // Empty Signature= fails verification with SignatureDoesNotMatch rather than MalformedAuth.
  let now_sec = parse_amz_date("20250101T000000Z")?;
  let empty_sig = [
    ("host", "s3.example.test"),
    ("x-amz-date", "20250101T000000Z"),
    (
      "authorization",
      "AWS4-HMAC-SHA256 Credential=AK/20250101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=",
    ),
  ];
  let p_empty = parse_request(&empty_q, &empty_sig.as_slice())?;
  assert!(matches!(
    verify_request(
      &p_empty,
      &CanonicalInput {
        method: "GET",
        raw_path: "/",
        query_pairs: &empty_q,
        headers: &empty_sig.as_slice(),
        payload_sha256: "UNSIGNED-PAYLOAD",
      },
      SK,
      now_sec,
      Some(900),
    ),
    Err(Error::SignatureDoesNotMatch(_))
  ));

  // SignedHeaders validation: unsorted, duplicate, or missing host.
  for bad_sh in [
    "x-amz-date;host",
    "host;host",
    "x-amz-date",
    "host;;x-amz-date",
  ] {
    let auth = format!(
      "AWS4-HMAC-SHA256 Credential={AK}/20250101/us-east-1/s3/aws4_request, SignedHeaders={bad_sh}, Signature={}",
      "0".repeat(64)
    );
    let hdrs = [
      ("host", "s3.example.test"),
      ("x-amz-date", "20250101T000000Z"),
      ("authorization", auth.as_str()),
    ];
    let p = parse_request(&empty_q, &hdrs.as_slice())?;
    assert!(matches!(
      verify_request(
        &p,
        &CanonicalInput {
          method: "GET",
          raw_path: "/",
          query_pairs: &empty_q,
          headers: &hdrs.as_slice(),
          payload_sha256: "UNSIGNED-PAYLOAD",
        },
        SK,
        now_sec,
        Some(900),
      ),
      Err(Error::MalformedAuth(_))
    ));
  }

  // Clock skew on header-signed request.
  let signed = sign_headers(
    &SignReq {
      method: "GET",
      host: "s3.example.test",
      path: "/",
      raw_query: "",
      access_key: AK,
      secret: SK,
      region: "us-east-1",
      service: "s3",
      body: b"",
      payload_sha256: None,
      security_token: None,
      extra_headers: &[],
    },
    now_sec,
  )?;
  let hdrs = [
    ("host", "s3.example.test"),
    ("x-amz-date", signed.amz_date.as_str()),
    ("x-amz-content-sha256", signed.content_sha256.as_str()),
    ("authorization", signed.authorization.as_str()),
  ];
  let p = parse_request(&empty_q, &hdrs.as_slice())?;
  assert!(matches!(
    verify_request(
      &p,
      &CanonicalInput {
        method: "GET",
        raw_path: "/",
        query_pairs: &empty_q,
        headers: &hdrs.as_slice(),
        payload_sha256: &signed.content_sha256,
      },
      SK,
      now_sec + 901,
      Some(900),
    ),
    Err(Error::RequestTimeTooSkewed(_))
  ));
  OK
}

#[test]
fn ar91_02_mandatory_headers_expires_syntax_and_mixed_auth_guards() -> Void {
  let now_sec = parse_amz_date("20250101T000000Z")?;
  let empty_q: Vec<(String, String)> = Vec::new();

  // 1. Unsigned x-amz-security-token or x-amz-content-sha256 or x-amz-date must be rejected.
  let signed = sign_headers(
    &SignReq {
      method: "GET",
      host: "s3.example.test",
      path: "/",
      raw_query: "",
      access_key: AK,
      secret: SK,
      region: "us-east-1",
      service: "s3",
      body: b"",
      payload_sha256: None,
      security_token: None,
      extra_headers: &[],
    },
    now_sec,
  )?;

  let injected_tok_hdrs = [
    ("host", "s3.example.test"),
    ("x-amz-date", signed.amz_date.as_str()),
    ("x-amz-content-sha256", signed.content_sha256.as_str()),
    ("x-amz-security-token", "forged-token"),
    ("authorization", signed.authorization.as_str()),
  ];
  let parsed_tok = parse_request(&empty_q, &injected_tok_hdrs.as_slice())?;
  assert!(matches!(
    verify_request(
      &parsed_tok,
      &CanonicalInput {
        method: "GET",
        raw_path: "/",
        query_pairs: &empty_q,
        headers: &injected_tok_hdrs.as_slice(),
        payload_sha256: &signed.content_sha256,
      },
      SK,
      now_sec,
      Some(900),
    ),
    Err(Error::MalformedAuth(_))
  ));

  // Unsigned x-amz-date (SignedHeaders=host only) rejected.
  let unsigned_date_auth = format!(
    "AWS4-HMAC-SHA256 Credential={AK}/20250101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature={}",
    "0".repeat(64)
  );
  let unsigned_date_hdrs = [
    ("host", "s3.example.test"),
    ("x-amz-date", "20250101T000000Z"),
    ("authorization", unsigned_date_auth.as_str()),
  ];
  let p_ud = parse_request(&empty_q, &unsigned_date_hdrs.as_slice())?;
  assert!(matches!(
    verify_request(
      &p_ud,
      &CanonicalInput {
        method: "GET",
        raw_path: "/",
        query_pairs: &empty_q,
        headers: &unsigned_date_hdrs.as_slice(),
        payload_sha256: "UNSIGNED-PAYLOAD",
      },
      SK,
      now_sec,
      Some(900),
    ),
    Err(Error::MalformedAuth(_))
  ));

  // Unsigned x-amz-content-sha256 rejected.
  let unsigned_csha_auth = format!(
    "AWS4-HMAC-SHA256 Credential={AK}/20250101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={}",
    "0".repeat(64)
  );
  let unsigned_csha_hdrs = [
    ("host", "s3.example.test"),
    ("x-amz-date", "20250101T000000Z"),
    ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
    ("authorization", unsigned_csha_auth.as_str()),
  ];
  let p_uc = parse_request(&empty_q, &unsigned_csha_hdrs.as_slice())?;
  assert!(matches!(
    verify_request(
      &p_uc,
      &CanonicalInput {
        method: "GET",
        raw_path: "/",
        query_pairs: &empty_q,
        headers: &unsigned_csha_hdrs.as_slice(),
        payload_sha256: "UNSIGNED-PAYLOAD",
      },
      SK,
      now_sec,
      Some(900),
    ),
    Err(Error::MalformedAuth(_))
  ));

  // Presigned request with injected unsigned x-amz-security-token header rejected.
  let qs = presign_query(
    &PresignReq {
      method: "GET",
      host: "s3.example.test",
      path: "/obj",
      raw_query: "",
      access_key: AK,
      secret: SK,
      region: "us-east-1",
      service: "s3",
      payload_sha256: None,
      security_token: None,
      extra_headers: &[],
    },
    now_sec,
    300,
  )?;
  let q_pairs = split_raw_query(&qs);
  let presign_injected_tok = [
    ("host", "s3.example.test"),
    ("x-amz-security-token", "forged-hdr-token"),
  ];
  let p_pt = parse_request(&q_pairs, &presign_injected_tok.as_slice())?;
  assert!(matches!(
    verify_request(
      &p_pt,
      &CanonicalInput {
        method: "GET",
        raw_path: "/obj",
        query_pairs: &q_pairs,
        headers: &presign_injected_tok.as_slice(),
        payload_sha256: "UNSIGNED-PAYLOAD",
      },
      SK,
      now_sec,
      Some(900),
    ),
    Err(Error::MalformedAuth(_))
  ));

  // 2. Mixing Authorization header and X-Amz-* query params rejected.
  let mixed_hdrs = [
    ("host", "s3.example.test"),
    ("x-amz-date", signed.amz_date.as_str()),
    ("x-amz-content-sha256", signed.content_sha256.as_str()),
    ("authorization", signed.authorization.as_str()),
  ];
  for mixed_q in [
    "X-Amz-Signature=deadbeef",
    "X-Amz-Credential=AK%2F20250101%2Fus-east-1%2Fs3%2Faws4_request",
    "X-Amz-Algorithm=AWS4-HMAC-SHA256",
  ] {
    let mp = split_raw_query(mixed_q);
    assert!(matches!(
      parse_request(&mp, &mixed_hdrs.as_slice()),
      Err(Error::MalformedAuth(_))
    ));
  }

  // Partial presign query without Authorization header rejected as MalformedAuth.
  let partial_q = split_raw_query("X-Amz-Signature=deadbeef");
  let plain_hdrs = [("host", "s3.example.test")];
  assert!(matches!(
    parse_request(&partial_q, &plain_hdrs.as_slice()),
    Err(Error::MalformedAuth(_))
  ));

  // 3. X-Amz-Expires rejects signed '+' and leading zero forms.
  for bad_exp in ["+300", "0300", "0", "-10", "300 "] {
    let bad_qs = qs.replace("X-Amz-Expires=300", &format!("X-Amz-Expires={bad_exp}"));
    let bp = split_raw_query(&bad_qs);
    assert!(matches!(
      parse_request(&bp, &plain_hdrs.as_slice()),
      Err(Error::MalformedAuth(_))
    ));
  }

  // 4. Authorization header rejects empty comma segments and unknown parameters.
  for bad_auth in [
    format!(
      "AWS4-HMAC-SHA256 Credential={AK}/20250101/us-east-1/s3/aws4_request, , SignedHeaders=host;x-amz-date, Signature={}",
      "0".repeat(64)
    ),
    format!(
      "AWS4-HMAC-SHA256 Credential={AK}/20250101/us-east-1/s3/aws4_request, EvilParam=1, SignedHeaders=host;x-amz-date, Signature={}",
      "0".repeat(64)
    ),
    format!(
      "AWS4-HMAC-SHA256 Credential={AK}/20250101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={},",
      "0".repeat(64)
    ),
  ] {
    let bh = [
      ("host", "s3.example.test"),
      ("x-amz-date", "20250101T000000Z"),
      ("authorization", bad_auth.as_str()),
    ];
    assert!(matches!(
      parse_request(&empty_q, &bh.as_slice()),
      Err(Error::MalformedAuth(_))
    ));
  }

  OK
}
