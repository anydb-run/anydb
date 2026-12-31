use aok::{OK, Void};
use aws_sigv4::{
  CanonicalInput, ChunkedConfig, ChunkedDecoder, EMPTY_SHA256_HEX, Error, PresignReq,
  STREAMING_SIGNED, SignReq, derive_signing_key, parse_amz_date, parse_request, presign_query,
  sign_headers, sign_post_policy, split_raw_query, verify_post_policy, verify_request,
};

fn encode_hex(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(raw.len() * 2);
  for &b in raw {
    out.push(HEX[(b >> 4) as usize] as char);
    out.push(HEX[(b & 0x0f) as usize] as char);
  }
  out
}

const S3_AK: &str = "AKIAIOSFODNN7EXAMPLE";
const S3_SK: &[u8] = b"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

#[test]
fn aws_official_s3_get_object_header_vector() -> Void {
  let now_sec = parse_amz_date("20130524T000000Z")?;
  let signed = sign_headers(
    &SignReq {
      method: "GET",
      host: "examplebucket.s3.amazonaws.com",
      path: "/test.txt",
      raw_query: "",
      access_key: S3_AK,
      secret: S3_SK,
      region: "us-east-1",
      service: "s3",
      body: b"",
      payload_sha256: None,
      security_token: None,
      extra_headers: &[("Range", "bytes=0-9")],
    },
    now_sec,
  )?;

  assert_eq!(
    signed.signature,
    "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
  );
  assert_eq!(
    signed.authorization,
    "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
  );

  let hdrs = [
    ("Host", "examplebucket.s3.amazonaws.com"),
    ("Range", "bytes=0-9"),
    ("x-amz-content-sha256", EMPTY_SHA256_HEX),
    ("x-amz-date", "20130524T000000Z"),
    ("Authorization", signed.authorization.as_str()),
  ];
  let empty_q: Vec<(String, String)> = Vec::new();
  let parsed = parse_request(&empty_q, &hdrs.as_slice())?;
  let seed = verify_request(
    &parsed,
    &CanonicalInput {
      method: "GET",
      raw_path: "/test.txt",
      query_pairs: &empty_q,
      headers: &hdrs.as_slice(),
      payload_sha256: EMPTY_SHA256_HEX,
    },
    S3_SK,
    now_sec,
    Some(900),
  )?;
  assert_eq!(encode_hex(&seed), signed.signature);
  OK
}

#[test]
fn aws_official_s3_put_object_header_vector() -> Void {
  let now_sec = parse_amz_date("20130524T000000Z")?;
  let body = b"Welcome to Amazon S3.";
  let signed = sign_headers(
    &SignReq {
      method: "PUT",
      host: "examplebucket.s3.amazonaws.com",
      path: "/test%24file.text",
      raw_query: "",
      access_key: S3_AK,
      secret: S3_SK,
      region: "us-east-1",
      service: "s3",
      body,
      payload_sha256: None,
      security_token: None,
      extra_headers: &[
        ("Date", "Fri, 24 May 2013 00:00:00 GMT"),
        ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
      ],
    },
    now_sec,
  )?;

  assert_eq!(
    signed.content_sha256,
    "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072"
  );
  assert_eq!(
    signed.signature,
    "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
  );

  let hdrs = [
    ("Host", "examplebucket.s3.amazonaws.com"),
    ("Date", "Fri, 24 May 2013 00:00:00 GMT"),
    ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
    ("x-amz-content-sha256", signed.content_sha256.as_str()),
    ("x-amz-date", "20130524T000000Z"),
    ("Authorization", signed.authorization.as_str()),
  ];
  let empty_q: Vec<(String, String)> = Vec::new();
  let parsed = parse_request(&empty_q, &hdrs.as_slice())?;
  verify_request(
    &parsed,
    &CanonicalInput {
      method: "PUT",
      raw_path: "/test%24file.text",
      query_pairs: &empty_q,
      headers: &hdrs.as_slice(),
      payload_sha256: &signed.content_sha256,
    },
    S3_SK,
    now_sec,
    Some(900),
  )?;
  OK
}

#[test]
fn aws_official_s3_presigned_url_vector() -> Void {
  let now_sec = parse_amz_date("20130524T000000Z")?;
  let qs = presign_query(
    &PresignReq {
      method: "GET",
      host: "examplebucket.s3.amazonaws.com",
      path: "/test.txt",
      raw_query: "",
      access_key: S3_AK,
      secret: S3_SK,
      region: "us-east-1",
      service: "s3",
      payload_sha256: None,
      security_token: None,
      extra_headers: &[],
    },
    now_sec,
    86_400,
  )?;

  assert_eq!(
    qs,
    "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20130524T000000Z&X-Amz-Expires=86400&X-Amz-SignedHeaders=host&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
  );

  let q_pairs = split_raw_query(&qs);
  let hdrs = [("Host", "examplebucket.s3.amazonaws.com")];
  let parsed = parse_request(&q_pairs, &hdrs.as_slice())?;
  assert!(parsed.presigned());
  assert_eq!(parsed.service(), "s3");
  verify_request(
    &parsed,
    &CanonicalInput {
      method: "GET",
      raw_path: "/test.txt",
      query_pairs: &q_pairs,
      headers: &hdrs.as_slice(),
      payload_sha256: "UNSIGNED-PAYLOAD",
    },
    S3_SK,
    now_sec + 3_600,
    Some(900),
  )?;
  OK
}

#[test]
fn aws_official_iam_signing_key_and_multi_service_roundtrip() -> Void {
  let iam_sk = b"wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
  let k_signing = derive_signing_key(iam_sk, "20150830", "us-east-1", "iam");
  assert_eq!(
    encode_hex(&k_signing),
    "c4afb1cc5771d871763a393e44b703571b55cc28424d1a5e86da6ed3c154a4b9"
  );

  // Verify official IAM GET /?Action=ListUsers&Version=2010-05-08 signature.
  let now_sec = parse_amz_date("20150830T123600Z")?;
  let auth = "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7";
  let hdrs = [
    (
      "Content-Type",
      "application/x-www-form-urlencoded; charset=utf-8",
    ),
    ("Host", "iam.amazonaws.com"),
    ("X-Amz-Date", "20150830T123600Z"),
    ("Authorization", auth),
  ];
  let q_pairs = split_raw_query("Action=ListUsers&Version=2010-05-08");
  let parsed = parse_request(&q_pairs, &hdrs.as_slice())?;
  assert_eq!(parsed.service(), "iam");
  let seed = verify_request(
    &parsed,
    &CanonicalInput {
      method: "GET",
      raw_path: "/",
      query_pairs: &q_pairs,
      headers: &hdrs.as_slice(),
      payload_sha256: EMPTY_SHA256_HEX,
    },
    iam_sk,
    now_sec,
    Some(900),
  )?;
  assert_eq!(
    encode_hex(&seed),
    "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
  );

  // Parameterized service sign & verify for KMS and STS.
  for service in ["kms", "sts", "ses"] {
    let signed = sign_headers(
      &SignReq {
        method: "POST",
        host: &format!("{service}.us-west-2.amazonaws.com"),
        path: "/",
        raw_query: "",
        access_key: S3_AK,
        secret: S3_SK,
        region: "us-west-2",
        service,
        body: b"{}",
        payload_sha256: None,
        security_token: Some("session-tok"),
        extra_headers: &[("content-type", "application/x-amz-json-1.1")],
      },
      now_sec,
    )?;
    let host = format!("{service}.us-west-2.amazonaws.com");
    let h = [
      ("host", host.as_str()),
      ("content-type", "application/x-amz-json-1.1"),
      ("x-amz-date", signed.amz_date.as_str()),
      ("x-amz-content-sha256", signed.content_sha256.as_str()),
      ("x-amz-security-token", "session-tok"),
      ("authorization", signed.authorization.as_str()),
    ];
    let empty_q: Vec<(String, String)> = Vec::new();
    let p = parse_request(&empty_q, &h.as_slice())?;
    assert_eq!(p.service(), service);
    assert_eq!(p.security_token(), Some("session-tok"));
    verify_request(
      &p,
      &CanonicalInput {
        method: "POST",
        raw_path: "/",
        query_pairs: &empty_q,
        headers: &h.as_slice(),
        payload_sha256: &signed.content_sha256,
      },
      S3_SK,
      now_sec,
      Some(900),
    )?;
  }
  OK
}

#[test]
fn aws_official_s3_post_policy_vector() -> Void {
  // AWS S3 POST Policy SigV4 example (2015-12-29, us-east-1, s3).
  let policy_b64 = "eyAiZXhwaXJhdGlvbiI6ICIyMDE1LTEyLTMwVDEyOjAwOjAwLjAwMFoiLA0KICAiY29uZGl0aW9ucyI6IFsNCiAgICB7ImJ1Y2tldCI6ICJzaWd2NGV4YW1wbGVidWNrZXQifSwNCiAgICBbInN0YXJ0cy13aXRoIiwgIiRrZXkiLCAidXNlci91c2VyMS8iXSwNCiAgICB7ImFjbCI6ICJwdWJsaWMtcmVhZCJ9LA0KICAgIHsic3VjY2Vzc19hY3Rpb25fcmVkaXJlY3QiOiAiaHR0cDovL3NpZ3Y0ZXhhbXBsZWJ1Y2tldC5zMy5hbWF6b25hd3MuY29tL3N1Y2Nlc3NmdWxfdXBsb2FkLmh0bWwifSwNCiAgICBbInN0YXJ0cy13aXRoIiwgIiRDb250ZW50LVR5cGUiLCAiaW1hZ2UvIl0sDQogICAgeyJ4LWFtei1tZXRhLXV1aWQiOiAiMTQzNjUxMjM2NTEyNzQifSwNCiAgICB7IngtYW16LXNlcnZlci1zaWRlLWVuY3J5cHRpb24iOiAiQUVTMjU2In0sDQogICAgWyJzdGFydHMtd2l0aCIsICIkeC1hbXotbWV0YS10YWciLCAiIl0sDQoNCiAgICB7IngtYW16LWNyZWRlbnRpYWwiOiAiQUtJQUlPU0ZPRE5ON0VYQU1QTEUvMjAxNTEyMjkvdXMtZWFzdC0xL3MzL2F3czRfcmVxdWVzdCJ9LA0KICAgIHsieC1hbXotYWxnb3JpdGhtIjogIkFXUzQtSE1BQy1TSEEyNTYifSwNCiAgICB7IngtYW16LWRhdGUiOiAiMjAxNTEyMjlUMDAwMDAwWiIgfQ0KICBdDQp9";
  let sig = sign_post_policy(S3_SK, "20151229", "us-east-1", "s3", policy_b64);
  assert_eq!(
    sig,
    "8afdbf4008c03f22c2cd3cdb72e4afbb1f6a588f3255ac628749a66d7f09699e"
  );
  verify_post_policy(S3_SK, "20151229", "us-east-1", "s3", policy_b64, &sig)?;

  let bad = verify_post_policy(
    S3_SK,
    "20151229",
    "us-east-1",
    "s3",
    policy_b64,
    &"0".repeat(64),
  );
  assert!(matches!(bad, Err(Error::SignatureDoesNotMatch(_))));
  OK
}

#[test]
fn aws_official_s3_chunked_streaming_vector() -> Void {
  let now_sec = parse_amz_date("20130524T000000Z")?;
  let signed = sign_headers(
    &SignReq {
      method: "PUT",
      host: "s3.amazonaws.com",
      path: "/examplebucket/chunkObject.txt",
      raw_query: "",
      access_key: S3_AK,
      secret: S3_SK,
      region: "us-east-1",
      service: "s3",
      body: b"",
      payload_sha256: Some(STREAMING_SIGNED),
      security_token: None,
      extra_headers: &[
        ("content-encoding", "aws-chunked"),
        ("content-length", "66824"),
        ("x-amz-decoded-content-length", "66560"),
        ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
      ],
    },
    now_sec,
  )?;

  assert_eq!(
    signed.signature,
    "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"
  );

  let hdrs = [
    ("Host", "s3.amazonaws.com"),
    ("Content-Encoding", "aws-chunked"),
    ("Content-Length", "66824"),
    ("x-amz-content-sha256", STREAMING_SIGNED),
    ("x-amz-date", "20130524T000000Z"),
    ("x-amz-decoded-content-length", "66560"),
    ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
    ("Authorization", signed.authorization.as_str()),
  ];
  let empty_q: Vec<(String, String)> = Vec::new();
  let parsed = parse_request(&empty_q, &hdrs.as_slice())?;
  let seed = verify_request(
    &parsed,
    &CanonicalInput {
      method: "PUT",
      raw_path: "/examplebucket/chunkObject.txt",
      query_pairs: &empty_q,
      headers: &hdrs.as_slice(),
      payload_sha256: STREAMING_SIGNED,
    },
    S3_SK,
    now_sec,
    Some(900),
  )?;

  // Chunk 1: 65536 bytes of 'a', Chunk 2: 1024 bytes of 'a', Chunk 3: 0 bytes.
  let c1_sig = "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648";
  let c2_sig = "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497";
  let c0_sig = "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9";

  let mut wire = Vec::new();
  wire.extend_from_slice(format!("10000;chunk-signature={c1_sig}\r\n").as_bytes());
  wire.extend_from_slice(&[b'a'; 65_536]);
  wire.extend_from_slice(format!("\r\n400;chunk-signature={c2_sig}\r\n").as_bytes());
  wire.extend_from_slice(&[b'a'; 1_024]);
  wire.extend_from_slice(format!("\r\n0;chunk-signature={c0_sig}\r\n\r\n").as_bytes());

  let k_signing = derive_signing_key(S3_SK, "20130524", "us-east-1", "s3");
  let mut decoder = ChunkedDecoder::new(ChunkedConfig::signed(
    k_signing,
    "20130524T000000Z",
    "20130524/us-east-1/s3/aws4_request",
    seed,
  ))?;

  let mut decoded = Vec::new();
  let mut done = false;
  for slice in wire.chunks(4_096) {
    let step = decoder.push(slice)?;
    decoded.extend_from_slice(&step.plain);
    done = step.done;
  }
  assert!(done);
  assert_eq!(decoded.len(), 66_560);
  assert!(decoded.iter().all(|&b| b == b'a'));
  let trailers = decoder.finish()?;
  assert!(trailers.checksum_li.is_empty());
  OK
}
