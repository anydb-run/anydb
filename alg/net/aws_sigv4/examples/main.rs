use aws_sigv4::{
  CanonicalInput, ChunkedConfig, ChunkedDecoder, EMPTY_SHA256_HEX, PresignReq, Result, SignReq,
  derive_signing_key, hmac_sha256, parse_request, presign_query, sha256_hex, sign_headers,
  sign_post_policy, split_raw_query, verify_post_policy, verify_request,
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

fn main() -> Result<()> {
  let ak = "AKIAIOSFODNN7EXAMPLE";
  let sk = b"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
  let now_sec = 1_766_383_200;

  // 1. Header-based SigV4 sign and verify.
  let signed = sign_headers(
    &SignReq {
      method: "PUT",
      host: "s3.example.test",
      path: "/demo-bucket/hello%20world.txt",
      raw_query: "",
      access_key: ak,
      secret: sk,
      region: "us-east-1",
      service: "s3",
      body: b"hello sigv4",
      payload_sha256: None,
      security_token: None,
      extra_headers: &[],
    },
    now_sec,
  )?;

  let hdrs = [
    ("host", "s3.example.test"),
    ("authorization", signed.authorization.as_str()),
    ("x-amz-date", signed.amz_date.as_str()),
    ("x-amz-content-sha256", signed.content_sha256.as_str()),
  ];
  let empty_q: Vec<(String, String)> = Vec::new();
  let parsed = parse_request(&empty_q, &hdrs.as_slice())?;
  let seed = verify_request(
    &parsed,
    &CanonicalInput {
      method: "PUT",
      raw_path: "/demo-bucket/hello%20world.txt",
      query_pairs: &empty_q,
      headers: &hdrs.as_slice(),
      payload_sha256: &signed.content_sha256,
    },
    sk,
    now_sec,
    Some(900),
  )?;
  println!("header signed ok: {}", encode_hex(&seed));

  // 2. Presigned URL with extra query parameters and temporary security token.
  let qs = presign_query(
    &PresignReq {
      method: "GET",
      host: "s3.example.test",
      path: "/demo-bucket/report.pdf",
      raw_query: "response-content-type=application%2Fpdf",
      access_key: ak,
      secret: sk,
      region: "us-east-1",
      service: "s3",
      payload_sha256: None,
      security_token: Some("sts-demo-token"),
      extra_headers: &[],
    },
    now_sec,
    300,
  )?;
  let q_pairs = split_raw_query(&qs);
  let presign_hdrs = [("host", "s3.example.test")];
  let parsed_p = parse_request(&q_pairs, &presign_hdrs.as_slice())?;
  verify_request(
    &parsed_p,
    &CanonicalInput {
      method: "GET",
      raw_path: "/demo-bucket/report.pdf",
      query_pairs: &q_pairs,
      headers: &presign_hdrs.as_slice(),
      payload_sha256: "UNSIGNED-PAYLOAD",
    },
    sk,
    now_sec + 10,
    Some(900),
  )?;
  println!("presigned query verified");

  // 3. POST Policy sign and verify.
  let policy_b64 = "eyJleHBpcmF0aW9uIjoiMjAyNi0xMi0yNVQwMDowMDowMFoiLCJjb25kaXRpb25zIjpbXX0=";
  let policy_sig = sign_post_policy(sk, "20251222", "us-east-1", "s3", policy_b64);
  verify_post_policy(sk, "20251222", "us-east-1", "s3", policy_b64, &policy_sig)?;
  println!("post policy signature: {policy_sig}");

  // 4. Streaming aws-chunked decode & verify.
  let payload = b"chunked-body";
  let k_signing = derive_signing_key(sk, parsed.date(), "us-east-1", "s3");
  let scope = format!("{}/us-east-1/s3/aws4_request", parsed.date());
  let c1_sts = format!(
    "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{scope}\n{}\n{EMPTY_SHA256_HEX}\n{}",
    signed.amz_date,
    encode_hex(&seed),
    sha256_hex(payload)
  );
  let c1_sig = encode_hex(&hmac_sha256(&k_signing, c1_sts.as_bytes()));
  let c0_sts = format!(
    "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{scope}\n{c1_sig}\n{EMPTY_SHA256_HEX}\n{EMPTY_SHA256_HEX}",
    signed.amz_date
  );
  let c0_sig = encode_hex(&hmac_sha256(&k_signing, c0_sts.as_bytes()));
  let mut wire = format!("{:x};chunk-signature={c1_sig}\r\n", payload.len()).into_bytes();
  wire.extend_from_slice(payload);
  wire.extend_from_slice(format!("\r\n0;chunk-signature={c0_sig}\r\n\r\n").as_bytes());

  let mut decoder = ChunkedDecoder::new(ChunkedConfig::signed(
    k_signing,
    signed.amz_date,
    scope,
    seed,
  ))?;
  let step = decoder.push(&wire)?;
  assert!(step.done);
  assert_eq!(step.plain, payload);
  decoder.finish()?;
  println!("aws-chunked decoded {} bytes", step.plain.len());

  Ok(())
}
