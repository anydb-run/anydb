use std::{iter, slice};

use anydb_alg_base::crc32c::crc32_ieee as crc32_hash;
use aok::{OK, Void};
use aws_sigv4::{
  ChecksumAlg, ChunkedConfig, ChunkedDecoder, EMPTY_SHA256_HEX, Error, derive_signing_key,
  hmac_sha256, sha256, sha256_hex,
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

/// Independent bit-by-bit Castagnoli CRC32C oracle for test verification.
fn crc32c(data: &[u8]) -> u32 {
  let mut crc = u32::MAX;
  for &b in data {
    crc ^= u32::from(b);
    for _ in 0..8 {
      let mask = 0u32.wrapping_sub(crc & 1);
      crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
    }
  }
  !crc
}

/// FIPS 180-4 Appendix A.1 SHA-1 digest of `b"abc"`.
const SHA1_ABC: [u8; 20] = [
  0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50, 0xc2, 0x6c,
  0x9c, 0xd0, 0xd8, 0x9d,
];

/// FIPS 180-4 Appendix A.2 two-block message.
const SHA1_TWO_BLOCK_MSG: &[u8] = b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";

/// FIPS 180-4 Appendix A.2 SHA-1 digest of [`SHA1_TWO_BLOCK_MSG`].
const SHA1_TWO_BLOCK: [u8; 20] = [
  0x84, 0x98, 0x3e, 0x44, 0x1c, 0x3b, 0xd2, 0x6e, 0xba, 0xae, 0x4a, 0xa1, 0xf9, 0x51, 0x29, 0xe5,
  0xe5, 0x46, 0x70, 0xf1,
];

/// Base64 FIPS 180-4 Appendix A.3 SHA-1 digest of one million `b'a'` bytes.
const SHA1_MILLION_A_B64: &str = "NKqXPNTE2qT2Husr260nMWU0AW8=";

/// Base64 FIPS 180-4 Appendix A.1 SHA-1 digest of `b"abc"`.
const SHA1_ABC_B64: &str = "qZk+NkcGgWq6PiVxeFDCbJzQ2J0=";

/// Tampering switches applied when building a signed-trailer wire stream.
#[derive(Clone, Copy)]
struct Tamper {
  trailer_sig: bool,
  checksum: bool,
  omit_trailer_sig: bool,
}

impl Tamper {
  const NONE: Self = Self {
    trailer_sig: false,
    checksum: false,
    omit_trailer_sig: false,
  };
}

/// Builds a signed-trailer wire stream; `sha1_digest` is only used for `ChecksumAlg::Sha1`.
fn build_signed_trailer_stream(
  chunks: &[&[u8]],
  trailer_hdrs: &[ChecksumAlg],
  sha1_digest: [u8; 20],
  tamper: Tamper,
) -> (ChunkedConfig, Vec<u8>) {
  let sk = b"chunked-test-secret";
  let date = "20261225";
  let amz_date = "20261225T120000Z";
  let scope = "20261225/us-east-1/s3/aws4_request";
  let k_signing = derive_signing_key(sk, date, "us-east-1", "s3");
  let seed_sig = sha256(b"seed-canonical-request");
  let mut prev_sig = encode_hex(&seed_sig);

  let mut wire = Vec::new();
  let mut full_body = Vec::new();
  for chunk in chunks {
    full_body.extend_from_slice(chunk);
    let sts = format!(
      "AWS4-HMAC-SHA256-PAYLOAD\n{amz_date}\n{scope}\n{prev_sig}\n{EMPTY_SHA256_HEX}\n{}",
      sha256_hex(chunk)
    );
    prev_sig = encode_hex(&hmac_sha256(&k_signing, sts.as_bytes()));
    wire.extend_from_slice(format!("{:x};chunk-signature={prev_sig}\r\n", chunk.len()).as_bytes());
    wire.extend_from_slice(chunk);
    wire.extend_from_slice(b"\r\n");
  }
  let sts0 = format!(
    "AWS4-HMAC-SHA256-PAYLOAD\n{amz_date}\n{scope}\n{prev_sig}\n{EMPTY_SHA256_HEX}\n{EMPTY_SHA256_HEX}"
  );
  prev_sig = encode_hex(&hmac_sha256(&k_signing, sts0.as_bytes()));
  wire.extend_from_slice(format!("0;chunk-signature={prev_sig}\r\n").as_bytes());

  let mut trailer_items: Vec<(String, String)> = Vec::new();
  for alg in trailer_hdrs {
    let raw_digest: Vec<u8> = if tamper.checksum {
      vec![0_u8; alg.digest_len()]
    } else {
      match alg {
        ChecksumAlg::Crc32 => crc32_hash(&full_body).to_be_bytes().to_vec(),
        ChecksumAlg::Crc32c => crc32c(&full_body).to_be_bytes().to_vec(),
        ChecksumAlg::Sha1 => sha1_digest.to_vec(),
        ChecksumAlg::Sha256 => sha256(&full_body).to_vec(),
      }
    };
    trailer_items.push((alg.header_name().to_owned(), byte_b64::encode(&raw_digest)));
  }
  trailer_items.sort_by(|a, b| a.0.cmp(&b.0));

  let mut canon = String::new();
  for (k, v) in &trailer_items {
    canon.push_str(&format!("{k}:{v}\n"));
    wire.extend_from_slice(format!("{k}:{v}\r\n").as_bytes());
  }
  let tr_sts = format!(
    "AWS4-HMAC-SHA256-TRAILER\n{amz_date}\n{scope}\n{prev_sig}\n{}",
    sha256_hex(canon.as_bytes())
  );
  let mut tr_sig = encode_hex(&hmac_sha256(&k_signing, tr_sts.as_bytes()));
  if tamper.trailer_sig {
    tr_sig = "0".repeat(64);
  }
  if !tamper.omit_trailer_sig {
    wire.extend_from_slice(format!("x-amz-trailer-signature:{tr_sig}\r\n").as_bytes());
  }
  wire.extend_from_slice(b"\r\n");

  let trailer_decl = trailer_hdrs
    .iter()
    .map(|a| a.header_name())
    .collect::<Vec<_>>()
    .join(",");
  let cfg = ChunkedConfig::signed_trailer(trailer_decl, k_signing, amz_date, scope, seed_sig);
  (cfg, wire)
}

#[test]
fn signed_trailer_multi_checksum_byte_fragmentation() -> Void {
  let chunks: [&[u8]; 3] = [b"hello ", b"aws-chunked ", b"streaming trailers!"];
  let algs = [ChecksumAlg::Crc32c, ChecksumAlg::Sha256, ChecksumAlg::Crc32];
  let (cfg, wire) = build_signed_trailer_stream(&chunks, &algs, SHA1_ABC, Tamper::NONE);

  let mut decoder = ChunkedDecoder::new(cfg)?;
  let mut decoded = Vec::new();
  let mut done = false;
  // Feed 1 byte at a time to exercise every CRLF and header boundary split.
  for byte in &wire {
    let step = decoder.push(slice::from_ref(byte))?;
    decoded.extend_from_slice(&step.plain);
    done = step.done;
  }
  assert!(done);
  assert_eq!(decoded, b"hello aws-chunked streaming trailers!");
  let trailers = decoder.finish()?;
  assert_eq!(trailers.checksum_li.len(), 3);
  assert!(trailers.get("x-amz-checksum-crc32c").is_some());
  assert!(trailers.get("x-amz-checksum-sha256").is_some());
  assert!(trailers.get("x-amz-checksum-crc32").is_some());
  OK
}

#[test]
fn signed_trailer_rejects_bad_digest_sig_and_trailing_bytes() -> Void {
  let chunks: [&[u8]; 1] = [b"payload-data"];
  let algs = [ChecksumAlg::Crc32c];

  // Tampered checksum digest.
  let (cfg_bad_ck, wire_bad_ck) = build_signed_trailer_stream(
    &chunks,
    &algs,
    SHA1_ABC,
    Tamper {
      checksum: true,
      ..Tamper::NONE
    },
  );
  let mut d1 = ChunkedDecoder::new(cfg_bad_ck)?;
  assert!(matches!(
    d1.push(&wire_bad_ck),
    Err(Error::TrailerDigestMismatch(_))
  ));

  // Tampered trailer signature.
  let (cfg_bad_sig, wire_bad_sig) = build_signed_trailer_stream(
    &chunks,
    &algs,
    SHA1_ABC,
    Tamper {
      trailer_sig: true,
      ..Tamper::NONE
    },
  );
  let mut d2 = ChunkedDecoder::new(cfg_bad_sig)?;
  assert!(matches!(
    d2.push(&wire_bad_sig),
    Err(Error::SignatureDoesNotMatch(_))
  ));

  // Missing trailer signature.
  let (cfg_no_sig, wire_no_sig) = build_signed_trailer_stream(
    &chunks,
    &algs,
    SHA1_ABC,
    Tamper {
      omit_trailer_sig: true,
      ..Tamper::NONE
    },
  );
  let mut d3 = ChunkedDecoder::new(cfg_no_sig)?;
  assert!(matches!(
    d3.push(&wire_no_sig),
    Err(Error::SignatureDoesNotMatch(_))
  ));

  // Trailing bytes after terminator.
  let (cfg_ok, mut wire_extra) =
    build_signed_trailer_stream(&chunks, &algs, SHA1_ABC, Tamper::NONE);
  wire_extra.extend_from_slice(b"junk");
  let mut d4 = ChunkedDecoder::new(cfg_ok)?;
  assert!(matches!(
    d4.push(&wire_extra),
    Err(Error::InvalidChunked(_))
  ));
  OK
}

#[test]
fn unsigned_trailer_and_adversarial_framing_guards() -> Void {
  let body = b"unsigned-trailer-payload";
  let b64 = byte_b64::encode(&crc32c(body).to_be_bytes());
  let mut wire = format!("{:x}\r\n", body.len()).into_bytes();
  wire.extend_from_slice(body);
  wire.extend_from_slice(format!("\r\n0\r\nx-amz-checksum-crc32c:{b64}\r\n\r\n").as_bytes());

  let mut dec = ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-crc32c"))?;
  let step = dec.push(&wire)?;
  assert!(step.done);
  assert_eq!(step.plain, body);
  let tr = dec.finish()?;
  assert_eq!(tr.get("x-amz-checksum-crc32c"), Some(b64.as_str()));

  // Overflow chunk lengths and invalid chunk size strings must never panic.
  for bad_hdr in [
    "ffffffffffffffff\r\nxx",
    "7fffffffffffffff\r\nxx",
    "+10\r\n",
    "\r\n",
    "xyz\r\n",
  ] {
    let mut d = ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-crc32c"))?;
    assert!(matches!(
      d.push(bad_hdr.as_bytes()),
      Err(Error::InvalidChunked(_))
    ));
  }

  // Missing zero-length terminating chunk on finish.
  let mut trunc = ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-crc32c"))?;
  let s = trunc.push(b"5\r\nhello\r\n")?;
  assert!(!s.done);
  assert_eq!(s.plain, b"hello");
  assert!(matches!(trunc.finish(), Err(Error::InvalidChunked(_))));

  // Missing/duplicate/unsupported x-amz-trailer headers rejected on construction.
  assert!(matches!(
    ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("")),
    Err(Error::InvalidChunked(_))
  ));
  assert!(matches!(
    ChunkedDecoder::new(ChunkedConfig::unsigned_trailer(
      "x-amz-checksum-crc32,x-amz-checksum-crc32"
    )),
    Err(Error::InvalidChunked(_))
  ));
  assert!(matches!(
    ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-md5")),
    Err(Error::InvalidChunked(_))
  ));
  OK
}

#[test]
fn ar91_02_ar91_03_duplicate_chunk_sig_ows_trailer_redact_and_linear_scan() -> Void {
  // 1. Duplicate chunk-signature= extension must be rejected.
  let mut dup_dec = ChunkedDecoder::new(ChunkedConfig::signed(
    [7_u8; 32],
    "20250101T000000Z",
    "20250101/us-east-1/s3/aws4_request",
    [9_u8; 32],
  ))?;
  let dup_line = format!(
    "5;chunk-signature={};chunk-signature={}\r\nhello\r\n",
    "a".repeat(64),
    "b".repeat(64)
  );
  assert!(matches!(
    dup_dec.push(dup_line.as_bytes()),
    Err(Error::InvalidChunked(_))
  ));

  // 2. ChunkedConfig Debug redacts k_signing.
  let cfg = ChunkedConfig::signed(
    [0xAB; 32],
    "20250101T000000Z",
    "20250101/us-east-1/s3/aws4_request",
    [0xCD; 32],
  );
  let dbg = format!("{cfg:?}");
  assert!(dbg.contains("[REDACTED]"));
  assert!(!dbg.contains("171, 171"));

  // 3. Trailer OWS collapsing in signed trailer matches canonicalized signature.
  let chunks: [&[u8]; 1] = [b"ows-trailer-body"];
  let (cfg_st, wire_st) =
    build_signed_trailer_stream(&chunks, &[ChecksumAlg::Crc32c], SHA1_ABC, Tamper::NONE);
  let wire_str = String::from_utf8(wire_st)?;
  let wire_ows = wire_str.replace("x-amz-checksum-crc32c:", "x-amz-checksum-crc32c:  \t ");
  let mut dec_ows = ChunkedDecoder::new(cfg_st)?;
  let step = dec_ows.push(wire_ows.as_bytes())?;
  assert!(step.done);
  assert_eq!(step.plain, b"ows-trailer-body");
  dec_ows.finish()?;

  // 4. 1-byte fragmented ~60 KiB trailer scan completes cleanly in linear time.
  let body = b"linear-trailer-scan";
  let b64 = byte_b64::encode(&crc32c(body).to_be_bytes());
  let mut dec_lin = ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-crc32c"))?;
  let mut huge_wire = format!("{:x}\r\n", body.len()).into_bytes();
  huge_wire.extend_from_slice(body);
  huge_wire.extend_from_slice(b"\r\n0\r\nx-amz-checksum-crc32c:");
  // Pad with spaces/tabs up to ~60 KiB to force ~60,000 1-byte trailer pushes without O(N^2) slowdown.
  huge_wire.extend(iter::repeat_n(b' ', 60_000));
  huge_wire.extend_from_slice(b64.as_bytes());
  huge_wire.extend_from_slice(b"\r\n\r\n");

  let mut decoded = Vec::new();
  let mut done = false;
  for byte in &huge_wire {
    let s = dec_lin.push(slice::from_ref(byte))?;
    decoded.extend_from_slice(&s.plain);
    done = s.done;
  }
  assert!(done);
  assert_eq!(decoded, body);
  let vt = dec_lin.finish()?;
  assert_eq!(vt.get("x-amz-checksum-crc32c"), Some(b64.as_str()));

  OK
}

/// Cross-checks the `x-amz-checksum-sha1` trailer against official FIPS 180-4 vectors instead of a
/// locally computed SHA-1, so a shared padding or round-constant bug cannot self-certify.
#[test]
fn sha1_trailer_matches_fips_180_4_vectors() -> Void {
  // 1. FIPS 180-4 Appendix A.1: "abc" with its published base64 digest.
  let mut dec_abc = ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-sha1"))?;
  let abc_wire = format!("3\r\nabc\r\n0\r\nx-amz-checksum-sha1:{SHA1_ABC_B64}\r\n\r\n");
  let abc_step = dec_abc.push(abc_wire.as_bytes())?;
  assert!(abc_step.done);
  assert_eq!(abc_step.plain, b"abc");
  assert_eq!(
    dec_abc.finish()?.get("x-amz-checksum-sha1"),
    Some(SHA1_ABC_B64)
  );

  // 2. FIPS 180-4 Appendix A.2: 56-byte message, which forces a two-block padding path.
  let mut dec_two = ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-sha1"))?;
  let two_b64 = byte_b64::encode(&SHA1_TWO_BLOCK);
  let mut two_wire = format!("{:x}\r\n", SHA1_TWO_BLOCK_MSG.len()).into_bytes();
  two_wire.extend_from_slice(SHA1_TWO_BLOCK_MSG);
  two_wire.extend_from_slice(format!("\r\n0\r\nx-amz-checksum-sha1:{two_b64}\r\n\r\n").as_bytes());
  let two_step = dec_two.push(&two_wire)?;
  assert!(two_step.done);
  assert_eq!(two_step.plain, SHA1_TWO_BLOCK_MSG);
  assert_eq!(
    dec_two.finish()?.get("x-amz-checksum-sha1"),
    Some(two_b64.as_str())
  );

  // 3. FIPS 180-4 Appendix A.3: one million 'a' bytes streamed in 100,000-byte chunks.
  let million_a = "a".repeat(1_000_000);
  let mut million_wire = Vec::new();
  for chunk in million_a.as_bytes().chunks(100_000) {
    million_wire.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
    million_wire.extend_from_slice(chunk);
    million_wire.extend_from_slice(b"\r\n");
  }
  million_wire
    .extend_from_slice(format!("0\r\nx-amz-checksum-sha1:{SHA1_MILLION_A_B64}\r\n\r\n").as_bytes());
  let mut dec_million =
    ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-sha1"))?;
  let mut decoded = Vec::new();
  let mut done = false;
  for part in million_wire.chunks(7_919) {
    let step = dec_million.push(part)?;
    decoded.extend_from_slice(&step.plain);
    done = step.done;
  }
  assert!(done);
  assert_eq!(decoded, million_a.as_bytes());
  assert_eq!(
    dec_million.finish()?.get("x-amz-checksum-sha1"),
    Some(SHA1_MILLION_A_B64)
  );

  // 4. Signed-trailer SHA-1 path over the official "abc" digest.
  let signed_chunks: [&[u8]; 1] = [b"abc"];
  let (cfg, wire) =
    build_signed_trailer_stream(&signed_chunks, &[ChecksumAlg::Sha1], SHA1_ABC, Tamper::NONE);
  let mut dec_signed = ChunkedDecoder::new(cfg)?;
  let signed_step = dec_signed.push(&wire)?;
  assert!(signed_step.done);
  assert_eq!(signed_step.plain, b"abc");
  assert_eq!(
    dec_signed.finish()?.get("x-amz-checksum-sha1"),
    Some(SHA1_ABC_B64)
  );

  // 5. A mismatched SHA-1 digest must be rejected.
  let mut dec_bad = ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-sha1"))?;
  let bad_wire = format!("3\r\nabc\r\n0\r\nx-amz-checksum-sha1:{two_b64}\r\n\r\n");
  assert!(matches!(
    dec_bad.push(bad_wire.as_bytes()),
    Err(Error::TrailerDigestMismatch(_))
  ));
  OK
}

#[test]
fn unsigned_trailer_crc32_ieee_standard_check_vector() -> Void {
  let payload = b"123456789";
  let expected_u32 = crc32_hash(payload);
  assert_eq!(expected_u32, 0xCBF4_3926);
  let expected_b64 = byte_b64::encode(&expected_u32.to_be_bytes());
  let wire = format!(
    "{:x}\r\n{}\r\n0\r\nx-amz-checksum-crc32:{expected_b64}\r\n\r\n",
    payload.len(),
    String::from_utf8_lossy(payload),
  );
  let mut dec = ChunkedDecoder::new(ChunkedConfig::unsigned_trailer("x-amz-checksum-crc32"))?;
  let step = dec.push(wire.as_bytes())?;
  assert!(step.done);
  assert_eq!(step.plain, payload);
  let trailers = dec.finish()?;
  assert_eq!(
    trailers.get("x-amz-checksum-crc32"),
    Some(expected_b64.as_str())
  );
  OK
}
