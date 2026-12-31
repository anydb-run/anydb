//! Shared SHA-1, SHA-256, HMAC, constant-time comparison and CSPRNG helpers.

use anydb_base::{
  Md5, Sha1,
  crypto::{SHA1_LEN, hmac_md5, wipe_bytes},
  ct_eq, hmac_sha1, hmac_sha256, hmac_sha256_parts, md5, random_fill, sha1, sha256,
};

/// Renders a digest as lowercase hexadecimal for the RFC 1321 vectors.
fn hex(raw: &[u8]) -> String {
  const DIGIT: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(raw.len() * 2);
  for &byte in raw {
    out.push(char::from(DIGIT[usize::from(byte >> 4)]));
    out.push(char::from(DIGIT[usize::from(byte & 0x0f)]));
  }
  out
}

#[test]
fn md5_matches_rfc_1321_vectors() {
  let case_li = [
    ("", "d41d8cd98f00b204e9800998ecf8427e"),
    ("a", "0cc175b9c0f1b6a831c399e269772661"),
    ("abc", "900150983cd24fb0d6963f7d28e17f72"),
    ("message digest", "f96b697d7cb7938d525a2f31aaf161d0"),
    (
      "abcdefghijklmnopqrstuvwxyz",
      "c3fcd3d76192e4007dfb496cca67e13b",
    ),
    (
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
      "d174ab98d277d9f5a5611c2c9f419d9f",
    ),
    (
      "12345678901234567890123456789012345678901234567890123456789012345678901234567890",
      "57edf4a22be3c955ac49da2e2107b67a",
    ),
  ];
  for (input, want) in case_li {
    assert_eq!(hex(&md5(input.as_bytes())), want, "input {input:?}");
  }
}

#[test]
fn md5_streams_across_the_block_boundary() {
  let payload = [b'a'; 120];
  let one_shot = md5(&payload);
  let mut hasher = Md5::new();
  for chunk in payload.chunks(7) {
    hasher.update(chunk);
  }
  assert_eq!(hasher.finalize(), one_shot);
}

/// RFC 3174 test vector for `abc`.
const SHA1_ABC: [u8; SHA1_LEN] = [
  0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50, 0xc2, 0x6c,
  0x9c, 0xd0, 0xd8, 0x9d,
];

/// RFC 3174 test vector for empty input.
const SHA1_EMPTY: [u8; SHA1_LEN] = [
  0xda, 0x39, 0xa3, 0xee, 0x5e, 0x6b, 0x4b, 0x0d, 0x32, 0x55, 0xbf, 0xef, 0x95, 0x60, 0x18, 0x90,
  0xaf, 0xd8, 0x07, 0x09,
];

#[test]
fn sha1_matches_rfc_vectors_across_chunked_updates() {
  assert_eq!(sha1(b"abc"), SHA1_ABC);
  assert_eq!(sha1(b""), SHA1_EMPTY);
  let mut hasher = Sha1::new();
  for chunk in [b"a".as_slice(), b"b", b"c"] {
    hasher.update(chunk);
  }
  assert_eq!(hasher.finalize(), SHA1_ABC);
}

#[test]
fn hmac_md5_matches_rfc_2202_vectors() {
  let key1 = [0x0b_u8; 16];
  assert_eq!(
    hmac_md5(&key1, b"Hi There"),
    [
      0x92, 0x94, 0x72, 0x7a, 0x36, 0x38, 0xbb, 0x1c, 0x13, 0xf4, 0x8e, 0xf8, 0x15, 0x8b, 0xfc,
      0x9d,
    ]
  );

  // Key longer than 64-byte block triggers pre-hashing.
  let key6 = [0xaa_u8; 80];
  assert_eq!(
    hmac_md5(
      &key6,
      b"Test Using Larger Than Block-Size Key - Hash Key First"
    ),
    [
      0x6b, 0x1a, 0xb7, 0xfe, 0x4b, 0xd7, 0xbf, 0x8f, 0x0b, 0x62, 0xe6, 0xce, 0x61, 0xb9, 0xd0,
      0xcd,
    ]
  );
}

#[test]
fn hmac_sha1_matches_rfc_2202_case_one() {
  let key = [0x0b_u8; 20];
  let digest = hmac_sha1(&key, b"Hi There");
  assert_eq!(
    digest,
    [
      0xb6, 0x17, 0x31, 0x86, 0x55, 0x05, 0x72, 0x64, 0xe2, 0x8b, 0xc0, 0xb6, 0xfb, 0x37, 0x8c,
      0x8e, 0xf1, 0x46, 0xbe, 0x00,
    ]
  );
}

#[test]
fn sha256_matches_the_fips_vector() {
  assert_eq!(
    sha256(b"abc"),
    [
      0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22,
      0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00,
      0x15, 0xad,
    ]
  );
}

#[test]
fn hmac_sha256_matches_rfc_4231_vectors() {
  let key1 = [0x0b_u8; 20];
  assert_eq!(
    hmac_sha256(&key1, b"Hi There"),
    [
      0xb0, 0x34, 0x4c, 0x61, 0xd8, 0xdb, 0x38, 0x53, 0x5c, 0xa8, 0xaf, 0xce, 0xaf, 0x0b, 0xf1,
      0x2b, 0x88, 0x1d, 0xc2, 0x00, 0xc9, 0x83, 0x3d, 0xa7, 0x26, 0xe9, 0x37, 0x6c, 0x2e, 0x32,
      0xcf, 0xf7,
    ]
  );

  let key6 = [0xaa_u8; 131];
  assert_eq!(
    hmac_sha256(
      &key6,
      b"Test Using Larger Than Block-Size Key - Hash Key First"
    ),
    [
      0x60, 0xe4, 0x31, 0x59, 0x1e, 0xe0, 0xb6, 0x7f, 0x0d, 0x8a, 0x26, 0xaa, 0xcb, 0xf5, 0xb7,
      0x7f, 0x8e, 0x0b, 0xc6, 0x21, 0x37, 0x28, 0xc5, 0x14, 0x05, 0x46, 0x04, 0x0f, 0x0e, 0xe3,
      0x7f, 0x54,
    ]
  );
  assert_eq!(
    hmac_sha256_parts(
      &key6,
      &[
        b"Test Using ",
        b"Larger Than Block-Size Key - ",
        b"Hash Key First"
      ]
    ),
    hmac_sha256(
      &key6,
      b"Test Using Larger Than Block-Size Key - Hash Key First"
    )
  );
  // RFC 4231 Test Case 2 ("Jefe" / "what do ya want for nothing?")
  assert_eq!(
    hmac_sha256_parts(b"Jefe", &[b"what do ya ", b"want for nothing?"]),
    [
      0x5b, 0xdc, 0xc1, 0x46, 0xbf, 0x60, 0x75, 0x4e, 0x6a, 0x04, 0x24, 0x26, 0x08, 0x95, 0x75,
      0xc7, 0x5a, 0x00, 0x3f, 0x08, 0x9d, 0x27, 0x39, 0x83, 0x9d, 0xec, 0x58, 0xb9, 0x64, 0xec,
      0x38, 0x43,
    ]
  );
  // Exact 64-byte block-size boundary and empty key
  let exact_block_key = [0x42_u8; 64];
  assert_eq!(
    hmac_sha256_parts(&exact_block_key, &[b"a", b"bc"]),
    hmac_sha256(&exact_block_key, b"abc")
  );
  assert_eq!(
    hmac_sha256_parts(&[], &[b"abc"]),
    [
      0xfd, 0x7a, 0xdb, 0x15, 0x2c, 0x05, 0xef, 0x80, 0xdc, 0xcf, 0x50, 0xa1, 0xfa, 0x4c, 0x05,
      0xd5, 0xa3, 0xec, 0x6d, 0xa9, 0x55, 0x75, 0xfc, 0x31, 0x2a, 0xe7, 0xc5, 0xd0, 0x91, 0x83,
      0x63, 0x51,
    ]
  );
}

#[test]
fn ct_eq_compares_content_and_width() {
  assert!(ct_eq(b"secret", b"secret"));
  assert!(!ct_eq(b"secret", b"secreu"));
  assert!(!ct_eq(b"secret", b"secre"));
  assert!(ct_eq(b"", b""));
}

#[test]
fn csprng_fills_distinct_nonzero_draws() {
  let mut buf1 = [0_u8; 32];
  let mut buf2 = [0_u8; 32];
  random_fill(&mut buf1).expect("operating-system CSPRNG");
  random_fill(&mut buf2).expect("operating-system CSPRNG");
  assert!(buf1.iter().any(|byte| *byte != 0));
  assert_ne!(buf1, buf2);
}

#[test]
fn wipe_bytes_zeroes_secret_buffer() {
  let mut secret = [0xa5_u8; 64];
  wipe_bytes(&mut secret);
  assert_eq!(secret, [0_u8; 64]);
}
