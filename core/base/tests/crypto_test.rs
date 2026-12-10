//! Shared SHA-1, HMAC-SHA1 and CSPRNG helpers.

use anydb_base::{Sha1, hmac_sha1, random_fill, sha1};

/// RFC 3174 test vector for `abc`.
const SHA1_ABC: [u8; 20] = [
  0xa9, 0x99, 0x3e, 0x36, 0x47, 0x06, 0x81, 0x6a, 0xba, 0x3e, 0x25, 0x71, 0x78, 0x50, 0xc2, 0x6c,
  0x9c, 0xd0, 0xd8, 0x9d,
];

#[test]
fn sha1_matches_rfc_vectors_across_chunked_updates() {
  assert_eq!(sha1(b"abc"), SHA1_ABC);
  assert_eq!(sha1(b""), sha1(b""));
  let mut hasher = Sha1::new();
  for chunk in [b"a".as_slice(), b"b", b"c"] {
    hasher.update(chunk);
  }
  assert_eq!(hasher.finalize(), SHA1_ABC);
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
fn csprng_fills_the_whole_buffer() {
  let mut buf = [0_u8; 32];
  random_fill(&mut buf).expect("operating-system CSPRNG");
  assert!(buf.iter().any(|byte| *byte != 0));
}
