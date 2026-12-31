#[path = "support/salt.rs"]
mod salt;
#[path = "support/scalar_ref.rs"]
mod scalar_ref;

use aok::{OK, Void};
use drs_kdf::{
  Error, HASH_LEN, SALT_LEN, Scratch, TAG_LEN, VER_V1, VER_V1_IMHF, VER_V2, hash,
  hash_with_scratch, hash_with_ver, hash_with_ver_salt, needs_rehash, verify, verify_with_scratch,
};
use salt::SALT_A;
use scalar_ref::hash_scalar_ref;

#[ctor::ctor(unsafe)]
fn _log_init() {
  log_init::init();
}

const SALT_B: [u8; SALT_LEN] = [
  0xFF, 0xEE, 0xDD, 0xCC, 0xBB, 0xAA, 0x99, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11, 0x00,
];

#[test]
fn layout_and_determinism() -> Void {
  let mut s4k = Scratch::<4096>::new();
  let out1 = hash_with_scratch(b"secret", VER_V1, SALT_A, &mut s4k)?;
  let out2 = hash_with_scratch(b"secret", VER_V1, SALT_A, &mut s4k)?;
  assert_eq!(out1.len(), HASH_LEN);
  assert_eq!(HASH_LEN, 1 + SALT_LEN + TAG_LEN);
  assert_eq!(out1[0], VER_V1);
  assert_eq!(&out1[1..1 + SALT_LEN], &SALT_A);
  assert_eq!(out1, out2);

  let diff_salt = hash_with_scratch(b"secret", VER_V1, SALT_B, &mut s4k)?;
  assert_ne!(&out1[1 + SALT_LEN..], &diff_salt[1 + SALT_LEN..]);

  let diff_pw = hash_with_scratch(b"secret!", VER_V1, SALT_A, &mut s4k)?;
  assert_ne!(&out1[1 + SALT_LEN..], &diff_pw[1 + SALT_LEN..]);

  let diff_mode = hash_with_scratch(b"secret", VER_V1_IMHF, SALT_A, &mut s4k)?;
  assert_eq!(diff_mode[0], VER_V1_IMHF);
  assert_ne!(&out1[1 + SALT_LEN..], &diff_mode[1 + SALT_LEN..]);

  let diff_ver = hash_with_ver_salt(b"secret", VER_V2, SALT_A)?;
  assert_eq!(diff_ver[0], VER_V2);
  assert_ne!(&out1[1 + SALT_LEN..], &diff_ver[1 + SALT_LEN..]);
  OK
}

#[test]
fn verify_and_tamper() -> Void {
  let pw = b"p@ssw0rd-\xE4\xB8\xAD\xE6\x96\x87";
  let mut s4k = Scratch::<4096>::new();

  let v1 = hash_with_scratch(pw, VER_V1, SALT_A, &mut s4k)?;
  assert!(verify_with_scratch(pw, &v1, &mut s4k));
  assert!(!verify_with_scratch(b"wrong", &v1, &mut s4k));

  let imhf = hash_with_scratch(pw, VER_V1_IMHF, SALT_A, &mut s4k)?;
  assert!(verify_with_scratch(pw, &imhf, &mut s4k));
  assert!(!verify_with_scratch(b"", &imhf, &mut s4k));

  // Verify single-bit tampering is rejected across version, salt, and tag boundaries.
  for pos in [0usize, 1, 8, 16, 17, 32, 48] {
    let mut tampered = v1;
    tampered[pos] ^= 0x01;
    assert!(
      !verify_with_scratch(pw, &tampered, &mut s4k),
      "tamper at byte {pos} was accepted"
    );
  }
  OK
}

#[test]
fn verify_v2_and_rehash() -> Void {
  let mut s16k = Scratch::<16384>::new();
  let v2 = hash_with_scratch(b"pw", VER_V2, SALT_A, &mut s16k)?;
  assert!(verify_with_scratch(b"pw", &v2, &mut s16k));
  assert!(!verify_with_scratch(b"wrong", &v2, &mut s16k));
  assert!(!needs_rehash(&v2, VER_V2));
  assert!(needs_rehash(&v2, VER_V1));
  OK
}

#[test]
fn unknown_ver_and_rehash() -> Void {
  for bad in [0u8, 3u8, 0x80u8, 0xFFu8] {
    assert!(matches!(hash_with_ver(b"pw", bad), Err(Error::UnknownVer(v)) if v == bad));
    assert!(matches!(
      hash_with_ver_salt(b"pw", bad, SALT_A),
      Err(Error::UnknownVer(v)) if v == bad
    ));
    let mut fake = [0u8; HASH_LEN];
    fake[0] = bad;
    assert!(!verify(b"pw", &fake));
    assert!(needs_rehash(&fake, VER_V1));
    assert!(needs_rehash(&fake, bad));
  }

  let v1 = hash_with_ver_salt(b"pw", VER_V1, SALT_A)?;
  assert!(!needs_rehash(&v1, VER_V1));
  assert!(needs_rehash(&v1, VER_V2));
  assert!(needs_rehash(&v1, VER_V1_IMHF));
  OK
}

#[test]
fn random_salt_hash() -> Void {
  let h1 = hash(b"same-password")?;
  let h2 = hash(b"same-password")?;
  assert_eq!(h1[0], VER_V1);
  assert_eq!(h2[0], VER_V1);
  assert_ne!(h1[1..1 + SALT_LEN], h2[1..1 + SALT_LEN]);
  assert!(verify(b"same-password", &h1));
  assert!(verify(b"same-password", &h2));
  OK
}

#[test]
fn simd_matches_scalar_all_ver() -> Void {
  let case_li: [(u8, &[u8]); 4] = [
    (VER_V1, b""),
    (VER_V1, &[0x5Au8; 257]),
    (VER_V1_IMHF, b"correct horse battery staple"),
    (VER_V2, b"correct horse battery staple"),
  ];
  for (ver, pw) in case_li {
    let simd_out = hash_with_ver_salt(pw, ver, SALT_A)?;
    let scalar_out = hash_scalar_ref(pw, ver, SALT_A);
    assert_eq!(simd_out, scalar_out, "mismatch for ver={ver:#x}");
  }
  OK
}

#[test]
fn scratch_reuse_mismatch_and_zeroize() -> Void {
  let mut s4k = Scratch::<4096>::new();
  let direct = hash_with_ver_salt(b"reuse-me", VER_V1, SALT_A)?;
  let first = hash_with_scratch(b"reuse-me", VER_V1, SALT_A, &mut s4k)?;
  let second = hash_with_scratch(b"reuse-me", VER_V1, SALT_A, &mut s4k)?;
  assert_eq!(direct, first);
  assert_eq!(direct, second);
  assert!(verify_with_scratch(b"reuse-me", &first, &mut s4k));

  let imhf = hash_with_scratch(b"reuse-me", VER_V1_IMHF, SALT_A, &mut s4k)?;
  assert!(verify_with_scratch(b"reuse-me", &imhf, &mut s4k));

  // Mismatched scratch size is rejected cleanly.
  assert!(matches!(
    hash_with_scratch(b"reuse-me", VER_V2, SALT_A, &mut s4k),
    Err(Error::ScratchMismatch {
      expected: 16384,
      actual: 4096
    })
  ));
  let mut v2 = [0u8; HASH_LEN];
  v2[0] = VER_V2;
  assert!(!verify_with_scratch(b"reuse-me", &v2, &mut s4k));

  s4k.zeroize();
  let after_zeroize = hash_with_scratch(b"reuse-me", VER_V1, SALT_A, &mut s4k)?;
  assert_eq!(after_zeroize, direct);
  OK
}
