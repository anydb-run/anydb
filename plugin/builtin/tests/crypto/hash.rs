//! Message digest and HMAC checks for the `pgcrypto` plugin.

use anydb_plugin::PgCryptoPlugin;
use anydb_plugin_core::LocalPluginCallCtx;

use super::{as_raw, eval, hex, raw, registry, text};

#[test]
fn digest_accepts_text_then_bytea_and_known_vector() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let sha256 = as_raw(
    eval(
      &registry,
      "digest",
      &[text("abc"), text("sha256")],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(
    hex(&sha256),
    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
  );

  let sha1 = as_raw(eval(&registry, "digest", &[text("abc"), text("sha1")], &mut host).unwrap());
  assert_eq!(hex(&sha1), "a9993e364706816aba3e25717850c26c9cd0d89d");

  let md5 = as_raw(eval(&registry, "digest", &[text("abc"), text("md5")], &mut host).unwrap());
  assert_eq!(hex(&md5), "900150983cd24fb0d6963f7d28e17f72");

  let bytea_digest = as_raw(
    eval(
      &registry,
      "digest",
      &[raw(&[1, 2, 3]), text("sha256")],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(bytea_digest.len(), 32);
}

#[test]
fn hmac_accepts_text_and_bytea_input() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let from_text = as_raw(
    eval(
      &registry,
      "hmac",
      &[text("data"), text("key"), text("sha256")],
      &mut host,
    )
    .unwrap(),
  );
  let from_bytea = as_raw(
    eval(
      &registry,
      "hmac",
      &[raw(b"data"), raw(b"key"), text("sha256")],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(from_text, from_bytea);
  assert_eq!(from_text.len(), 32);

  let sha1 = as_raw(
    eval(
      &registry,
      "hmac",
      &[raw(b"data"), raw(b"key"), text("sha1")],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(sha1.len(), 20);
}

#[test]
fn digest_and_hmac_cover_sha2_family() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let digest_case_li = [
    (
      "sha224",
      "23097d223405d8228642a477bda255b32aadbce4bda0b3f7e36c9da7",
    ),
    (
      "sha384",
      "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7",
    ),
    (
      "sha512",
      "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f",
    ),
  ];
  for (algorithm, expected) in digest_case_li {
    let digest = as_raw(
      eval(
        &registry,
        "digest",
        &[text("abc"), text(algorithm)],
        &mut host,
      )
      .unwrap(),
    );
    assert_eq!(hex(&digest), expected, "{algorithm}");
  }

  // RFC 4231 test cases 1, 2 and 6 cover a full block, a short key and a
  // key longer than every SHA-2 block size.
  let case1_key = [0x0b_u8; 20];
  let case6_key = [0xaa_u8; 131];
  let hmac_case_li: [(&[u8], &[u8], &str, &str); 12] = [
    (
      case1_key.as_slice(),
      b"Hi There".as_slice(),
      "sha224",
      "896fb1128abbdf196832107cd49df33f47b4b1169912ba4f53684b22",
    ),
    (
      case1_key.as_slice(),
      b"Hi There".as_slice(),
      "sha256",
      "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
    ),
    (
      case1_key.as_slice(),
      b"Hi There".as_slice(),
      "sha384",
      "afd03944d84895626b0825f4ab46907f15f9dadbe4101ec682aa034c7cebc59cfaea9ea9076ede7f4af152e8b2fa9cb6",
    ),
    (
      case1_key.as_slice(),
      b"Hi There".as_slice(),
      "sha512",
      "87aa7cdea5ef619d4ff0b4241a1d6cb02379f4e2ce4ec2787ad0b30545e17cdedaa833b7d6b8a702038b274eaea3f4e4be9d914eeb61f1702e696c203a126854",
    ),
    (
      b"Jefe".as_slice(),
      b"what do ya want for nothing?".as_slice(),
      "sha224",
      "a30e01098bc6dbbf45690f3a7e9e6d0f8bbea2a39e6148008fd05e44",
    ),
    (
      b"Jefe".as_slice(),
      b"what do ya want for nothing?".as_slice(),
      "sha256",
      "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
    ),
    (
      b"Jefe".as_slice(),
      b"what do ya want for nothing?".as_slice(),
      "sha384",
      "af45d2e376484031617f78d2b58a6b1b9c7ef464f5a01b47e42ec3736322445e8e2240ca5e69e2c78b3239ecfab21649",
    ),
    (
      b"Jefe".as_slice(),
      b"what do ya want for nothing?".as_slice(),
      "sha512",
      "164b7a7bfcf819e2e395fbe73b56e0a387bd64222e831fd610270cd7ea2505549758bf75c05a994a6d034f65f8f0e6fdcaeab1a34d4a6b4b636e070a38bce737",
    ),
    (
      case6_key.as_slice(),
      b"Test Using Larger Than Block-Size Key - Hash Key First".as_slice(),
      "sha224",
      "95e9a0db962095adaebe9b2d6f0dbce2d499f112f2d2b7273fa6870e",
    ),
    (
      case6_key.as_slice(),
      b"Test Using Larger Than Block-Size Key - Hash Key First".as_slice(),
      "sha256",
      "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
    ),
    (
      case6_key.as_slice(),
      b"Test Using Larger Than Block-Size Key - Hash Key First".as_slice(),
      "sha384",
      "4ece084485813e9088d2c63a041bc5b44f9ef1012a2b588f3cd11f05033ac4c60c2ef6ab4030fe8296248df163f44952",
    ),
    (
      case6_key.as_slice(),
      b"Test Using Larger Than Block-Size Key - Hash Key First".as_slice(),
      "sha512",
      "80b24263c7c1a3ebb71493c1dd7be8b49b46d1f41b4aeec1121b013783f8f3526b56d037e05f2598bd0fd2215d6a1e5295e64f73f63f0aec8b915a985d786598",
    ),
  ];
  for (key, data, algorithm, expected) in hmac_case_li {
    let mac = as_raw(
      eval(
        &registry,
        "hmac",
        &[raw(data), raw(key), text(algorithm)],
        &mut host,
      )
      .unwrap(),
    );
    assert_eq!(hex(&mac), expected, "{algorithm}");
  }
}

#[test]
fn hmac_md5_matches_the_rfc_2202_vector() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let value = as_raw(
    eval(
      &registry,
      "hmac",
      &[
        raw(b"The quick brown fox jumps over the lazy dog"),
        raw(b"key"),
        text("md5"),
      ],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(hex(&value), "80070713463e7749b90c2dc24911e275");
}
