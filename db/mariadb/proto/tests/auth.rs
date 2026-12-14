use anydb_base::AuthCredential;
use anydb_mariadb_proto::{
  AUTH_CACHING_SHA2_PASSWORD, AUTH_CLIENT_ED25519, AUTH_MYSQL_NATIVE_PASSWORD, AuthPlugin,
  CACHING_SHA2_SCRAMBLE_LEN, ED25519_SCRAMBLE_LEN, Error, NATIVE_SCRAMBLE_LEN,
  caching_sha2_password, mysql_native_password, sha1_digest, sha256_digest, sha512_digest,
  verify_caching_sha2_password, verify_client_ed25519, verify_credential, verify_native_password,
};

fn from_hex(text: &str) -> Vec<u8> {
  text
    .as_bytes()
    .as_chunks::<2>()
    .0
    .iter()
    .map(|pair| {
      let high = char::from(pair[0]).to_digit(16).expect("hex digit") as u8;
      let low = char::from(pair[1]).to_digit(16).expect("hex digit") as u8;
      (high << 4) | low
    })
    .collect()
}

fn array20(text: &str) -> [u8; 20] {
  let mut out = [0_u8; 20];
  out.copy_from_slice(&from_hex(text));
  out
}

fn array32(text: &str) -> [u8; 32] {
  let mut out = [0_u8; 32];
  out.copy_from_slice(&from_hex(text));
  out
}

fn array64(text: &str) -> [u8; 64] {
  let mut out = [0_u8; 64];
  out.copy_from_slice(&from_hex(text));
  out
}

#[test]
fn sha1_matches_rfc_3174_vector() {
  assert_eq!(
    sha1_digest(b"abc").as_slice(),
    from_hex("a9993e364706816aba3e25717850c26c9cd0d89d")
  );
  assert_eq!(
    sha1_digest(b"").as_slice(),
    from_hex("da39a3ee5e6b4b0d3255bfef95601890afd80709")
  );
  assert_eq!(
    sha1_digest(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq").as_slice(),
    from_hex("84983e441c3bd26ebaae4aa1f95129e5e54670f1")
  );
  assert_eq!(
    sha1_digest(&vec![b'a'; 1000]).as_slice(),
    from_hex("291e9a6c66994949b57ba5e650361e98fc36b1ba")
  );
}

#[test]
fn sha256_matches_fips_vector() {
  assert_eq!(
    sha256_digest(b"abc").as_slice(),
    from_hex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
  );
  assert_eq!(
    sha256_digest(b"").as_slice(),
    from_hex("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
  );
  assert_eq!(
    sha256_digest(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq").as_slice(),
    from_hex("248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1")
  );
  assert_eq!(
    sha256_digest(&vec![b'a'; 1000]).as_slice(),
    from_hex("41edece42d63e8d9bf515a9ba6932e1c20cbc9f5a5d134645adb5db1b9737ea3")
  );
}

#[test]
fn sha512_matches_fips_vector() {
  assert_eq!(
    sha512_digest(b"abc").as_slice(),
    from_hex(
      "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a\
       2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f"
    )
  );
  assert_eq!(
    sha512_digest(b"").as_slice(),
    from_hex(
      "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce\
       47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e"
    )
  );
  assert_eq!(
    sha512_digest(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq").as_slice(),
    from_hex(
      "204a8fc6dda82f0a0ced7beb8e08a41657c16ef468b228a8279be331a703c335\
       96fd15c13b1b07f9aa1d3bea57789ca031ad85c7a71dd70354ec631238ca3445"
    )
  );
  assert_eq!(
    sha512_digest(&vec![b'a'; 1000]).as_slice(),
    from_hex(
      "67ba5535a46e3f86dbfbed8cbbaf0125c76ed549ff8b0b9e03e0c88cf90fa634\
       fa7b12b47d77b694de488ace8d9a65967dc96df599727d3292a8d9d447709c97"
    )
  );
}

#[test]
fn native_password_matches_the_reference_vector() {
  let scramble = b"0123456789abcdefghij";
  let stage2 = array20("14e65567abdb5135d0cfd9a70b3032c179a49ee7");
  let token = mysql_native_password(b"secret", scramble);
  assert_eq!(
    token.as_slice(),
    from_hex("f5cac3f3b3df2133feb57db682c71e6ed433a988")
  );
  assert!(verify_native_password(&stage2, scramble, &token));
  assert!(!verify_native_password(
    &stage2,
    scramble,
    &mysql_native_password(b"wrong", scramble)
  ));
  assert!(!verify_native_password(&stage2, scramble, &token[..19]));
}

#[test]
fn caching_sha2_matches_the_reference_vector() {
  let scramble = b"0123456789abcdefghij";
  let stage2 = array32("3881219d087dd9c634373fd33dfa33a2cb6bfc6c520b64b8bb60ef2ceb534ae7");
  let token = caching_sha2_password(b"secret", scramble);
  assert_eq!(
    token.as_slice(),
    from_hex("7e4adda2f2d5ef09b4147518becb0cee2939376203650a8c2bb2815959364bd0")
  );
  assert!(verify_caching_sha2_password(&stage2, scramble, &token));
  assert!(!verify_caching_sha2_password(
    &stage2,
    scramble,
    &caching_sha2_password(b"wrong", scramble)
  ));
  assert!(!verify_caching_sha2_password(
    &stage2,
    scramble,
    &token[..31]
  ));
}

#[test]
fn ed25519_matches_rfc_8032_vector() {
  let empty_public = array32("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
  let empty_signature = array64(
    "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155\
     5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
  );
  assert!(verify_client_ed25519(&empty_public, b"", &empty_signature));
  assert!(!verify_client_ed25519(
    &empty_public,
    b"x",
    &empty_signature
  ));

  let one_public = array32("3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c");
  let one_signature = array64(
    "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da\
     085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00",
  );
  assert!(verify_client_ed25519(&one_public, &[0x72], &one_signature));

  let two_public = array32("fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025");
  let two_signature = array64(
    "6291d657deec24024827e69c3abe01a30ce548a284743a445e3680d7db5ac3ac\
     18ff9b538d16f290ae67f760984dc6594a7c15e9716ed28dc027beceea1ec40a",
  );
  assert!(verify_client_ed25519(
    &two_public,
    &[0xaf, 0x82],
    &two_signature
  ));

  let mut corrupt = two_signature;
  corrupt[0] ^= 1;
  assert!(!verify_client_ed25519(&two_public, &[0xaf, 0x82], &corrupt));
}

#[test]
fn auth_plugin_name_and_length_round_trip() {
  let plugin_li = [
    (
      AuthPlugin::MysqlNativePassword,
      AUTH_MYSQL_NATIVE_PASSWORD,
      NATIVE_SCRAMBLE_LEN,
    ),
    (
      AuthPlugin::CachingSha2Password,
      AUTH_CACHING_SHA2_PASSWORD,
      CACHING_SHA2_SCRAMBLE_LEN,
    ),
    (
      AuthPlugin::ClientEd25519,
      AUTH_CLIENT_ED25519,
      ED25519_SCRAMBLE_LEN,
    ),
  ];
  for (plugin, name, len) in plugin_li {
    assert_eq!(plugin.name(), name);
    assert_eq!(plugin.scramble_len(), len);
    assert_eq!(
      AuthPlugin::from_name(name.as_bytes()).expect("plugin resolves"),
      plugin
    );
  }
  assert!(matches!(
    AuthPlugin::from_name(b"unknown_plugin"),
    Err(Error::UnknownAuthPlugin)
  ));
}

#[test]
fn auth_exchange_verifies_each_credential_kind() {
  let native_scramble = b"0123456789abcdefghij";
  let native_stage2 = array20("14e65567abdb5135d0cfd9a70b3032c179a49ee7");
  let native_token = mysql_native_password(b"secret", native_scramble);
  let native_credential = AuthCredential::MysqlNative(native_stage2);
  assert!(verify_credential(
    &native_credential,
    native_scramble,
    &native_token
  ));
  assert!(AuthPlugin::MysqlNativePassword.verify(
    &native_credential,
    native_scramble,
    &native_token
  ));
  assert!(!AuthPlugin::CachingSha2Password.verify(
    &native_credential,
    native_scramble,
    &native_token
  ));

  let caching_scramble = b"0123456789abcdefghij";
  let caching_stage2 = from_hex("3881219d087dd9c634373fd33dfa33a2cb6bfc6c520b64b8bb60ef2ceb534ae7");
  let caching_token = caching_sha2_password(b"secret", caching_scramble);
  let caching_credential = AuthCredential::CachingSha2(caching_stage2);
  assert!(verify_credential(
    &caching_credential,
    caching_scramble,
    &caching_token
  ));
  assert!(AuthPlugin::CachingSha2Password.verify(
    &caching_credential,
    caching_scramble,
    &caching_token
  ));

  let public = array32("3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c");
  let signature = array64(
    "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da\
     085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00",
  );
  let ed_credential = AuthCredential::Ed25519(public);
  assert!(verify_credential(&ed_credential, &[0x72], &signature));
  assert!(AuthPlugin::ClientEd25519.verify(&ed_credential, &[0x72], &signature));

  assert!(!verify_credential(
    &AuthCredential::None,
    native_scramble,
    &native_token
  ));
}

#[test]
fn auth_helper_rejects_mismatched_length() {
  let stage2 = array32("3881219d087dd9c634373fd33dfa33a2cb6bfc6c520b64b8bb60ef2ceb534ae7");
  assert!(!verify_caching_sha2_password(
    &stage2[..31],
    b"0123456789abcdefghij",
    &[0_u8; 32]
  ));
  let public = array32("3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c");
  assert!(!verify_client_ed25519(&public, b"", &[0_u8; 63]));
}
