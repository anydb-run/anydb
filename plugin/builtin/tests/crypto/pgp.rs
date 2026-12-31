//! OpenPGP symmetric encryption, armor and key id checks for `pgcrypto`.

use anydb_plugin::PgCryptoPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, Sha1, err_sqlstate};
use hio_sync::AbortSource;

use super::{as_raw, assert_err, eval, hex, raw, registry, text};

#[test]
fn pgp_round_trip_text_and_bytea_and_reject_tampering() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let encrypted = eval(
    &registry,
    "pgp_sym_encrypt",
    &[text("hello pgcrypto"), text("pass")],
    &mut host,
  )
  .unwrap();
  let decrypted = eval(
    &registry,
    "pgp_sym_decrypt",
    &[encrypted.clone(), text("pass")],
    &mut host,
  )
  .unwrap();
  assert_eq!(decrypted, text("hello pgcrypto"));

  let mut blob = as_raw(encrypted);
  let last = blob.len() - 1;
  blob[last] ^= 0x01;
  assert!(
    eval(
      &registry,
      "pgp_sym_decrypt",
      &[raw(&blob), text("pass")],
      &mut host
    )
    .is_err()
  );

  let plain_raw = [0_u8, 1, 2, 250, 255];
  let encrypted_raw = eval(
    &registry,
    "pgp_sym_encrypt_bytea",
    &[raw(&plain_raw), text("pass")],
    &mut host,
  )
  .unwrap();
  let decrypted_raw = eval(
    &registry,
    "pgp_sym_decrypt_bytea",
    &[encrypted_raw, text("pass")],
    &mut host,
  )
  .unwrap();
  assert_eq!(as_raw(decrypted_raw), plain_raw);
  assert!(
    eval(
      &registry,
      "pgp_sym_decrypt",
      &[raw(&blob), text("wrong-pass")],
      &mut host
    )
    .is_err()
  );
}

#[test]
fn pgp_options_follow_upstream_grammar() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let mut round_trip = |option: &str, payload: &str| {
    let encrypted = eval(
      &registry,
      "pgp_sym_encrypt",
      &[text(payload), text("pass"), text(option)],
      &mut host,
    )
    .unwrap_or_else(|err| panic!("{option} rejected: {err}"));
    eval(
      &registry,
      "pgp_sym_decrypt_bytea",
      &[encrypted, text("pass"), text(option)],
      &mut host,
    )
    .unwrap_or_else(|err| panic!("{option} decrypt failed: {err}"))
  };
  for option in [
    "",
    "cipher-algo=aes",
    "cipher-algo=aes192",
    "cipher-algo=AES256",
    "cipher-algo=bf",
    "cipher-algo=blowfish",
    "cipher-algo=3des",
    "s2k-mode=0",
    "s2k-mode=1",
    "s2k-count=1024",
    "s2k-digest-algo=sha256",
    "s2k-digest-algo=md5",
    "compress-algo=1",
    "compress-algo=2",
    "compress-level=9",
    "disable-mdc=1",
    "sess-key=1",
    "cipher-algo=bf,disable-mdc=1",
    "cipher-algo=3des,disable-mdc=1",
    "cipher-algo=bf,sess-key=1",
    "cipher-algo=3des,sess-key=1",
    "convert-crlf=1",
    "unicode-mode=1",
    " cipher-algo = aes256 , s2k-count = 2048 ",
  ] {
    let plain = round_trip(option, "round trip");
    assert_eq!(as_raw(plain), b"round trip", "{option}");
  }

  let mut assert_rejected = |option: &str, message: &str| {
    let err = eval(
      &registry,
      "pgp_sym_encrypt",
      &[text("x"), text("pass"), text(option)],
      &mut host,
    )
    .expect_err("invalid option must be rejected");
    // PGP failures all surface through `px_THROW_ERROR` as `39000`.
    assert_eq!(err_sqlstate(&err), "39000", "{option}");
    assert!(
      format!("{err}").contains(message),
      "{option} reported {err}"
    );
  };
  for option in [
    "unknown-option=1",
    "s2k-mode=2",
    "s2k-mode=4",
    "s2k-count=1023",
    "s2k-count=65011713",
    "compress-algo=4",
    "compress-level=10",
    "disable-mdc=2",
    "cipher-algo=aes256,",
    "no-equals",
  ] {
    assert_rejected(option, "Illegal argument to function");
  }
  assert_rejected("cipher-algo=rot13", "Unsupported cipher algorithm");
  assert_rejected("s2k-digest-algo=sha3", "Unsupported digest algorithm");
}

#[test]
fn pgp_bf_and_3des_round_trip_with_disable_mdc_resync() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let payload = "0123456789abcdef".repeat(20);
  for option in [
    "cipher-algo=bf",
    "cipher-algo=bf,disable-mdc=1",
    "cipher-algo=3des",
    "cipher-algo=3des,disable-mdc=1",
    "cipher-algo=3des,sess-key=1",
    "cipher-algo=3des,sess-key=1,disable-mdc=1",
  ] {
    let encrypted = eval(
      &registry,
      "pgp_sym_encrypt",
      &[text(&payload), text("pass"), text(option)],
      &mut host,
    )
    .unwrap_or_else(|err| panic!("{option} encrypt: {err}"));
    let decrypted = eval(
      &registry,
      "pgp_sym_decrypt",
      &[encrypted, text("pass"), text(option)],
      &mut host,
    )
    .unwrap_or_else(|err| panic!("{option} decrypt: {err}"));
    assert_eq!(decrypted, text(&payload), "{option}");
  }
}

#[test]
fn pgp_convert_crlf_only_applies_to_text_mode() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let plain = b"a\r\nb\nc\r";
  let encrypted = eval(
    &registry,
    "pgp_sym_encrypt_bytea",
    &[raw(plain), text("pass"), text("convert-crlf=1")],
    &mut host,
  )
  .unwrap();
  let decrypted = eval(
    &registry,
    "pgp_sym_decrypt_bytea",
    &[encrypted, text("pass"), text("convert-crlf=1")],
    &mut host,
  )
  .unwrap();
  assert_eq!(as_raw(decrypted), plain.as_slice());

  let text_plain = "a\nb\nc";
  let encrypted = eval(
    &registry,
    "pgp_sym_encrypt",
    &[text(text_plain), text("pass"), text("convert-crlf=1")],
    &mut host,
  )
  .unwrap();
  let decrypted = eval(
    &registry,
    "pgp_sym_decrypt",
    &[encrypted, text("pass"), text("convert-crlf=1")],
    &mut host,
  )
  .unwrap();
  assert_eq!(decrypted, text(text_plain));
}

fn push_test_packet(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
  assert!(body.len() < 192, "test helper only encodes short bodies");
  out.push(0xc0 | tag);
  out.push(body.len() as u8);
  out.extend_from_slice(body);
}

fn rsa_public_body(algo: u8) -> Vec<u8> {
  let mut body = vec![4, 0, 0, 0, 0, algo];
  for mpi in [1_u8, 2] {
    body.extend_from_slice(&[0, 8, mpi]);
  }
  body
}

fn dsa_public_body() -> Vec<u8> {
  let mut body = vec![4, 0, 0, 0, 0, 17];
  for mpi in 1..=4_u8 {
    body.extend_from_slice(&[0, 8, mpi]);
  }
  body
}

fn expected_key_id(body: &[u8]) -> String {
  let mut hasher = Sha1::new();
  hasher.update(&[0x99]);
  hasher.update(&(body.len() as u16).to_be_bytes());
  hasher.update(body);
  let digest = hasher.finalize();
  hex(&digest[12..20]).to_ascii_uppercase()
}

#[test]
fn pgp_key_id_distinguishes_encryption_and_sign_algorithms() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let mut message = Vec::new();
  let enc_body = rsa_public_body(1);
  push_test_packet(&mut message, 6, &rsa_public_body(1));
  push_test_packet(&mut message, 14, &enc_body);
  let got = eval(&registry, "pgp_key_id", &[raw(&message)], &mut host).unwrap();
  assert_eq!(got, text(&expected_key_id(&enc_body)));

  let mut sign_only = Vec::new();
  push_test_packet(&mut sign_only, 6, &rsa_public_body(1));
  push_test_packet(&mut sign_only, 14, &rsa_public_body(3));
  assert_err(
    eval(&registry, "pgp_key_id", &[raw(&sign_only)], &mut host),
    "39000",
    "No encryption key found",
  );

  let mut dsa_message = Vec::new();
  push_test_packet(&mut dsa_message, 6, &rsa_public_body(1));
  push_test_packet(&mut dsa_message, 14, &dsa_public_body());
  push_test_packet(&mut dsa_message, 3, &[4, 7, 0, 1]);
  assert_eq!(
    eval(&registry, "pgp_key_id", &[raw(&dsa_message)], &mut host).unwrap(),
    text("SYMKEY")
  );

  let mut pubenc = Vec::new();
  push_test_packet(&mut pubenc, 1, &[3, 0, 1, 2, 3, 4, 5, 6, 7, 9]);
  assert_eq!(
    eval(&registry, "pgp_key_id", &[raw(&pubenc)], &mut host).unwrap(),
    text("0001020304050607")
  );

  let mut bad_pubenc = Vec::new();
  push_test_packet(&mut bad_pubenc, 1, &[2, 0, 1, 2, 3, 4, 5, 6, 7, 8]);
  assert_err(
    eval(&registry, "pgp_key_id", &[raw(&bad_pubenc)], &mut host),
    "39000",
    "Wrong key or corrupt data",
  );

  let mut trailing = Vec::new();
  push_test_packet(&mut trailing, 6, &rsa_public_body(1));
  trailing.push(0x00);
  assert_err(
    eval(&registry, "pgp_key_id", &[raw(&trailing)], &mut host),
    "39000",
    "Wrong key or corrupt data",
  );
}

#[test]
fn pgp_sym_encrypt_observes_host_abort() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let source = AbortSource::new();
  source.abort();
  let mut host = LocalPluginCallCtx::default().with_abort_token(source.token());
  assert_err(
    eval(
      &registry,
      "pgp_sym_encrypt",
      &[text("data"), text("pass"), text("s2k-count=65536")],
      &mut host,
    ),
    "57014",
    "canceling statement due to user request",
  );
}

#[test]
fn pgp_rejects_decompression_bomb() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let big = vec![0_u8; 16 * 1024 * 1024 + 1024];
  let encrypted = eval(
    &registry,
    "pgp_sym_encrypt_bytea",
    &[raw(&big), text("pass"), text("compress-algo=2")],
    &mut host,
  )
  .unwrap();
  assert_err(
    eval(
      &registry,
      "pgp_sym_decrypt_bytea",
      &[encrypted, text("pass")],
      &mut host,
    ),
    "39000",
    "Wrong key or corrupt data",
  );
}

#[test]
fn pgp_sym_decrypt_rejects_s2k_iteration_above_budget() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  // V4 symmetric-key session packet: AES-128, iterated-and-salted S2K over
  // SHA-1 with the largest coded count, 65011712 hashed bytes.
  let mut body = vec![4_u8, 7, 3, 2];
  body.extend_from_slice(&[0x11; 8]);
  body.push(255);
  let mut message = Vec::new();
  push_test_packet(&mut message, 3, &body);
  push_test_packet(&mut message, 18, &[1, 2, 3, 4]);
  assert_err(
    eval(
      &registry,
      "pgp_sym_decrypt_bytea",
      &[raw(&message), text("pass")],
      &mut host,
    ),
    "22023",
    "exceeds the per-core compute budget",
  );
}
