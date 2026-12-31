use std::error::Error as StdError;

use chunk_aead::{
  AeadAlg, Error, SECRET_FORMAT_VER, SECRET_HDR_LEN, SECRET_MAGIC, SECRET_OVERHEAD, SecretHeader,
  SecretScope, open_secret, open_secret_into, open_secret_with, peek_secret_key_ver, seal_secret,
  seal_secret_into, seal_secret_with_alg,
};

#[test]
fn round_trip_and_aad_scope_isolation() -> Result<(), Box<dyn StdError>> {
  let master = [0x42_u8; 32];
  let scope = SecretScope::with_str(101, 56, "mail.example.org");
  let plain = b"-----BEGIN PRIVATE KEY-----\nsecret\n-----END PRIVATE KEY-----\n";

  let sealed_a = seal_secret(&master, 1, scope, plain)?;
  let sealed_b = seal_secret(&master, 1, scope, plain)?;
  assert_eq!(sealed_a.len(), SECRET_OVERHEAD + plain.len());
  // Fresh random nonce guarantees distinct ciphertexts for identical plaintexts.
  assert_ne!(sealed_a, sealed_b);
  assert_eq!(&sealed_a[..4], SECRET_MAGIC);
  assert_eq!(sealed_a[4], SECRET_FORMAT_VER);
  assert_eq!(peek_secret_key_ver(&sealed_a), Ok(1));

  let hdr = SecretHeader::decode(&sealed_a)?;
  assert_eq!(hdr.fmt_ver, SECRET_FORMAT_VER);
  assert_eq!(hdr.alg, AeadAlg::Aes256Gcm);
  assert_eq!(hdr.key_ver, 1);

  let opened = open_secret(&master, 1, scope, &sealed_a)?;
  assert_eq!(&*opened, plain);

  // Cross-tenant, cross-table, and cross-key-name AAD tampering must fail authentication.
  let wrong_tenant = SecretScope::with_str(102, 56, "mail.example.org");
  let wrong_table = SecretScope::with_str(101, 57, "mail.example.org");
  let wrong_name = SecretScope::with_str(101, 56, "alt.example.org");
  assert_eq!(
    open_secret(&master, 1, wrong_tenant, &sealed_a),
    Err(Error::AuthFailed)
  );
  assert_eq!(
    open_secret(&master, 1, wrong_table, &sealed_a),
    Err(Error::AuthFailed)
  );
  assert_eq!(
    open_secret(&master, 1, wrong_name, &sealed_a),
    Err(Error::AuthFailed)
  );

  // Long key_name (> 256-byte stack AAD threshold) must also round-trip and enforce AAD.
  let long_name = vec![b'x'; 512];
  let long_scope = SecretScope::new(9, 77, &long_name);
  let long_sealed = seal_secret_with_alg(
    AeadAlg::ChaCha20Poly1305,
    &master,
    3,
    long_scope,
    b"worker-secret-token",
  )?;
  assert_eq!(
    &*open_secret(&master, 3, long_scope, &long_sealed)?,
    b"worker-secret-token"
  );
  let mut altered_name = long_name;
  altered_name[511] = b'y';
  assert_eq!(
    open_secret(
      &master,
      3,
      SecretScope::new(9, 77, &altered_name),
      &long_sealed
    ),
    Err(Error::AuthFailed)
  );
  Ok(())
}

#[test]
fn key_version_rotation_and_empty_secret() -> Result<(), Box<dyn StdError>> {
  let key_v1 = [0x11_u8; 32];
  let key_v2 = [0x22_u8; 32];
  let scope = SecretScope::with_str(7, 12, "dkim/default");

  let blob_v1 = seal_secret(&key_v1, 1, scope, b"dkim-key-v1")?;
  let blob_v2 = seal_secret(&key_v2, 2, scope, b"")?;

  let lookup = |ver: u32| match ver {
    1 => Some(&key_v1),
    2 => Some(&key_v2),
    _ => None,
  };

  assert_eq!(&*open_secret_with(scope, &blob_v1, lookup)?, b"dkim-key-v1");
  assert_eq!(&*open_secret_with(scope, &blob_v2, lookup)?, b"");

  // Version mismatch on direct open_secret and retired version lookup must fail cleanly.
  assert_eq!(
    open_secret(&key_v2, 2, scope, &blob_v1),
    Err(Error::UnknownKeyVersion(1))
  );
  assert_eq!(
    open_secret_with(scope, &blob_v1, |ver| (ver == 2).then_some(&key_v2)),
    Err(Error::UnknownKeyVersion(1))
  );

  // Spoofing the header key_ver byte from 1 to 2 even with key_v2 == key_v1 must fail AEAD auth.
  let mut spoofed = blob_v1.clone();
  spoofed[6..10].copy_from_slice(&2_u32.to_be_bytes());
  assert_eq!(
    open_secret_with(scope, &spoofed, |ver| (ver == 2).then_some(&key_v1)),
    Err(Error::AuthFailed)
  );
  Ok(())
}

#[test]
fn rejects_truncated_and_corrupt_envelopes() -> Result<(), Box<dyn StdError>> {
  let master = [0x33_u8; 32];
  let scope = SecretScope::with_str(1, 2, "secret");
  let mut sealed = Vec::from(b"prefix:");
  seal_secret_into(
    AeadAlg::Aes256Gcm,
    &master,
    5,
    scope,
    b"payload-bytes",
    &mut sealed,
  )?;
  let env = &sealed[7..];

  // Truncation before header or inside tag/ciphertext must be rejected.
  for cut in 0..SECRET_OVERHEAD {
    assert_eq!(
      open_secret(&master, 5, scope, &env[..cut]),
      Err(Error::Truncated),
      "cut={cut}"
    );
  }
  assert_eq!(
    open_secret(&master, 5, scope, &env[..env.len() - 1]),
    Err(Error::AuthFailed)
  );

  // Bad magic, format version, and algorithm tag must return envelope/alg errors.
  let mut bad_magic = env.to_vec();
  bad_magic[0] ^= 0xff;
  assert_eq!(
    open_secret(&master, 5, scope, &bad_magic),
    Err(Error::InvalidEnvelope)
  );

  let mut bad_ver = env.to_vec();
  bad_ver[4] = 99;
  assert_eq!(
    open_secret(&master, 5, scope, &bad_ver),
    Err(Error::InvalidEnvelope)
  );

  let mut bad_alg = env.to_vec();
  bad_alg[5] = 0x7f;
  assert_eq!(
    open_secret(&master, 5, scope, &bad_alg),
    Err(Error::UnknownAlgorithm(0x7f))
  );

  // Corrupting nonce, ciphertext, or tag must wipe output and return AuthFailed.
  for idx in [10, SECRET_HDR_LEN, env.len() - 1] {
    let mut corrupt = env.to_vec();
    corrupt[idx] ^= 0x01;
    let mut out = vec![0xaa; 4];
    assert_eq!(
      open_secret_into(scope, &corrupt, &mut out, |ver| (ver == 5)
        .then_some(&master)),
      Err(Error::AuthFailed)
    );
    assert_eq!(out, vec![0xaa; 4]);
  }
  Ok(())
}
