use mail_auth_core::{
  DKIM_AAD_LEN, DKIM_ENVELOPE_OVERHEAD, DKIM_NONCE_LEN, DkimKeyring, Error, dkim_aad,
  open_dkim_secret, seal_dkim_secret_with_nonce,
};

const MASTER_V1: [u8; 32] = [0x11; 32];
const MASTER_V2: [u8; 32] = [0x22; 32];
const NONCE_A: [u8; DKIM_NONCE_LEN] = [0x5a; DKIM_NONCE_LEN];

#[test]
fn empty_and_missing_key_versions_are_rejected_without_fallback() {
  let aad = dkim_aad(7, 42, 0, 1, 1);
  assert_eq!(aad.len(), DKIM_AAD_LEN);
  let plain = b"rsa-pq-secret-material-block-with-length-over-32-bytes";
  let blob = seal_dkim_secret_with_nonce(&MASTER_V1, 1, &NONCE_A, &aad, plain);
  assert_eq!(blob.len(), DKIM_ENVELOPE_OVERHEAD + plain.len());

  let empty = DkimKeyring::new();
  assert_eq!(empty.active_ver(), None);
  assert_eq!(empty.get(1), None);
  assert!(matches!(
    open_dkim_secret(&empty, 1, &aad, &blob),
    Err(Error::Crypto(_))
  ));

  let wrong_ver_ring = DkimKeyring::with_key(2, MASTER_V2);
  assert!(matches!(
    open_dkim_secret(&wrong_ver_ring, 1, &aad, &blob),
    Err(Error::Crypto(_))
  ));
  assert!(matches!(
    open_dkim_secret(&wrong_ver_ring, 2, &aad, &blob),
    Err(Error::Crypto(_))
  ));

  let mut rotated = wrong_ver_ring;
  rotated.insert(1, MASTER_V1);
  assert_eq!(rotated.active_ver(), Some(2));
  assert_eq!(open_dkim_secret(&rotated, 1, &aad, &blob).unwrap(), plain);
}

#[test]
fn every_single_bit_tamper_in_blob_or_aad_is_rejected() {
  let ring = DkimKeyring::with_key(1, MASTER_V1);
  let aad = dkim_aad(101, 202, 1, 9, 1);
  let plain = vec![0x42u8; 256];
  let blob = seal_dkim_secret_with_nonce(&MASTER_V1, 1, &NONCE_A, &aad, &plain);

  // Flip 1 bit at every byte offset of the sealed envelope (magic, version, nonce, ciphertext, tag).
  for byte_idx in 0..blob.len() {
    let mut tampered = blob.clone();
    tampered[byte_idx] ^= 0x01;
    assert!(
      matches!(
        open_dkim_secret(&ring, 1, &aad, &tampered),
        Err(Error::Crypto(_))
      ),
      "envelope tamper at byte {byte_idx} should be rejected"
    );
  }

  // Flip 1 bit at every byte offset of AAD.
  for byte_idx in 0..aad.len() {
    let mut tampered_aad = aad;
    tampered_aad[byte_idx] ^= 0x80;
    assert!(
      matches!(
        open_dkim_secret(&ring, 1, &tampered_aad, &blob),
        Err(Error::Crypto(_))
      ),
      "aad tamper at byte {byte_idx} should be rejected"
    );
  }

  // Truncated envelope must be rejected.
  assert!(matches!(
    open_dkim_secret(&ring, 1, &aad, &blob[..DKIM_ENVELOPE_OVERHEAD - 1]),
    Err(Error::Crypto(_))
  ));
}

#[test]
fn identical_aad_and_nonce_under_distinct_master_keys_differ_and_do_not_cross_open() {
  let aad = dkim_aad(99, 88, 0, 3, 1);
  let plain = b"ed25519-seed-32-bytes-0123456789";

  let blob1 = seal_dkim_secret_with_nonce(&MASTER_V1, 1, &NONCE_A, &aad, plain);
  let blob2 = seal_dkim_secret_with_nonce(&MASTER_V2, 1, &NONCE_A, &aad, plain);
  assert_ne!(blob1, blob2);

  let ring1 = DkimKeyring::with_key(1, MASTER_V1);
  let ring2 = DkimKeyring::with_key(1, MASTER_V2);
  assert_eq!(open_dkim_secret(&ring1, 1, &aad, &blob1).unwrap(), plain);
  assert_eq!(open_dkim_secret(&ring2, 1, &aad, &blob2).unwrap(), plain);
  assert!(matches!(
    open_dkim_secret(&ring2, 1, &aad, &blob1),
    Err(Error::Crypto(_))
  ));
  assert!(matches!(
    open_dkim_secret(&ring1, 1, &aad, &blob2),
    Err(Error::Crypto(_))
  ));
}

#[test]
fn keyring_rotation_keeps_old_blobs_readable_and_debug_hides_key_material() {
  let secret_bytes = [0xab; 32];
  let mut ring = DkimKeyring::with_key(1, secret_bytes);
  let aad_v1 = dkim_aad(1, 2, 0, 1, 1);
  let blob_v1 = seal_dkim_secret_with_nonce(&secret_bytes, 1, &NONCE_A, &aad_v1, b"slot0");

  ring.insert(2, MASTER_V2);
  assert_eq!(ring.active_ver(), Some(2));
  let aad_v2 = dkim_aad(1, 2, 1, 2, 2);
  let blob_v2 = seal_dkim_secret_with_nonce(&MASTER_V2, 2, &NONCE_A, &aad_v2, b"slot1");

  assert_eq!(
    open_dkim_secret(&ring, 1, &aad_v1, &blob_v1).unwrap(),
    b"slot0"
  );
  assert_eq!(
    open_dkim_secret(&ring, 2, &aad_v2, &blob_v2).unwrap(),
    b"slot1"
  );

  let dbg = format!("{ring:?}");
  assert!(dbg.contains("active_ver"));
  assert!(!dbg.contains("171"));
  assert!(!dbg.contains("ab"));
}

#[cfg(feature = "send")]
#[test]
fn send_feature_seal_generates_fresh_nonces_and_rejects_missing_version() {
  use mail_auth_core::seal_dkim_secret;

  let mut ring = DkimKeyring::new();
  ring.insert(3, MASTER_V1);
  let aad = dkim_aad(5, 6, 0, 1, 3);
  let plain = b"dkim-secret-roundtrip";

  assert!(matches!(
    seal_dkim_secret(&ring, 99, &aad, plain),
    Err(Error::Crypto(_))
  ));

  let c1 = seal_dkim_secret(&ring, 3, &aad, plain).unwrap();
  let c2 = seal_dkim_secret(&ring, 3, &aad, plain).unwrap();
  assert_ne!(c1, c2);
  assert_eq!(open_dkim_secret(&ring, 3, &aad, &c1).unwrap(), plain);
  assert_eq!(open_dkim_secret(&ring, 3, &aad, &c2).unwrap(), plain);
}
