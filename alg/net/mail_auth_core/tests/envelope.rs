use mail_auth_core::{
  DKIM_AAD_LEN, DkimAlg, DkimKeyring, Error, RsaKeyPair, Zeroizing, dkim_aad,
  dkim_txt_value_from_secret, ed25519_from_seed, open_dkim_secret, seal_dkim_secret,
};

const MASTER_V1: [u8; 32] = [0x11; 32];
const MASTER_V2: [u8; 32] = [0x22; 32];
const MASTER_V3: [u8; 32] = [0x33; 32];

#[test]
fn empty_and_missing_key_versions_return_none_without_fallback() {
  let empty = DkimKeyring::new();
  assert_eq!(empty.active_ver(), None);
  assert_eq!(empty.get(0), None);
  assert_eq!(empty.get(1), None);

  let mut ring = DkimKeyring::with_key(2, MASTER_V2);
  assert_eq!(ring.active_ver(), Some(2));
  assert_eq!(ring.get(1), None);
  assert_eq!(ring.get(2), Some(&MASTER_V2));

  // Inserting an older key version keeps the highest active version.
  ring.insert(1, MASTER_V1);
  assert_eq!(ring.active_ver(), Some(2));
  assert_eq!(ring.get(1), Some(&MASTER_V1));
  assert_eq!(ring.get(2), Some(&MASTER_V2));

  // Replacing an existing version updates its key material in place.
  ring.insert(1, MASTER_V3);
  assert_eq!(ring.get(1), Some(&MASTER_V3));
}

#[test]
fn keyring_rotation_supports_u32_versions_and_debug_hides_key_material() {
  let secret_bytes = [0xab; 32];
  let mut ring = DkimKeyring::with_key(1, secret_bytes);

  let high_ver = 300_u32;
  ring.insert(high_ver, MASTER_V2);
  assert_eq!(ring.active_ver(), Some(high_ver));
  assert_eq!(ring.get(1), Some(&secret_bytes));
  assert_eq!(ring.get(high_ver), Some(&MASTER_V2));

  let dbg = format!("{ring:?}");
  assert!(dbg.contains("active_ver"));
  assert!(dbg.contains("300"));
  assert!(!dbg.contains("171"));
  assert!(!dbg.contains("ab"));
}

#[test]
fn dkim_aad_encodes_all_domain_and_version_fields_big_endian() {
  let aad = dkim_aad(7, 42, 1, 9, 300);
  assert_eq!(aad.len(), DKIM_AAD_LEN);
  assert_eq!(&aad[0..8], &7_u64.to_be_bytes());
  assert_eq!(&aad[8..16], &42_u64.to_be_bytes());
  assert_eq!(aad[16], 1);
  assert_eq!(&aad[17..25], &9_u64.to_be_bytes());
  assert_eq!(&aad[25..29], &300_u32.to_be_bytes());

  assert_ne!(aad, dkim_aad(8, 42, 1, 9, 300));
  assert_ne!(aad, dkim_aad(7, 43, 1, 9, 300));
  assert_ne!(aad, dkim_aad(7, 42, 0, 9, 300));
  assert_ne!(aad, dkim_aad(7, 42, 1, 10, 300));
  assert_ne!(aad, dkim_aad(7, 42, 1, 9, 301));
}

#[test]
fn dkim_secret_seal_open_binds_tenant_kek_ver_and_aad() {
  let ring = DkimKeyring::with_key(2, MASTER_V2);
  let aad = dkim_aad(11, 22, 0, 1, 2);
  let secret: Zeroizing<Vec<u8>> = Zeroizing::new(vec![0x5a; 32]);

  let sealed = seal_dkim_secret(&ring, 11, 7, 2, &aad, &secret).expect("seal secret");
  let opened = open_dkim_secret(&ring, 11, 7, 2, &aad, &sealed).expect("open secret");
  assert_eq!(opened.as_slice(), secret.as_slice());

  assert!(matches!(
    open_dkim_secret(&ring, 12, 7, 2, &aad, &sealed),
    Err(Error::Crypto(_))
  ));
  assert!(matches!(
    open_dkim_secret(&ring, 11, 8, 2, &aad, &sealed),
    Err(Error::Crypto(_))
  ));
  assert!(matches!(
    open_dkim_secret(&ring, 11, 7, 1, &aad, &sealed),
    Err(Error::Crypto(_))
  ));
  let wrong_aad = dkim_aad(11, 22, 1, 1, 2);
  assert!(matches!(
    open_dkim_secret(&ring, 11, 7, 2, &wrong_aad, &sealed),
    Err(Error::Crypto(_))
  ));
}

#[test]
fn dkim_txt_value_from_secret_supports_rsa_ed25519_and_rejects_invalid() {
  let rsa = RsaKeyPair::from_seed([0x41; 32]).expect("deterministic rsa");
  let pq = rsa.to_pq_bytes().expect("pq");
  let rsa_txt =
    dkim_txt_value_from_secret(DkimAlg::Rsa2048Sha256 as u8, &pq).expect("rsa dkim txt");
  assert_eq!(rsa_txt, rsa.dkim_txt_value().expect("expected rsa txt"));

  let seed = [0x39; 32];
  let ed_txt =
    dkim_txt_value_from_secret(DkimAlg::Ed25519Sha256 as u8, &seed).expect("ed25519 dkim txt");
  assert_eq!(ed_txt, ed25519_from_seed(&seed).dkim_txt_value());

  assert!(matches!(
    dkim_txt_value_from_secret(99, &seed),
    Err(Error::UnsupportedAlg)
  ));
  assert!(matches!(
    dkim_txt_value_from_secret(DkimAlg::Ed25519Sha256 as u8, &[1, 2, 3]),
    Err(Error::InvalidKeySize)
  ));
}
