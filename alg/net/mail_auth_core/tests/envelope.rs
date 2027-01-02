use mail_auth_core::{DKIM_AAD_LEN, DkimKeyring, dkim_aad};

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
