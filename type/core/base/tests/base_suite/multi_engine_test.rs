//! Integration tests for shared multi-engine primitives in `anydb_base`.

use anydb_base::{AuthCredential, CredentialKind, RawUsageDelta};

#[test]
fn credential_debug_never_leaks_secret_byte() {
  let secret = b"top_secret_verifier_payload".to_vec();
  let cred = AuthCredential::ScramSha256(secret);
  assert_ne!(cred.kind(), CredentialKind::None);
  assert_eq!(cred.kind(), CredentialKind::ScramSha256);
  let dbg = format!("{cred:?}");
  assert!(!dbg.contains("top_secret_verifier_payload"));
  assert!(dbg.contains("ScramSha256"));
}

#[test]
fn raw_usage_delta_accumulates_scalar_counters() {
  let mut a = RawUsageDelta::new(10, 4, 2048);
  assert!(!a.is_zero());
  a.add(RawUsageDelta::new(1, 2, -512));
  assert_eq!(a.read_row_cnt, 11);
  assert_eq!(a.write_row_cnt, 6);
  assert_eq!(a.storage_byte_delta, 1536);
}
