//! Tests for redacted `Debug` formatting and zeroize-on-drop semantics of
//! [`PrivateKey`] and [`CertBundle`].

use std::rc::Rc;

use hio_cert_trait::{CertBundle, CertChain, PrivateKey};

#[test]
fn debug_output_redacts_private_key_bytes_for_all_variants() {
  let pem_secret = "-----BEGIN PRIVATE KEY-----\nTOPSECRETPEMKEY\n-----END PRIVATE KEY-----";
  let pem_bundle = CertBundle::pem("CERT_CHAIN_PLACEHOLDER", pem_secret);
  let pem_dbg = format!("{pem_bundle:?}");
  assert!(!pem_dbg.contains("TOPSECRETPEMKEY"));
  assert!(pem_dbg.contains("PrivateKey::Pem(<redacted"));
  assert!(pem_dbg.contains(&format!("{} bytes>)", pem_secret.len())));

  let der_secret = [0xA5_u8, 0x5A, 0xDE, 0xAD, 0xBE, 0xEF];
  let der_bundle = CertBundle::der(vec![b"LEAF".to_vec().into_boxed_slice()], der_secret);
  let der_dbg = format!("{der_bundle:?}");
  assert!(!der_dbg.contains("165"));
  assert!(!der_dbg.contains("222"));
  assert!(der_dbg.contains("PrivateKey::Der(<redacted 6 bytes>)"));

  let shared_rc: Rc<[u8]> = Rc::from([0x11_u8, 0x22, 0x33, 0x44, 0x55]);
  let shared_bundle = CertBundle::shared_der(vec![], Rc::clone(&shared_rc));
  let shared_dbg = format!("{shared_bundle:?}");
  assert!(!shared_dbg.contains("17"));
  assert!(!shared_dbg.contains("68"));
  assert!(shared_dbg.contains("PrivateKey::SharedDer(<redacted 5 bytes>)"));
}

#[test]
fn cert_bundle_zeroize_clears_key_field_and_preserves_chain() {
  let secret = vec![0x5A_u8, 0xA5, 0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02];
  let secret_dbg = format!("{secret:?}");
  let mut bundle = CertBundle::der(vec![b"LEAF".to_vec().into_boxed_slice()], secret);

  let before = format!("{bundle:?}");
  assert!(!before.contains(&secret_dbg));
  assert!(before.contains("PrivateKey::Der(<redacted 8 bytes>)"));

  bundle.zeroize();
  assert!(matches!(
    &bundle.key,
    PrivateKey::Der(buf) if buf.iter().all(|&byte| byte == 0)
  ));
  assert!(matches!(
    &bundle.chain,
    CertChain::Der(chain) if chain.len() == 1 && chain[0].as_ref() == b"LEAF".as_slice()
  ));

  // The wiped key keeps the same redacted shape, so later logs stay safe.
  let after = format!("{bundle:?}");
  assert!(!after.contains(&secret_dbg));
  assert!(after.contains("PrivateKey::Der(<redacted 8 bytes>)"));
  drop(bundle);
}

#[test]
fn zeroize_clears_owned_key_buffers_before_drop() {
  let mut pem_key = PrivateKey::Pem("SECRET_PEM_MATERIAL".into());
  pem_key.zeroize();
  assert!(matches!(
    &pem_key,
    PrivateKey::Pem(buf) if buf.as_bytes().iter().all(|&byte| byte == 0)
  ));
  drop(pem_key);

  let mut der_key = PrivateKey::Der(Box::from([0xCA_u8, 0xFE, 0xBA, 0xBE]));
  der_key.zeroize();
  assert!(matches!(
    &der_key,
    PrivateKey::Der(buf) if buf.iter().all(|&byte| byte == 0)
  ));
  drop(der_key);

  // SharedDer must not wipe bytes while another Rc clone is live, and must
  // wipe once the handle becomes unique.
  let original: Rc<[u8]> = Rc::from([0x77_u8, 0x88, 0x99]);
  let mut shared_key = PrivateKey::SharedDer(Rc::clone(&original));
  shared_key.zeroize();
  assert_eq!(&*original, &[0x77_u8, 0x88, 0x99]);

  drop(original);
  shared_key.zeroize();
  assert!(matches!(
    &shared_key,
    PrivateKey::SharedDer(buf) if buf.iter().all(|&byte| byte == 0)
  ));
  drop(shared_key);
}
