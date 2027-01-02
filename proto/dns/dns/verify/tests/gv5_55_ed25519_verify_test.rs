//! Regression test for `GV5_55`: DNS verification supports Ed25519 DKIM keys.

use core::cell::RefCell;
use std::net::Ipv6Addr;

use anydb_dns_core::{DKIM_ACTIVE, DKIM_ALG_ED25519, seal_dkim_secret};
use anydb_dns_verify::{
  DkimKeyring, LookupSpi, MailVerifyCols, NoopVerifyEmitter, VerifyConfig, VerifyReq,
  dkim_public_txt_from_secret, verify_domain,
};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use byte_hex::encode_hex;
use mail_auth_core::{dkim_aad, ed25519_from_seed};

#[path = "common/schema.rs"]
mod common_schema;
use common_schema::{TestDkimKeyRow, TestMailDomainRow, block_on, register_test_mail_schemas};

#[derive(Default)]
struct FakeLookup {
  txt_li: RefCell<Vec<(String, String)>>,
  cname_li: RefCell<Vec<(String, String)>>,
  mx_li: RefCell<Vec<(String, String)>>,
}

impl FakeLookup {
  fn add_txt(&self, name: &str, value: &str) {
    self
      .txt_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), value.to_owned()));
  }

  fn set_txt(&self, name: &str, values: &[&str]) {
    let name = name.to_ascii_lowercase();
    self.txt_li.borrow_mut().retain(|(n, _)| n != &name);
    for value in values {
      self.add_txt(&name, value);
    }
  }

  fn add_cname(&self, name: &str, target: &str) {
    self
      .cname_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), target.to_owned()));
  }

  fn add_mx(&self, name: &str, exchange: &str) {
    self
      .mx_li
      .borrow_mut()
      .push((name.to_ascii_lowercase(), exchange.to_owned()));
  }
}

impl LookupSpi for FakeLookup {
  fn clear_transient_err(&self) {}

  fn take_transient_err(&self) -> bool {
    false
  }

  async fn txt(&self, name: &str) -> Vec<String> {
    let name = name.to_ascii_lowercase();
    self
      .txt_li
      .borrow()
      .iter()
      .filter(|(n, _)| n == &name)
      .map(|(_, value)| value.clone())
      .collect()
  }

  async fn cname(&self, name: &str) -> Option<String> {
    let name = name.to_ascii_lowercase();
    self
      .cname_li
      .borrow()
      .iter()
      .find(|(n, _)| n == &name)
      .map(|(_, target)| target.clone())
  }

  async fn mx(&self, name: &str) -> Vec<String> {
    let name = name.to_ascii_lowercase();
    self
      .mx_li
      .borrow()
      .iter()
      .filter(|(n, _)| n == &name)
      .map(|(_, exchange)| exchange.clone())
      .collect()
  }

  async fn aaaa(&self, _name: &str) -> Vec<Ipv6Addr> {
    Vec::new()
  }

  async fn ptr(&self, _name: &str) -> Vec<String> {
    Vec::new()
  }
}

#[test]
fn gv5_55_verify_domain_accepts_ed25519_dkim_and_rejects_mismatch() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let rel = KvRelEngine::new(kv.clone());
    register_test_mail_schemas(&rel);
    let cols = MailVerifyCols::from_catalog(&rel).expect("cols");
    let tenant_id = TenantId::new(19).expect("tenant");
    let domain_id = 707_u64;
    let verify_token = vec![0xCD_u8; 16];
    let token_hex = encode_hex(&verify_token);

    let seed = [0x61_u8; 32];
    let expected_txt = ed25519_from_seed(&seed).dkim_txt_value();
    assert_eq!(
      dkim_public_txt_from_secret(DKIM_ALG_ED25519, &seed).expect("helper"),
      expected_txt
    );

    let keyring = DkimKeyring::with_key(1, [0x77_u8; 32]);
    let aad = dkim_aad(tenant_id.get(), domain_id, 0, 1, 1);
    let enc_secret =
      seal_dkim_secret(&keyring, tenant_id.get(), 0, 1, &aad, &seed).expect("seal ed25519");

    let mut txn = rel
      .begin(
        tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin");
    TestMailDomainRow::put(
      &mut txn,
      &TestMailDomainRow {
        domain_id,
        tenant_id: tenant_id.get(),
        domain_norm: "ed-verify.example".to_owned(),
        cname_base_id: 0,
        verify_token,
        ipv4_pool_id: 1,
        preferred_host_id: None,
        user_send_enabled: true,
        user_recv_enabled: true,
        bind_mode: 3,
        dns_manage_mode: 1,
        default_forward_base_id: 0,
        daily_send_quota: 1000,
        created_ms: 1,
        updated_ms: 1,
      },
    )
    .await
    .expect("put domain");
    TestDkimKeyRow::put(
      &mut txn,
      &TestDkimKeyRow {
        domain_id,
        slot: 0,
        tenant_id: tenant_id.get(),
        alg: DKIM_ALG_ED25519,
        generation: 1,
        state: DKIM_ACTIVE,
        enc_key_ver: 1,
        enc_secret,
        promoted_ms: 10,
        retire_until_ms: 0,
      },
    )
    .await
    .expect("put dkim");
    txn.commit().await.expect("commit");

    let lookup = FakeLookup::default();
    lookup.add_txt("_anydb-verify.ed-verify.example", &token_hex);
    lookup.add_txt("_spf.ed-verify.example", "v=spf1 -all");
    lookup.add_txt("_dmarc.ed-verify.example", "v=DMARC1; p=none");
    lookup.add_mx("ed-verify.example", "mx.ed-verify.example");
    lookup.add_cname("b.ed-verify.example", "mail.ed-verify.example");
    lookup.add_cname("s1._domainkey.ed-verify.example", "dkim.ed-verify.example");
    lookup.add_txt("dkim.ed-verify.example", &expected_txt);

    let cfg = VerifyConfig {
      dkim_keyring: keyring,
      ..VerifyConfig::default()
    };
    let ok_rep = verify_domain(
      &rel,
      &cols,
      &lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id,
        domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify ok");
    assert!(ok_rep.check.dkim_s1_ok);
    assert!(ok_rep.check.send_gate_ok);

    // Mismatched Ed25519 public key fails verification cleanly.
    lookup.set_txt("dkim.ed-verify.example", &["v=DKIM1; k=ed25519; p=AAAA"]);
    let bad_rep = verify_domain(
      &rel,
      &cols,
      &lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id,
        domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("verify mismatch");
    assert!(!bad_rep.check.dkim_s1_ok);
  }));
}
