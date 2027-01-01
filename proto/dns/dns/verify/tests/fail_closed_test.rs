//! Regression tests for fail-closed `claim_global_domain`, domain normalization, and TXT decoding.

#[path = "common/mod.rs"]
mod common;

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_dns_core::GLOBAL_NAME_KIND_MAIL_DOMAIN_ID;
use anydb_dns_verify::{
  DIAG_DKIM, DIAG_MX, DIAG_OWNERSHIP, DIAG_RP, DIAG_SPF, Error, NoopVerifyEmitter, VERIFY_PENDING,
  VerifyConfig, VerifyReq, decode_txt_rrset, verify_domain,
};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTxn, static_row_aad_key};
use anydb_spi_type::{
  DatabaseId, DeadlineMs, EngineId, Epoch, HlcTs, SchemaId, TenantId, cname_slug,
};
use anydb_store::KvRelEngine;
use common::{
  FakeLookup, TestCnameBaseRow, TestMailDomainRow, TestMailDomainRowKey, block_on, fixture,
  register_test_mail_schemas,
};
use hio_dns::dns_wire::RData;

#[derive(Clone)]
struct SlugRaceKvStore {
  inner: MemKvStore,
  target_key: Vec<u8>,
  injected_val: Rc<RefCell<Option<Vec<u8>>>>,
  armed: Rc<Cell<bool>>,
  revealed: Rc<Cell<bool>>,
}

struct SlugRaceKvTxn<T> {
  inner: T,
  target_key: Vec<u8>,
  injected_val: Rc<RefCell<Option<Vec<u8>>>>,
  armed: Rc<Cell<bool>>,
  revealed: Rc<Cell<bool>>,
}

impl<T: KvTxn> KvTxn for SlugRaceKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key == self.target_key.as_slice() {
      if self.armed.replace(false) {
        self.revealed.set(true);
        return Ok(None);
      }
      if self.revealed.get()
        && let Some(val) = self.injected_val.borrow().as_ref()
      {
        return Ok(Some(val.clone()));
      }
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut out = self.inner.batch_get(key_li, deadline).await?;
    if self.revealed.get()
      && let Some(val) = self.injected_val.borrow().as_ref()
    {
      for (key, slot) in key_li.iter().zip(out.iter_mut()) {
        if *key == self.target_key.as_slice() {
          *slot = Some(val.clone());
        }
      }
    }
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for SlugRaceKvStore {
  type Txn = SlugRaceKvTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(SlugRaceKvTxn {
      inner: self.inner.begin(deadline).await?,
      target_key: self.target_key.clone(),
      injected_val: Rc::clone(&self.injected_val),
      armed: Rc::clone(&self.armed),
      revealed: Rc::clone(&self.revealed),
    })
  }
}

async fn encode_global_row_val(row: &GlobalNameRow) -> (Vec<u8>, Vec<u8>) {
  let kv = MemKvStore::new();
  let rel = KvRelEngine::new(kv.clone());
  register_test_mail_schemas(&rel);
  let mut txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      GlobalNameRow::TABLE,
    )
    .await
    .expect("begin helper");
  GlobalNameRow::put(&mut txn, row).await.expect("put helper");
  txn.commit().await.expect("commit helper");
  let key_parts = row.key();
  let phys_key = static_row_aad_key(
    GlobalNameRow::TABLE,
    key_parts.shard_key().as_slice(),
    key_parts.to_handle().as_slice(),
  )
  .expect("phys key");
  let val = kv
    .get(&phys_key, None, None)
    .await
    .expect("get encoded")
    .expect("encoded val");
  (phys_key, val)
}

#[test]
fn claim_global_domain_fails_closed_on_slug_already_exists_mismatch() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    let slug = cname_slug(fx.domain_id);
    let rival_row = GlobalNameRow {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
      engine_id: EngineId::MAIL.get(),
      name: slug.clone(),
      tenant_id: 99,
      subject_id: 777,
    };
    let (target_key, rival_val) = encode_global_row_val(&rival_row).await;

    let race_kv = SlugRaceKvStore {
      inner: fx.kv.clone(),
      target_key: target_key.clone(),
      injected_val: Rc::new(RefCell::new(Some(rival_val))),
      armed: Rc::new(Cell::new(true)),
      revealed: Rc::new(Cell::new(false)),
    };
    let race_rel = KvRelEngine::new(race_kv.clone());
    register_test_mail_schemas(&race_rel);
    let cfg = VerifyConfig::default().with_dkim_keyring(fx.keyring.clone());

    // On AlreadyExists for slug_key, re-read detects rival owner and rejects claim
    // without leaving a dangling kind=1 domain_norm claim in global_name.
    let rep = verify_domain(
      &race_rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify returns report on ownership conflict");
    assert!(!rep.check.ownership_ok);
    assert_ne!(rep.check.last_check_code & DIAG_OWNERSHIP, 0);
    assert_eq!(rep.check.send_verify_state, VERIFY_PENDING);

    let gtxn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin global check");
    assert!(
      GlobalNameRow::get(
        &gtxn,
        &GlobalNameRowKey {
          kind: 1,
          engine_id: EngineId::MAIL.get(),
          name: "example.com".to_owned(),
        },
      )
      .await
      .expect("get kind 1")
      .is_none(),
      "dangling kind=1 global claim must be rolled back when slug claim fails"
    );

    // When the raced existing slug_key row matches (tenant_id, domain_id), claim succeeds.
    let matching_row = GlobalNameRow {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
      engine_id: EngineId::MAIL.get(),
      name: slug,
      tenant_id: fx.tenant_id.get(),
      subject_id: fx.domain_id,
    };
    let (_, matching_val) = encode_global_row_val(&matching_row).await;
    *race_kv.injected_val.borrow_mut() = Some(matching_val);
    race_kv.armed.set(true);
    race_kv.revealed.set(false);
    let ok_rep = verify_domain(
      &race_rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("matching AlreadyExists succeeds");
    assert!(ok_rep.check.ownership_ok);
    assert_eq!(ok_rep.check.last_check_code, 0);
  }));
}

#[test]
fn norm_host_rejects_malformed_domains_and_decode_txt_rejects_non_utf8() {
  assert_eq!(
    decode_txt_rrset([RData::Txt(b"v=spf1 -all".to_vec())]),
    Some(vec!["v=spf1 -all".to_owned()])
  );
  assert_eq!(decode_txt_rrset([RData::Txt(vec![0xFF, 0xFE, b'a'])]), None);
  assert_eq!(
    decode_txt_rrset([
      RData::Txt(b"v=spf1 -all".to_vec()),
      RData::Txt(vec![0xFF, b'b']),
    ]),
    None
  );

  block_on(Box::pin(async {
    let fx = fixture().await;
    let slug = cname_slug(fx.domain_id);
    let cfg = VerifyConfig::default().with_dkim_keyring(fx.keyring.clone());

    let mut txn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestCnameBaseRow::TABLE,
      )
      .await
      .expect("begin base");
    TestCnameBaseRow::put(
      &mut txn,
      &TestCnameBaseRow {
        base_id: 5,
        tenant_id: fx.tenant_id.get(),
        base_domain_norm: "base.example".to_owned(),
        scope: 0,
        is_root_ptr_base: false,
        ns_verified: true,
        created_ms: 1,
        updated_ms: 1,
      },
    )
    .await
    .expect("put base");
    let mut domain = TestMailDomainRow::get(
      &txn,
      &TestMailDomainRowKey {
        tenant_id: fx.tenant_id.get(),
        domain_id: fx.domain_id,
      },
    )
    .await
    .expect("get domain")
    .expect("domain");
    domain.cname_base_id = 5;
    TestMailDomainRow::put(&mut txn, &domain)
      .await
      .expect("put domain");
    txn.commit().await.expect("commit");

    // Malformed DNS targets (empty labels `..`) must be rejected by norm_host.
    let bad_lookup = FakeLookup::new();
    bad_lookup.add_txt("_anydb-verify.example.com", &fx.token_hex);
    bad_lookup.add_cname(
      "s1._domainkey.example.com",
      &format!("s1.{slug}.dkim.base..example"),
    );
    bad_lookup.add_txt(&format!("s1.{slug}.dkim.base..example"), &fx.dkim_txt);
    bad_lookup.add_cname("b.example.com", &format!("{slug}.rp.base..example"));
    bad_lookup.add_txt("_spf.example.com", "v=spf1 include:_spf.base..example -all");
    bad_lookup.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
    bad_lookup.add_mx("example.com", "mx.base..example");

    let rep = verify_domain(
      &fx.rel,
      &fx.cols,
      &bad_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify malformed dns");
    assert!(!rep.check.dkim_s1_ok);
    assert!(!rep.check.rp_ok);
    assert!(!rep.check.spf_ok);
    assert!(!rep.check.mx_ok);
    assert_ne!(rep.check.last_check_code & DIAG_DKIM, 0);
    assert_ne!(rep.check.last_check_code & DIAG_RP, 0);
    assert_ne!(rep.check.last_check_code & DIAG_SPF, 0);
    assert_ne!(rep.check.last_check_code & DIAG_MX, 0);

    // Malformed DB domain_norm fails closed with Error::Config.
    let mut txn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestMailDomainRow::TABLE,
      )
      .await
      .expect("begin bad db");
    domain.domain_norm = "bad..example.com".to_owned();
    TestMailDomainRow::put(&mut txn, &domain)
      .await
      .expect("put bad db");
    txn.commit().await.expect("commit bad db");

    let err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect_err("malformed domain_norm must return Config error");
    assert!(matches!(
      err,
      Error::Config("invalid mail_domain domain_norm")
    ));
  }));
}
