//! Regression tests for `GV5_58` (bounded paginated `cascade_purge_tenant`)
//! and `GV5_55` (`dns/core` algorithm-aware DKIM secret decryption).

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_dns_core::{
  DKIM_ALG_ED25519, DKIM_ALG_RSA2048, DkimOpenReq, DnsPlane, Error, RecordReq,
  decrypt_dkim_txt_value, dkim_txt_value_from_secret, open_dkim_secret, seal_dkim_secret,
};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, TenantId};
use mail_auth_core::{DkimKeyring, RsaKeyPair, dkim_aad, ed25519_from_seed};

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[derive(Default)]
struct TxnStats {
  metering: Cell<bool>,
  commit_cnt: Cell<usize>,
  max_deletes_per_txn: Cell<usize>,
}

#[derive(Clone)]
struct BatchMeterKv {
  inner: MemKvStore,
  stats: Rc<TxnStats>,
}

impl BatchMeterKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      stats: Rc::new(TxnStats::default()),
    }
  }
}

struct BatchMeterTxn {
  inner: MemKvTxn,
  stats: Rc<TxnStats>,
  deletes: usize,
}

impl KvTxn for BatchMeterTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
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
    self.deletes = self.deletes.saturating_add(1);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.deletes = self.deletes.saturating_add(1);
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
    if self.stats.metering.get() && self.deletes > 0 {
      self.stats.commit_cnt.set(self.stats.commit_cnt.get() + 1);
      if self.deletes > self.stats.max_deletes_per_txn.get() {
        self.stats.max_deletes_per_txn.set(self.deletes);
      }
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for BatchMeterKv {
  type Txn = BatchMeterTxn;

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
    Ok(BatchMeterTxn {
      inner: self.inner.begin(deadline).await?,
      stats: Rc::clone(&self.stats),
      deletes: 0,
    })
  }
}

impl CdcSource for BatchMeterKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

#[test]
fn gv5_58_cascade_purge_deletes_in_bounded_batches_at_most_256_rows_per_txn() {
  block_on(Box::pin(async {
    let kv = BatchMeterKv::new(MemKvStore::new());
    let plane = DnsPlane::new(kv.clone()).expect("plane");
    let tenant_id = TenantId::new(77).expect("tenant");

    const ZONE_CNT: usize = 270;
    const RECORD_CNT: usize = 300;

    let mut first_zone_id = 0u64;
    for i in 0..ZONE_CNT {
      let zone = plane
        .create_zone(tenant_id, &format!("z{i:04}.retire.example"), false, 10)
        .await
        .expect("create zone");
      if i == 0 {
        first_zone_id = zone.zone_id;
      }
    }
    for i in 0..RECORD_CNT {
      plane
        .put_record(&RecordReq {
          tenant_id,
          zone_id: first_zone_id,
          owner_name: &format!("h{i:04}.z0000.retire.example"),
          rtype: 1,
          ttl: 60,
          rdata_wire: &[192, 0, 2, (i & 0xff) as u8],
          now_ms: 20,
        })
        .await
        .expect("put record");
    }

    kv.stats.metering.set(true);
    let removed = plane
      .cascade_purge_tenant(tenant_id)
      .await
      .expect("cascade purge");
    kv.stats.metering.set(false);

    // 270 zones + 270 global_name rows + 300 records = 840 deleted rows.
    assert_eq!(removed, ZONE_CNT * 2 + RECORD_CNT);
    // At least 2 zone-purge txns (270 > 256) and 2 record-purge txns (300 > 256).
    assert!(
      kv.stats.commit_cnt.get() >= 4,
      "expected >= 4 paginated purge commits, got {}",
      kv.stats.commit_cnt.get()
    );
    // Each zone row deletes 1 zone + 1 global_name (<= 256*2 = 512 deletes in one batch),
    // and each record row deletes 1 record (<= 256); check <= 512 total KV deletes per txn.
    assert!(
      kv.stats.max_deletes_per_txn.get() <= 512,
      "per-txn delete count must stay bounded to <= 256 rows (<= 512 KV keys), got {}",
      kv.stats.max_deletes_per_txn.get()
    );

    assert!(
      plane
        .get_zone(tenant_id, first_zone_id)
        .await
        .expect("get zone")
        .is_none()
    );
    let next_tenant = TenantId::new(78).expect("next tenant");
    plane
      .create_zone(next_tenant, "z0269.retire.example", false, 30)
      .await
      .expect("reclaim global name after purge");
  }));
}

#[test]
fn gv5_55_core_dkim_decrypt_supports_rsa2048_and_ed25519() {
  let keyring = DkimKeyring::with_key(1, [0x99_u8; 32]);
  let tid = 12_u64;
  let dom_id = 345_u64;

  let rsa = RsaKeyPair::generate().expect("rsa");
  let rsa_txt = rsa.dkim_txt_value().expect("rsa txt");
  let rsa_pq = rsa.to_pq_bytes().expect("pq");
  let aad_rsa = dkim_aad(tid, dom_id, 0, 1, 1);
  let enc_rsa = seal_dkim_secret(&keyring, tid, 0, 1, &aad_rsa, &rsa_pq).expect("seal rsa");
  let got_rsa = decrypt_dkim_txt_value(
    &keyring,
    &DkimOpenReq {
      tenant_id: tid,
      domain_id: dom_id,
      slot: 0,
      alg: DKIM_ALG_RSA2048,
      generation: 1,
      enc_key_ver: 1,
      enc_secret: &enc_rsa,
    },
  )
  .expect("decrypt rsa");
  assert_eq!(got_rsa, rsa_txt);

  let seed = [0x47_u8; 32];
  let ed = ed25519_from_seed(&seed);
  let ed_txt = ed.dkim_txt_value();
  let aad_ed = dkim_aad(tid, dom_id, 1, 2, 1);
  let enc_ed = seal_dkim_secret(&keyring, tid, 0, 1, &aad_ed, &seed).expect("seal ed25519");
  let got_ed = decrypt_dkim_txt_value(
    &keyring,
    &DkimOpenReq {
      tenant_id: tid,
      domain_id: dom_id,
      slot: 1,
      alg: DKIM_ALG_ED25519,
      generation: 2,
      enc_key_ver: 1,
      enc_secret: &enc_ed,
    },
  )
  .expect("decrypt ed25519");
  assert_eq!(got_ed, ed_txt);
  assert!(got_ed.starts_with("v=DKIM1; k=ed25519; p="));
  assert_eq!(&enc_ed[..5], b"CENV\x02");
  assert_eq!(
    open_dkim_secret(&keyring, tid, 0, 1, &aad_ed, &enc_ed)
      .expect("open ed")
      .as_slice(),
    seed
  );

  // Wrong tenant_id or kek_id in CENV v2 header check must fail closed.
  assert!(matches!(
    open_dkim_secret(&keyring, tid + 1, 0, 1, &aad_ed, &enc_ed),
    Err(Error::Crypto)
  ));
  assert!(matches!(
    open_dkim_secret(&keyring, tid, 1, 1, &aad_ed, &enc_ed),
    Err(Error::Crypto)
  ));

  // Bit-flip, wrong AAD, wrong version, and legacy ADK1 payloads must fail closed.
  let mut tampered = enc_ed.clone();
  tampered[0] ^= 0x01;
  assert!(matches!(
    open_dkim_secret(&keyring, tid, 0, 1, &aad_ed, &tampered),
    Err(Error::Crypto)
  ));
  assert!(matches!(
    decrypt_dkim_txt_value(
      &keyring,
      &DkimOpenReq {
        tenant_id: tid,
        domain_id: dom_id,
        slot: 0,
        alg: DKIM_ALG_ED25519,
        generation: 2,
        enc_key_ver: 1,
        enc_secret: &enc_ed,
      },
    ),
    Err(Error::Crypto)
  ));
  let mut legacy_adk1 = vec![0_u8; 64 + seed.len()];
  legacy_adk1[..4].copy_from_slice(b"ADK1");
  assert!(matches!(
    open_dkim_secret(&keyring, tid, 0, 1, &aad_ed, &legacy_adk1),
    Err(Error::Crypto)
  ));

  let err = dkim_txt_value_from_secret(99, &seed).expect_err("unknown alg must fail");
  assert!(matches!(err, Error::InvalidRow(_)));
}
