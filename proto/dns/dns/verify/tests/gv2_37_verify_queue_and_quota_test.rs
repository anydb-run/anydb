//! Regression tests for `GV2_37`: non-blocking queue lease advancement across
//! `limit=64` batches and atomic single-row tenant quota / cooldown enforcement
//! under concurrent `manual_refresh_domain` requests.

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{collections::BTreeSet, net::Ipv6Addr, rc::Rc};

use anydb_dns_verify::{
  DkimKeyring, Error, LookupSpi, MailVerifyCols, NoopVerifyEmitter, QueueClaimReq, VerifyConfig,
  VerifyReport, VerifyReq, claim_due_verify_queue, manual_refresh_domain, verify_domain,
  verify_queue_bucket,
};
use anydb_mock_kv::spi::MemKvStore;
use anydb_rel_sys::GLOBAL_NAME_SCHEMA;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{
  PutMode, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBuilder, RowBytes,
  RowKeyAad, RowRange, ShardKey, StaticTable, TableSchema, TenantRow,
};
use anydb_spi_type::{DatabaseId, DeadlineMs, Epoch, HlcTs, KeyspaceId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use rel_derive::RelTable;

type VerifyFut<'a> = Pin<Box<dyn Future<Output = Result<VerifyReport, Error>> + 'a>>;

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 18,
  name = "mail_cname_base",
  shard_by = "tenant_id",
  pk = "base_id",
  cdc = "row"
)]
struct TestCnameBaseRow {
  pub base_id: u64,
  pub tenant_id: u64,
  pub base_domain_norm: String,
  pub scope: u8,
  pub is_root_ptr_base: bool,
  pub ns_verified: bool,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 32,
  name = "mail_domain",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "row"
)]
struct TestMailDomainRow {
  pub domain_id: u64,
  pub tenant_id: u64,
  pub domain_norm: String,
  pub cname_base_id: u64,
  pub verify_token: Vec<u8>,
  pub ipv4_pool_id: u64,
  pub preferred_host_id: Option<u64>,
  pub user_send_enabled: bool,
  pub user_recv_enabled: bool,
  pub bind_mode: u8,
  pub dns_manage_mode: u8,
  pub default_forward_base_id: u64,
  pub daily_send_quota: u32,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 33,
  name = "mail_domain_check",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "none"
)]
struct TestDomainCheckRow {
  pub domain_id: u64,
  pub tenant_id: u64,
  pub recv_verify_state: u8,
  pub recv_gate_ok: bool,
  pub recv_fail_cnt: u16,
  pub recv_grace_until_ms: u64,
  pub send_verify_state: u8,
  pub send_gate_ok: bool,
  pub send_fail_cnt: u16,
  pub send_grace_until_ms: u64,
  pub ownership_ok: bool,
  pub dkim_s1_ok: bool,
  pub dkim_s2_ok: bool,
  pub rp_ok: bool,
  pub spf_ok: bool,
  pub dmarc_ok: bool,
  pub mx_ok: bool,
  pub spf_lookup_cnt: u8,
  pub next_check_ms: u64,
  pub last_check_code: u16,
  pub last_check_ms: u64,
  pub manual_window_start_ms: u64,
  pub manual_refresh_cnt: u16,
  pub last_manual_refresh_ms: u64,
  pub followup_remaining: u8,
  pub pending_since_ms: u64,
  pub last_trigger_kind: u8,
  pub last_err_detail: String,
  pub lease_owner: u64,
  pub lease_until_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 57,
  name = "mail_verify_queue",
  shard_by = "bucket_id",
  pk = ["due_ms", "tenant_id", "domain_id"],
  cdc = "none"
)]
struct TestVerifyQueueRow {
  pub bucket_id: u8,
  pub due_ms: u64,
  pub tenant_id: u64,
  pub domain_id: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 34,
  name = "mail_dkim_key",
  shard_by = "tenant_id",
  pk = ["domain_id", "slot"],
  cdc = "none"
)]
struct TestDkimKeyRow {
  pub domain_id: u64,
  pub slot: u8,
  pub tenant_id: u64,
  pub alg: u8,
  pub generation: u32,
  pub state: u8,
  pub enc_key_ver: u8,
  pub enc_secret: Vec<u8>,
  pub promoted_ms: u64,
  pub retire_until_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 40,
  name = "mail_host_ip",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
struct TestHostIpRow {
  pub host_id: u64,
  pub tenant_id: u64,
  pub host_name: String,
  pub role_mask: u16,
  pub ipv4_raw: Vec<u8>,
  pub v6_prefix: Option<Vec<u8>>,
  pub v6_ptr_delegated: bool,
  pub weight: u16,
  pub reported_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 41,
  name = "mail_host_health",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
struct TestHostHealthRow {
  pub host_id: u64,
  pub tenant_id: u64,
  pub health_state: u8,
  pub v6_egress_ok: bool,
  pub v6_ptr_ready: bool,
  pub last_heartbeat_ms: u64,
  pub last_self_check_ms: u64,
  pub last_ptr_check_ms: u64,
}

fn register_schemas<S: KvStore + Clone>(engine: &KvRelEngine<S>) {
  const S1: TableSchema = TestCnameBaseRow::SCHEMA;
  const S2: TableSchema = TestMailDomainRow::SCHEMA;
  const S3: TableSchema = TestDomainCheckRow::SCHEMA;
  const S4: TableSchema = TestDkimKeyRow::SCHEMA;
  const S5: TableSchema = TestHostIpRow::SCHEMA;
  const S6: TableSchema = TestHostHealthRow::SCHEMA;
  const S7: TableSchema = TestVerifyQueueRow::SCHEMA;
  for schema in [
    &TenantRow::SCHEMA,
    &GLOBAL_NAME_SCHEMA,
    &S1,
    &S2,
    &S3,
    &S4,
    &S5,
    &S6,
    &S7,
  ] {
    engine.register_static_table(schema);
    engine.register_table(
      schema
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
  }
}

async fn yield_once() {
  let mut yielded = false;
  poll_fn(|_| {
    if yielded {
      Poll::Ready(())
    } else {
      yielded = true;
      Poll::Pending
    }
  })
  .await;
}

fn poll_all<'a, T>(futs: Vec<Pin<Box<dyn Future<Output = T> + 'a>>>) -> Vec<T> {
  let mut cx = Context::from_waker(Waker::noop());
  let mut slots: Vec<Option<Pin<Box<dyn Future<Output = T> + 'a>>>> =
    futs.into_iter().map(Some).collect();
  let mut results: Vec<Option<T>> = (0..slots.len()).map(|_| None).collect();
  let mut remaining = slots.len();
  while remaining > 0 {
    for (slot, out) in slots.iter_mut().zip(results.iter_mut()) {
      if let Some(fut) = slot.as_mut()
        && let Poll::Ready(val) = fut.as_mut().poll(&mut cx)
      {
        *out = Some(val);
        *slot = None;
        remaining -= 1;
      }
    }
  }
  results.into_iter().flatten().collect()
}

fn refresh_fut<'a>(
  rel: &'a KvRelEngine<YieldingKvStore>,
  cols: &'a MailVerifyCols,
  lookup: &'a CountingLookup,
  cfg: &'a VerifyConfig,
  tenant_id: TenantId,
  domain_id: u64,
  now_ms: u64,
) -> VerifyFut<'a> {
  Box::pin(async move {
    manual_refresh_domain(
      rel,
      cols,
      lookup,
      &NoopVerifyEmitter,
      cfg,
      VerifyReq {
        tenant_id,
        domain_id,
        now_ms,
      },
    )
    .await
  })
}

#[derive(Clone)]
struct YieldingKvStore {
  inner: MemKvStore,
}

impl YieldingKvStore {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
    }
  }
}

struct YieldingKvTxn<T> {
  inner: T,
}

impl<T: KvTxn> KvTxn for YieldingKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    yield_once().await;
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
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source)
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
    yield_once().await;
    self.inner.commit(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for YieldingKvStore {
  type Txn = YieldingKvTxn<<MemKvStore as KvStore>::Txn>;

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
    Ok(YieldingKvTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }
}

#[derive(Default)]
struct CountingLookup {
  txt_calls: Rc<Cell<usize>>,
}

impl LookupSpi for CountingLookup {
  async fn txt(&self, _name: &str) -> Vec<String> {
    self.txt_calls.set(self.txt_calls.get() + 1);
    Vec::new()
  }
  async fn cname(&self, _name: &str) -> Option<String> {
    None
  }

  async fn mx(&self, _name: &str) -> Vec<String> {
    Vec::new()
  }

  async fn aaaa(&self, _name: &str) -> Vec<Ipv6Addr> {
    Vec::new()
  }

  async fn ptr(&self, _name: &str) -> Vec<String> {
    Vec::new()
  }
}

async fn count_bucket_rows<S: KvStore + Clone>(rel: &KvRelEngine<S>, bucket_id: u8) -> usize {
  let txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestVerifyQueueRow::TABLE,
    )
    .await
    .expect("begin queue count");
  let shard = ShardKey::new(vec![bucket_id]);
  let mut scan = txn
    .scan(
      TestVerifyQueueRow::TABLE,
      &RowRange::all_in_shard(shard, 256),
    )
    .await
    .expect("scan queue");
  let mut batch = RowBatch::new();
  let mut cnt = 0;
  while scan.next_batch(&mut batch, 64).await.expect("next") > 0 {
    cnt += batch.len();
  }
  let _ = txn.rollback().await;
  cnt
}

async fn seed_domain<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  tenant_id: TenantId,
  domain_id: u64,
  due_ms: Option<u64>,
) {
  let mut txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestMailDomainRow::TABLE,
    )
    .await
    .expect("begin seed");
  TestMailDomainRow::put(
    &mut txn,
    &TestMailDomainRow {
      domain_id,
      tenant_id: tenant_id.get(),
      domain_norm: format!("dom-{domain_id}.example"),
      cname_base_id: 0,
      verify_token: vec![0xAA_u8; 16],
      ipv4_pool_id: 1,
      preferred_host_id: None,
      user_send_enabled: true,
      user_recv_enabled: true,
      bind_mode: 1,
      dns_manage_mode: 1,
      default_forward_base_id: 0,
      daily_send_quota: 1000,
      created_ms: 1,
      updated_ms: 1,
    },
  )
  .await
  .expect("put domain");
  if let Some(due) = due_ms {
    TestDomainCheckRow::put(
      &mut txn,
      &TestDomainCheckRow {
        domain_id,
        tenant_id: tenant_id.get(),
        recv_verify_state: 0,
        recv_gate_ok: false,
        recv_fail_cnt: 0,
        recv_grace_until_ms: 0,
        send_verify_state: 0,
        send_gate_ok: false,
        send_fail_cnt: 0,
        send_grace_until_ms: 0,
        ownership_ok: false,
        dkim_s1_ok: false,
        dkim_s2_ok: false,
        rp_ok: false,
        spf_ok: false,
        dmarc_ok: false,
        mx_ok: false,
        spf_lookup_cnt: 0,
        next_check_ms: due,
        last_check_code: 0,
        last_check_ms: 0,
        manual_window_start_ms: 0,
        manual_refresh_cnt: 0,
        last_manual_refresh_ms: 0,
        followup_remaining: 0,
        pending_since_ms: 1,
        last_trigger_kind: 0,
        last_err_detail: String::new(),
        lease_owner: 0,
        lease_until_ms: 0,
      },
    )
    .await
    .expect("put check");
    let row = TestVerifyQueueRow {
      bucket_id: verify_queue_bucket(domain_id),
      due_ms: due,
      tenant_id: tenant_id.get(),
      domain_id,
    };
    let (handle, mut val) = (RelKey::to_handle(&row.key()), Vec::new());
    let shard = ShardKey::new(vec![row.bucket_id]);
    let kv_key = anydb_spi_rel::row_key(
      true,
      shard.as_slice(),
      TestVerifyQueueRow::TABLE,
      handle.as_slice(),
    )
    .expect("queue key");
    let aad = RowKeyAad::new(KeyspaceId::default(), kv_key.as_slice());
    row
      .encode(&mut RowBuilder::new_with_aad(&mut val, aad))
      .expect("queue");
    let bytes = RowBytes::new(handle.as_slice(), &val);
    let put = txn.put(TestVerifyQueueRow::TABLE, &shard, bytes, PutMode::Upsert);
    put.await.expect("put queue");
  }
  txn.commit().await.expect("commit seed");
}

#[test]
fn claim_100_due_domains_with_limit_64_has_zero_head_of_line_blocking() {
  poll_all(vec![Box::pin(async {
    let rel = KvRelEngine::new(MemKvStore::new());
    register_schemas(&rel);
    let cols = MailVerifyCols::from_catalog(&rel).expect("cols");
    let cfg = VerifyConfig {
      dkim_keyring: DkimKeyring::with_key(1, [0x42_u8; 32]),
      lease_ttl_ms: 60_000,
      ..VerifyConfig::default()
    };
    let tenant_id = TenantId::new(10).expect("tid");
    let target_bucket = 0_u8;
    let domain_ids: Vec<u64> = (1_u64..)
      .filter(|&id| verify_queue_bucket(id) == target_bucket)
      .take(100)
      .collect();
    for &id in &domain_ids {
      seed_domain(&rel, tenant_id, id, Some(10_000)).await;
    }
    assert_eq!(count_bucket_rows(&rel, target_bucket).await, 100);

    // Two consecutive limit=64 claims cover all 100 unique due domains without head-of-line blocking.
    let c1 = claim_due_verify_queue(
      &rel,
      &cols,
      &cfg,
      QueueClaimReq {
        bucket_id: target_bucket,
        owner_id: 1,
        now_ms: 10_000,
        limit: 64,
      },
    )
    .await
    .expect("claim 1");
    assert_eq!(c1.len(), 64);

    let c2 = claim_due_verify_queue(
      &rel,
      &cols,
      &cfg,
      QueueClaimReq {
        bucket_id: target_bucket,
        owner_id: 2,
        now_ms: 10_000,
        limit: 64,
      },
    )
    .await
    .expect("claim 2");
    assert_eq!(c2.len(), 36);

    let unique: BTreeSet<u64> = c1.iter().chain(c2.iter()).map(|&(_, id)| id).collect();
    let expected: BTreeSet<u64> = domain_ids.iter().copied().collect();
    assert_eq!(unique, expected);

    // All 100 leased items remain deferred until lease_ttl_ms expires.
    let c3 = claim_due_verify_queue(
      &rel,
      &cols,
      &cfg,
      QueueClaimReq {
        bucket_id: target_bucket,
        owner_id: 3,
        now_ms: 10_500,
        limit: 64,
      },
    )
    .await
    .expect("claim 3 empty");
    assert!(c3.is_empty());

    // After lease expiry, two claims reclaim all 100 domains cleanly.
    let r1 = claim_due_verify_queue(
      &rel,
      &cols,
      &cfg,
      QueueClaimReq {
        bucket_id: target_bucket,
        owner_id: 4,
        now_ms: 70_000,
        limit: 64,
      },
    )
    .await
    .expect("reclaim 1");
    let r2 = claim_due_verify_queue(
      &rel,
      &cols,
      &cfg,
      QueueClaimReq {
        bucket_id: target_bucket,
        owner_id: 5,
        now_ms: 70_000,
        limit: 64,
      },
    )
    .await
    .expect("reclaim 2");
    assert_eq!(r1.len(), 64);
    assert_eq!(r2.len(), 36);

    // Running verify_domain afterwards must move the queue entry without leaving orphaned rows.
    let lookup = CountingLookup::default();
    let _ = verify_domain(
      &rel,
      &cols,
      &lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id,
        domain_id: domain_ids[0],
        now_ms: 70_000,
      },
    )
    .await
    .expect("verify claimed domain");
    assert_eq!(count_bucket_rows(&rel, target_bucket).await, 100);
  })]);
}

#[test]
fn concurrent_10_manual_refreshes_allow_only_one_and_reject_rest() {
  // 1. Same domain: 10 concurrent manual refreshes -> 1 Ok, 9 Cooldown, 1 DNS lookup pass.
  let rel = KvRelEngine::new(YieldingKvStore::new());
  register_schemas(&rel);
  let cols = MailVerifyCols::from_catalog(&rel).expect("cols");
  let cfg = VerifyConfig {
    dkim_keyring: DkimKeyring::with_key(1, [0x42_u8; 32]),
    manual_cooldown_ms: 60_000,
    manual_hourly_quota: 3,
    tenant_manual_hourly_quota: 60,
    ..VerifyConfig::default()
  };
  let tenant_id = TenantId::new(20).expect("tid");
  poll_all(vec![Box::pin(seed_domain(&rel, tenant_id, 101, None))]);

  let lookup = CountingLookup::default();
  let futs: Vec<VerifyFut<'_>> = (0..10)
    .map(|_| refresh_fut(&rel, &cols, &lookup, &cfg, tenant_id, 101, 10_000))
    .collect();
  let outcomes: Vec<Result<VerifyReport, Error>> = poll_all(futs);
  let ok_cnt = outcomes.iter().filter(|r| r.is_ok()).count();
  let cool_cnt = outcomes
    .iter()
    .filter(|r| matches!(r, Err(Error::Cooldown(60_000))))
    .count();
  assert_eq!(ok_cnt, 1, "expected exactly 1 success: {outcomes:?}");
  assert_eq!(cool_cnt, 9, "expected 9 Cooldown errors: {outcomes:?}");
  assert_eq!(lookup.txt_calls.get(), 1);

  // 2. Distinct domains under one tenant with tenant_manual_hourly_quota=1: 1 Ok, 9 RateLimited.
  let rel2 = KvRelEngine::new(YieldingKvStore::new());
  register_schemas(&rel2);
  let cols2 = MailVerifyCols::from_catalog(&rel2).expect("cols2");
  let cfg2 = VerifyConfig {
    dkim_keyring: DkimKeyring::with_key(1, [0x42_u8; 32]),
    manual_cooldown_ms: 60_000,
    manual_hourly_quota: 3,
    tenant_manual_hourly_quota: 1,
    ..VerifyConfig::default()
  };
  let tenant2 = TenantId::new(21).expect("tid2");
  poll_all(vec![Box::pin(async {
    for did in 1_u64..=10 {
      seed_domain(&rel2, tenant2, did, None).await;
    }
  })]);
  let lookup2 = CountingLookup::default();
  let futs2: Vec<VerifyFut<'_>> = (1_u64..=10)
    .map(|did| refresh_fut(&rel2, &cols2, &lookup2, &cfg2, tenant2, did, 20_000))
    .collect();
  let outcomes2: Vec<Result<VerifyReport, Error>> = poll_all(futs2);
  let ok_cnt2 = outcomes2.iter().filter(|r| r.is_ok()).count();
  let rate_cnt2 = outcomes2
    .iter()
    .filter(|r| matches!(r, Err(Error::RateLimited(_))))
    .count();
  assert_eq!(ok_cnt2, 1, "expected exactly 1 success: {outcomes2:?}");
  assert_eq!(rate_cnt2, 9, "expected 9 RateLimited errors: {outcomes2:?}");
  assert_eq!(lookup2.txt_calls.get(), 1);
}
