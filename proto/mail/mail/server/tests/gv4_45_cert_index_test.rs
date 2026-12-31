//! Regression tests for `GV4_45`: atomic TLS certificate tenant index maintenance and
//! single-transaction index cleanup on delete.

use core::{
  cell::Cell,
  error::Error as CoreError,
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mail_core::DkimKeyring;
use anydb_mail_server::cert::{
  TlsCertUpsertInput, remove_tls_cert_tenant_index_if_empty, tls_cert_row_key,
  tls_cert_tenant_index_key, upsert_tls_cert_kv,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use hio_exec::CoreContext;

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let ctx = CoreContext::new();
  let _guard = ctx.enter();
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => spin_loop(),
    }
  }
}

fn synthetic_cert_pem(tag: &str) -> String {
  let b64 = match tag {
    "v1" => "MAYBAQEBAQE=",
    "v2" => "MAYCAgICAgI=",
    _ => "MAYEBQUFBQU=",
  };
  format!("-----BEGIN CERTIFICATE-----\n{b64}\n-----END CERTIFICATE-----\n")
}

fn synthetic_key_pem(tag: &str) -> String {
  let b64 = match tag {
    "v1" => "MAYEBAQEBAQ=",
    "v2" => "MAYEAgICAgI=",
    _ => "MAYEBgcHBwc=",
  };
  format!("-----BEGIN PRIVATE KEY-----\n{b64}\n-----END PRIVATE KEY-----\n")
}

async fn upsert_cert(kv: &MemKvStore, keyring: &DkimKeyring, host: &str, tag: &str) -> TestResult {
  let _ = upsert_tls_cert_kv(
    kv,
    keyring,
    TlsCertUpsertInput {
      tenant_id: 7,
      raw_host: host,
      cert_pem: &synthetic_cert_pem(tag),
      key_pem: &synthetic_key_pem(tag),
      not_before_ms: 1_000,
      not_after_ms: 90_000,
      now_ms: 2_000,
    },
  )
  .await?;
  Ok(())
}

async fn delete_cert_row(kv: &MemKvStore, tenant_id: u64, host: &str) -> TestResult {
  let key = tls_cert_row_key(tenant_id, host)?;
  let fence = kv.shard_fence(&key)?;
  let mut txn = kv.begin(None).await?;
  txn.delete_cond(key, WriteCond::None)?;
  txn.commit(&[fence], None).await?;
  Ok(())
}

struct ScanFailTxn {
  inner: <MemKvStore as KvStore>::Txn,
  fail_scan: Rc<Cell<bool>>,
}

impl KvTxn for ScanFailTxn {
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
    if self.fail_scan.get() {
      return Err(KvErr::Internal(Box::from("injected txn scan failure")));
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.fail_scan.get() {
      return Err(KvErr::Internal(Box::from("injected txn scan failure")));
    }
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

struct ScanFailKv {
  inner: MemKvStore,
  fail_scan: Rc<Cell<bool>>,
}

impl ScanFailKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      fail_scan: Rc::new(Cell::new(false)),
    }
  }
}

impl KvStore for ScanFailKv {
  type Txn = ScanFailTxn;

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
    item_li: &[anydb_spi_kv::WriteItem],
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
    let inner = self.inner.begin(deadline).await?;
    Ok(ScanFailTxn {
      inner,
      fail_scan: Rc::clone(&self.fail_scan),
    })
  }
}

#[test]
fn transient_scan_error_keeps_tenant_index_and_returns_err() -> TestResult {
  block_on(async {
    let kv = MemKvStore::new();
    let keyring = DkimKeyring::with_key(1, [0x44_u8; 32]);
    upsert_cert(&kv, &keyring, "mail.example.org", "v1").await?;
    let index_key = tls_cert_tenant_index_key(7)?;
    assert!(kv.get(&index_key, None, None).await?.is_some());

    let failing = ScanFailKv::new(kv.clone());
    assert!(!failing.fail_scan.get());
    failing.fail_scan.set(true);
    let res = remove_tls_cert_tenant_index_if_empty(&failing, 7).await;
    assert!(res.is_err(), "transient scan failure must be explicit");
    assert!(
      kv.get(&index_key, None, None).await?.is_some(),
      "tenant index must stay present when cleanup scan fails"
    );
    Ok(())
  })
}

#[test]
fn upsert_and_remove_keep_index_strictly_consistent() -> TestResult {
  block_on(async {
    let kv = MemKvStore::new();
    let keyring = DkimKeyring::with_key(1, [0x55_u8; 32]);
    let index_key = tls_cert_tenant_index_key(7)?;
    assert!(kv.get(&index_key, None, None).await?.is_none());

    upsert_cert(&kv, &keyring, "a.example.org", "v1").await?;
    assert!(kv.get(&index_key, None, None).await?.is_some());
    upsert_cert(&kv, &keyring, "b.example.org", "v2").await?;
    assert!(kv.get(&index_key, None, None).await?.is_some());

    // Identical upsert keeps the index and preserves idempotency.
    let dup = upsert_tls_cert_kv(
      &kv,
      &keyring,
      TlsCertUpsertInput {
        tenant_id: 7,
        raw_host: "a.example.org",
        cert_pem: &synthetic_cert_pem("v1"),
        key_pem: &synthetic_key_pem("v1"),
        not_before_ms: 1_000,
        not_after_ms: 90_000,
        now_ms: 3_000,
      },
    )
    .await?;
    assert!(dup.unchanged);
    assert!(kv.get(&index_key, None, None).await?.is_some());

    // Removing one of two certs must retain the tenant index.
    delete_cert_row(&kv, 7, "a.example.org").await?;
    remove_tls_cert_tenant_index_if_empty(&kv, 7).await?;
    assert!(kv.get(&index_key, None, None).await?.is_some());

    // Removing the last cert must drop the tenant index.
    delete_cert_row(&kv, 7, "b.example.org").await?;
    remove_tls_cert_tenant_index_if_empty(&kv, 7).await?;
    assert!(kv.get(&index_key, None, None).await?.is_none());

    // Cleanup on an already-empty tenant stays idempotent.
    remove_tls_cert_tenant_index_if_empty(&kv, 7).await?;
    assert!(kv.get(&index_key, None, None).await?.is_none());

    // A later upsert restores the index atomically.
    upsert_cert(&kv, &keyring, "c.example.org", "v1").await?;
    assert!(kv.get(&index_key, None, None).await?.is_some());
    Ok(())
  })
}
