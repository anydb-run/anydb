//! Integration tests for `EM1_08` background DNS verification loop (`service/dns.rs`):
//! 16-bucket `claim_due_verify_queue` lease claiming, live authoritative probe via `verify_domain`,
//! atomic `mail_verify_queue` movement, and strict zero-scan for `VERIFY_EXPIRED` (`due_ms == 0`).
#![cfg(all(feature = "dns", feature = "mail_send"))]

use core::{
  cell::Cell,
  fmt::Write as _,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::{
  env,
  error::Error as StdError,
  fs,
  net::{TcpListener as StdTcpListener, UdpSocket as StdUdpSocket},
  path::PathBuf,
  process,
  rc::Rc,
};

use anydb_dns_core::{DnsPlane, RecordReq, encode_name_wire};
use anydb_mail_core::{
  BIND_MODE_RECV_ONLY, CreateDomainReq, DomainCheckRecord, MailPlane, MailVerifyQueueRecord,
  MailVerifyQueueRecordKey, VERIFY_EXPIRED, VERIFY_VERIFIED, register_mail_schemas,
  verify_queue_bucket,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{Handle, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey};
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineMask, Epoch, HlcTs, SchemaId, TenantId};
use anydb_srv::service::{PreloadedServices, PreloadedSpawnOpt, spawn_core_services_preloaded};
use anydb_store::KvRelEngine;
use anydb_tenant::TenantPlane;
use hio::Runtime;
use hio_exec::sleep;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;
type OptBytes = Vec<Option<Vec<u8>>>;

static DIR_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> TestResult<Self> {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("anydb_em108_{tag}_{}_{}", process::id(), seq));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir)?;
    Ok(Self(dir))
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    if self.0.exists() {
      let _ = fs::remove_dir_all(&self.0);
    }
  }
}

#[derive(Clone)]
struct SpyKvStore {
  inner: MemKvStore,
  watch_key: Vec<u8>,
  watched_reads: Rc<Cell<usize>>,
}

struct SpyKvTxn {
  inner: <MemKvStore as KvStore>::Txn,
  watch_key: Vec<u8>,
  watched_reads: Rc<Cell<usize>>,
}

impl SpyKvTxn {
  fn record_if_watched(&self, key: &[u8]) {
    if !self.watch_key.is_empty() && key == self.watch_key.as_slice() {
      self.watched_reads.set(self.watched_reads.get() + 1);
    }
  }
}

impl KvTxn for SpyKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.record_if_watched(key);
    self.inner.get(key, deadline).await
  }
  async fn batch_get(&self, keys: &[&[u8]], deadline: Option<DeadlineMs>) -> KvResult<OptBytes> {
    for key in keys {
      self.record_if_watched(key);
    }
    self.inner.batch_get(keys, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    let pairs = self.inner.scan(range, deadline).await?;
    for pair in &pairs {
      self.record_if_watched(&pair.key);
    }
    Ok(pairs)
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let status = self.inner.scan_into(range, out, deadline).await?;
    for pair in out.iter() {
      self.record_if_watched(pair.0);
    }
    Ok(status)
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
  async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.inner.commit(fences, dl).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for SpyKvStore {
  type Txn = SpyKvTxn;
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
    if !self.watch_key.is_empty() && key == self.watch_key.as_slice() {
      self.watched_reads.set(self.watched_reads.get() + 1);
    }
    self.inner.get(key, read_ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if !self.watch_key.is_empty() && key == self.watch_key.as_slice() {
      self.watched_reads.set(self.watched_reads.get() + 1);
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }
  async fn batch_get(
    &self,
    keys: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<OptBytes> {
    for key in keys {
      if !self.watch_key.is_empty() && *key == self.watch_key.as_slice() {
        self.watched_reads.set(self.watched_reads.get() + 1);
      }
    }
    self.inner.batch_get(keys, read_ts, deadline).await
  }
  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let pairs = self.inner.scan(range, read_ts, deadline).await?;
    for pair in &pairs {
      if !self.watch_key.is_empty() && pair.key == self.watch_key {
        self.watched_reads.set(self.watched_reads.get() + 1);
      }
    }
    Ok(pairs)
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let status = self.inner.scan_into(range, read_ts, out, deadline).await?;
    for pair in out.iter() {
      if !self.watch_key.is_empty() && pair.0 == self.watch_key {
        self.watched_reads.set(self.watched_reads.get() + 1);
      }
    }
    Ok(status)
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
    dl: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(fence_li, start, end, dl).await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let inner = self.inner.begin(deadline).await?;
    Ok(SpyKvTxn {
      inner,
      watch_key: self.watch_key.clone(),
      watched_reads: Rc::clone(&self.watched_reads),
    })
  }
}

impl CdcSource for SpyKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

fn free_dns_port() -> TestResult<u16> {
  for _ in 0..32 {
    let tcp = StdTcpListener::bind("127.0.0.1:0")?;
    let port = tcp.local_addr()?.port();
    drop(tcp);
    if StdUdpSocket::bind(("127.0.0.1", port)).is_ok() {
      return Ok(port);
    }
  }
  Err("failed to reserve free DNS port".into())
}

fn txt_wire(text: &str) -> TestResult<Vec<u8>> {
  let bytes = text.as_bytes();
  let mut wire = Vec::with_capacity(1 + bytes.len());
  wire.push(u8::try_from(bytes.len())?);
  wire.extend_from_slice(bytes);
  Ok(wire)
}

fn mx_wire(pref: u16, exchange: &str) -> TestResult<Vec<u8>> {
  let mut wire = Vec::new();
  wire.extend_from_slice(&pref.to_be_bytes());
  wire.extend_from_slice(&encode_name_wire(exchange)?);
  Ok(wire)
}

fn hex_encode(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 2);
  for b in bytes {
    let _ = write!(out, "{b:02x}");
  }
  out
}

#[test]
fn background_dns_verify_loop_claims_bucket_queue_verifies_and_skips_expired_with_zero_scan()
-> TestResult {
  let dns_port = free_dns_port()?;
  let dir = TempDir::new("verify_loop")?;
  fs::write(
    dir.0.join("dns.nt"),
    format!("listen_addr: 127.0.0.1:{dns_port}\nlisten_port: {dns_port}\n"),
  )?;
  fs::write(
    dir.0.join("dns-verify.nt"),
    "max_fail_cnt: 3\ngrace_ms: 60000\nlease_ttl_ms: 60000\n",
  )?;
  let preloaded = PreloadedServices::load(&dir.0, true, false)?;

  Runtime::new()?.block_on(Box::pin(async {
    let base_kv = MemKvStore::new();
    let obj = MemObjStore::new();

    let tp = TenantPlane::new(base_kv.clone())?;
    tp.bootstrap_root(EngineMask::ALL).await?;
    let child = tp
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "verify-tenant", None)
      .await?;
    let tid = TenantId::new(child.tenant_id).ok_or("missing tid")?;

    let mp = MailPlane::new(base_kv.clone(), obj)?;
    let pool = mp
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await?;

    let (due_dom, _) = mp
      .create_domain_with_mode(&CreateDomainReq {
        tenant_id: tid,
        raw_domain: "due.example",
        cname_base_id: 0,
        ipv4_pool_id: pool.pool_id,
        bind_mode: BIND_MODE_RECV_ONLY,
        default_forward_base_id: 0,
        now_ms: 1,
      })
      .await?;

    let (exp_dom, mut exp_chk) = mp
      .create_domain_with_mode(&CreateDomainReq {
        tenant_id: tid,
        raw_domain: "expired.example",
        cname_base_id: 0,
        ipv4_pool_id: pool.pool_id,
        bind_mode: BIND_MODE_RECV_ONLY,
        default_forward_base_id: 0,
        now_ms: 1,
      })
      .await?;
    exp_chk.recv_verify_state = VERIFY_EXPIRED;
    exp_chk.send_verify_state = VERIFY_EXPIRED;
    exp_chk.next_check_ms = 0;
    mp.put_check(tid, &exp_chk).await?;

    let rel = KvRelEngine::new(base_kv.clone());
    register_mail_schemas(&rel);
    let bucket_id = verify_queue_bucket(due_dom.domain_id);
    {
      let mut txn = rel
        .begin(
          TenantId::ROOT,
          DatabaseId::new(1),
          SchemaId::new(1),
          MailVerifyQueueRecord::TABLE,
        )
        .await?;
      MailVerifyQueueRecord::put(
        &mut txn,
        &MailVerifyQueueRecord {
          bucket_id,
          due_ms: 1,
          tenant_id: tid.get(),
          domain_id: due_dom.domain_id,
        },
      )
      .await?;
      txn.commit().await?;
    }

    let dns_plane = DnsPlane::new(base_kv.clone())?;
    let zone = dns_plane.create_zone(tid, "due.example", false, 1).await?;
    let token_hex = hex_encode(&due_dom.verify_token);
    let txt = txt_wire(&token_hex)?;
    dns_plane
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "_anydb-verify.due.example",
        rtype: 16,
        ttl: 300,
        rdata_wire: &txt,
        now_ms: 2,
      })
      .await?;
    let mx = mx_wire(10, "mx.due.example")?;
    dns_plane
      .put_record(&RecordReq {
        tenant_id: tid,
        zone_id: zone.zone_id,
        owner_name: "due.example",
        rtype: 15,
        ttl: 300,
        rdata_wire: &mx,
        now_ms: 2,
      })
      .await?;

    let exp_table = rel.table_handle(DomainCheckRecord::TABLE)?;
    let exp_check_key = exp_table
      .row_key(
        &ShardKey::from_u64(tid.get()),
        &Handle::from_i64(exp_dom.domain_id as i64),
      )?
      .into_vec();
    let watched_reads = Rc::new(Cell::new(0_usize));
    let spy_kv = SpyKvStore {
      inner: base_kv.clone(),
      watch_key: exp_check_key,
      watched_reads: Rc::clone(&watched_reads),
    };

    let stop = Shutdown::new();
    let handles = spawn_core_services_preloaded(
      spy_kv,
      None::<MemObjStore>,
      &stop,
      PreloadedSpawnOpt {
        preloaded: &preloaded,
        enable_dns: true,
        enable_mail: false,
        gate: None,
      },
    )?;

    let mut verified_chk = None;
    for _ in 0..160 {
      if let Some(chk) = mp.get_domain_check(tid, due_dom.domain_id).await?
        && chk.recv_verify_state == VERIFY_VERIFIED
        && chk.recv_gate_ok
        && chk.lease_owner == 0
        && chk.next_check_ms > 1_000_000
      {
        verified_chk = Some(chk);
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }

    stop.trigger();
    for handle in handles {
      handle.await??;
    }

    let final_chk = verified_chk.ok_or("due domain was not claimed and verified in time")?;
    assert!(final_chk.ownership_ok);
    assert!(final_chk.mx_ok);
    assert_eq!(final_chk.lease_until_ms, 0);
    assert_eq!(
      watched_reads.get(),
      0,
      "VERIFY_EXPIRED domain must incur zero KV reads or scans"
    );

    let q_txn = rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        MailVerifyQueueRecord::TABLE,
      )
      .await?;
    let old_entry = MailVerifyQueueRecord::get(
      &q_txn,
      &MailVerifyQueueRecordKey {
        bucket_id,
        due_ms: 1,
        tenant_id: tid.get(),
        domain_id: due_dom.domain_id,
      },
    )
    .await?;
    assert!(old_entry.is_none(), "stale queue head must be removed");
    let moved_entry = MailVerifyQueueRecord::get(
      &q_txn,
      &MailVerifyQueueRecordKey {
        bucket_id,
        due_ms: final_chk.next_check_ms,
        tenant_id: tid.get(),
        domain_id: due_dom.domain_id,
      },
    )
    .await?;
    assert!(moved_entry.is_some(), "moved queue entry must exist");
    let _ = q_txn.rollback().await;

    Ok(())
  }))
}
