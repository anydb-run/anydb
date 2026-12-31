//! Regression tests for `LA5_50`: DNS CDC watcher recovery after log cursor expiry.
#![cfg(feature = "dns")]

use core::{cell::Cell, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_dns_core::{DnsPlane, RecordReq};
use anydb_dns_server::{AuthorityService, DnsServerConfig, NoDynamic};
use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus,
  ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, TenantId};
use anydb_srv::service::dns_cdc::{sync_cdc_once, watch_cdc};
use hio::Runtime;
use hio_exec::{sleep, spawn_local};
use hlc_clock::HlcTs;
use sd_reload::DrainGate;

#[derive(Clone)]
struct ExpiringCdcKv {
  inner: MemKvStore,
  floor: Rc<Cell<Option<CdcCursor>>>,
  sticky: Rc<Cell<bool>>,
  poll_cnt: Rc<Cell<usize>>,
}

impl ExpiringCdcKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      floor: Rc::new(Cell::new(None)),
      sticky: Rc::new(Cell::new(false)),
      poll_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl KvStore for ExpiringCdcKv {
  type Txn = <MemKvStore as KvStore>::Txn;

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
    self.inner.begin(deadline).await
  }
}

impl CdcSource for ExpiringCdcKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.poll_cnt.set(self.poll_cnt.get().saturating_add(1));
    if let Some(floor) = self.floor.get()
      && (after < floor || (self.sticky.get() && after == floor))
    {
      return Err(KvErr::CdcCursorExpired {
        earliest: Box::new(floor),
      });
    }
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

async fn put_txt(
  plane: &DnsPlane<ExpiringCdcKv>,
  zone_id: u64,
  owner: &str,
  text: &str,
  now_ms: u64,
) {
  let text_bytes = text.as_bytes();
  let mut wire = Vec::with_capacity(1 + text_bytes.len());
  wire.push(u8::try_from(text_bytes.len()).expect("txt len"));
  wire.extend_from_slice(text_bytes);
  plane
    .put_record(&RecordReq {
      tenant_id: TenantId::ROOT,
      zone_id,
      owner_name: owner,
      rtype: 16,
      ttl: 300,
      rdata_wire: &wire,
      now_ms,
    })
    .await
    .expect("put txt");
}

async fn seed_expired_window() -> (
  ExpiringCdcKv,
  DnsPlane<ExpiringCdcKv>,
  u64,
  CdcCursor,
  CdcCursor,
) {
  let kv = ExpiringCdcKv::new();
  let plane = DnsPlane::new(kv.clone()).expect("dns plane");
  let zone = plane
    .create_zone(TenantId::ROOT, "cdc.example", false, 1)
    .await
    .expect("zone");
  put_txt(&plane, zone.zone_id, "seed.cdc.example", "seed", 2).await;
  let first = kv
    .inner
    .poll_cdc(CdcCursor::ZERO, 1, None)
    .await
    .expect("first cursor")
    .next_cursor;
  let floor = kv
    .inner
    .poll_cdc(CdcCursor::ZERO, 1024, None)
    .await
    .expect("latest cursor")
    .next_cursor;
  assert!(first < floor, "setup must produce multiple CDC events");
  kv.floor.set(Some(floor));
  put_txt(&plane, zone.zone_id, "a.cdc.example", "after-1", 3).await;
  put_txt(&plane, zone.zone_id, "b.cdc.example", "after-2", 4).await;
  (kv, plane, zone.zone_id, first, floor)
}

async fn assert_recovers(use_lagging_cursor: bool) {
  let (_kv, plane, zone_id, first, floor) = seed_expired_window().await;
  let initial_cursor = if use_lagging_cursor {
    assert!(first > CdcCursor::ZERO);
    first
  } else {
    CdcCursor::ZERO
  };
  let authority = AuthorityService::new(plane, NoDynamic, DnsServerConfig::default());
  authority.invalidate_owner(zone_id, "stale.cdc.example");
  assert_eq!(authority.cache_stats().gen_entries, 1);

  let mut cursor = initial_cursor;
  let outcome = sync_cdc_once(&authority, &mut cursor)
    .await
    .expect("recover expired cursor");
  assert_eq!(outcome.invalidated_cnt, 2);
  assert_eq!(outcome.cache_reset_cnt, 1);
  assert_eq!(authority.cache_stats().gen_entries, 2);
  assert!(cursor > floor);
}

#[test]
fn dns_cdc_recovers_from_zero_cursor_after_log_truncation() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    assert_recovers(false).await;
  }));
}

#[test]
fn dns_cdc_recovers_from_lagging_cursor_after_log_truncation() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    assert_recovers(true).await;
  }));
}

#[test]
fn dns_cdc_stalled_expiry_backs_off_and_drains() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = ExpiringCdcKv::new();
    kv.floor.set(Some(CdcCursor::ZERO));
    kv.sticky.set(true);
    let plane = DnsPlane::new(kv.clone()).expect("dns plane");
    let authority = Rc::new(AuthorityService::new(
      plane,
      NoDynamic,
      DnsServerConfig::default(),
    ));
    authority.invalidate_owner(1, "stalled.cdc.example");
    let gate = DrainGate::new();
    let stop = Shutdown::new();
    let handle = spawn_local(watch_cdc(authority.clone(), stop, Some(gate.clone())));

    sleep(Duration::from_millis(400)).await;
    let poll_cnt = kv.poll_cnt.get();
    assert!(
      poll_cnt >= 2,
      "stalled expiry must keep retrying with backoff"
    );
    assert!(
      poll_cnt <= 12,
      "stalled expiry at the same cursor must not busy loop (got {poll_cnt} polls)"
    );
    assert_eq!(authority.cache_stats().gen_entries, 1);

    let drain_start = Instant::now();
    gate.drained().await;
    handle.await.expect("join").expect("watch cdc exit");
    assert!(drain_start.elapsed() < Duration::from_millis(250));
  }));
}
