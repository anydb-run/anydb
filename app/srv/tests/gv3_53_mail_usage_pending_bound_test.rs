//! Regression tests for `GV3_53`: the real `MailUsageRingState` pending aggregation
//! stays bounded by `MAIL_USAGE_OVERFLOW_CAP` across repeated KV flush failures.

#[cfg(feature = "mail_send")]
mod mail_usage_pending_bound {
  use core::cell::RefCell;
  use std::{error::Error as StdError, rc::Rc};

  use anydb_mail_server::{
    MAIL_USAGE_HOUR_MS, MAIL_USAGE_SUBJECT_TENANT, MailUsageBatch, MailUsageBucketKey,
    MailUsageCounters, MailUsageDelta, MailUsagePoint,
  };
  use anydb_mock_kv::{MemKvStore, MemKvTxn};
  use anydb_spi_kv::{
    CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
    KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  };
  use anydb_spi_type::{DeadlineMs, Epoch, TenantId};
  use anydb_srv::service::{MAIL_USAGE_OVERFLOW_CAP, MailUsageRingState};
  use hio::Runtime;
  use hio_chan::spsc;
  use hlc_clock::HlcTs;

  #[derive(Clone)]
  struct FailingKv {
    inner: MemKvStore,
  }

  impl FailingKv {
    fn new() -> Self {
      Self {
        inner: MemKvStore::new(),
      }
    }
  }

  struct FailingTxn {
    inner: MemKvTxn,
  }

  impl KvStore for FailingKv {
    type Txn = FailingTxn;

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
      _fence_li: &[ShardFence],
      _item_li: &[WriteItem],
      _deadline: Option<DeadlineMs>,
    ) -> KvResult<HlcTs> {
      Err(KvErr::Internal("injected write_batch failure".into()))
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
      Ok(FailingTxn {
        inner: self.inner.begin(deadline).await?,
      })
    }
  }

  impl CdcSource for FailingKv {
    fn is_keyspace_scoped(&self) -> bool {
      self.inner.is_keyspace_scoped()
    }

    async fn poll_cdc(
      &self,
      after: CdcCursor,
      limit: usize,
      deadline: Option<DeadlineMs>,
    ) -> KvResult<CdcPage> {
      self.inner.poll_cdc(after, limit, deadline).await
    }
  }

  impl KvTxn for FailingTxn {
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
      _fence_li: &[ShardFence],
      _deadline: Option<DeadlineMs>,
    ) -> KvResult<CommitRes> {
      Err(KvErr::Internal("injected txn commit failure".into()))
    }

    async fn rollback(self) -> KvResult<()> {
      self.inner.rollback().await
    }
  }

  fn tenant_delta(
    tenant_id: u64,
    msg_cnt: u64,
    in_byte: u64,
    now_ms: u64,
  ) -> Result<MailUsageDelta, Box<dyn StdError>> {
    let tenant_id = TenantId::new(tenant_id).ok_or("non-zero tenant id")?;
    Ok(MailUsageDelta {
      tenant_id,
      domain_id: 0,
      quota_group_id: 0,
      point: MailUsagePoint::InboundAccept,
      msg_cnt,
      in_byte,
      out_byte: 0,
      now_ms,
    })
  }

  fn tenant_key(tenant_id: u64, now_ms: u64) -> MailUsageBucketKey {
    MailUsageBucketKey {
      tenant_id,
      subject_kind: MAIL_USAGE_SUBJECT_TENANT,
      subject_id: tenant_id,
      hour_ts: now_ms / MAIL_USAGE_HOUR_MS,
    }
  }

  fn counters(req_cnt: u64, in_byte: u64) -> MailUsageCounters {
    MailUsageCounters {
      req_cnt,
      in_byte,
      out_byte: 0,
    }
  }

  #[test]
  fn pending_stays_bounded_across_repeated_flush_failures() -> Result<(), Box<dyn StdError>> {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let now_ms = MAIL_USAGE_HOUR_MS;
      let cap = MAIL_USAGE_OVERFLOW_CAP;
      let ring_cap = 1_024_usize;
      let (tx, rx) = spsc::bounded_local_async::<MailUsageDelta>(ring_cap);
      let overflow = Rc::new(RefCell::new(MailUsageBatch::default()));
      let mut state = MailUsageRingState::new(FailingKv::new(), rx, Rc::clone(&overflow));

      // Phase 1: inject `cap` distinct buckets through the usage_rx path across
      // consecutive failing flushes; no bucket is dropped before capacity is reached.
      let rounds = cap / ring_cap;
      let mut next_tenant = 1_u64;
      for round in 0..rounds {
        for _ in 0..ring_cap {
          let delta = tenant_delta(next_tenant, 1, 10, now_ms)?;
          tx.try_send(delta)
            .map_err(|_| "usage ring accepted delta")?;
          next_tenant += 1;
        }
        assert!(state.flush_kv().await.is_err());
        assert!(state.pending_len() <= cap);
        assert_eq!(state.pending_len(), (round + 1) * ring_cap);
        assert_eq!(state.dropped_buckets(), 0);
      }
      assert_eq!(state.pending_len(), cap);
      assert_eq!(next_tenant, cap as u64 + 1);

      let first_before = state
        .pending_get(&tenant_key(1, now_ms))
        .ok_or("tracked bucket 1 present")?;
      assert_eq!(first_before, counters(1, 10));

      // Phase 2: inject another `cap` distinct buckets through the overflow path while
      // existing buckets accumulate in place from both usage_rx and overflow.
      tx.try_send(tenant_delta(2, 2, 20, now_ms)?)
        .map_err(|_| "usage ring accepted existing delta")?;
      {
        let mut guard = overflow.borrow_mut();
        guard.insert(tenant_key(1, now_ms), counters(2, 20));
        let start = next_tenant;
        for id in start..start + cap as u64 {
          guard.insert(tenant_key(id, now_ms), counters(1, 5));
        }
        next_tenant = start + cap as u64;
      }
      assert!(state.flush_kv().await.is_err());
      assert_eq!(state.pending_len(), cap);
      assert_eq!(state.dropped_buckets(), cap as u64);

      let first_after = state
        .pending_get(&tenant_key(1, now_ms))
        .ok_or("bucket 1 retained after failed flush")?;
      assert_eq!(first_after, counters(3, 30));
      let second_after = state
        .pending_get(&tenant_key(2, now_ms))
        .ok_or("bucket 2 retained after failed flush")?;
      assert_eq!(second_after, counters(3, 30));

      let dropped_key = tenant_key(cap as u64 + 1, now_ms);
      assert!(state.pending_get(&dropped_key).is_none());
      assert!(
        state
          .pending_get(&tenant_key(next_tenant - 1, now_ms))
          .is_none()
      );

      // A further failed flush without new overflow keeps bounds and drop accounting stable.
      assert!(state.flush_kv().await.is_err());
      assert_eq!(state.pending_len(), cap);
      assert_eq!(state.dropped_buckets(), cap as u64);
      assert!(state.pending_get(&dropped_key).is_none());
      Ok::<(), Box<dyn StdError>>(())
    }))
  }
}
