//! Regression tests for `GV3_34`: `fold_mail_usage_to_rollup` streams
//! `COLOCATED_TAG` shards and probes each tenant `usage_delta` shard at LATEST
//! before opening a KV transaction.

use core::{
  cell::Cell,
  fmt::Display,
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mail_server::fold_mail_usage_to_rollup;
use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, UsageDeltaRow};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvResult, KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal, WriteCond,
  WriteItem,
};
use anydb_spi_rel::{RelRow, RowBuilder, RowKeyAad, ordkey, row_key, static_row_key};
use anydb_spi_type::{ColId, Datum, DeadlineMs, EngineId, Epoch, HlcTs, KeyspaceId, TableId};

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

trait TestResult<T> {
  fn test(self) -> Result<T, String>;
}

impl<T, E: Display> TestResult<T> for Result<T, E> {
  fn test(self) -> Result<T, String> {
    self.map_err(|err| err.to_string())
  }
}

#[derive(Clone)]
struct CountingKv<B> {
  inner: B,
  begin_cnt: Rc<Cell<usize>>,
}

impl<B> CountingKv<B> {
  fn new(inner: B) -> Self {
    Self {
      inner,
      begin_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn take_begin(&self) -> usize {
    let count = self.begin_cnt.get();
    self.begin_cnt.set(0);
    count
  }
}

impl<B: KvStore> KvStore for CountingKv<B> {
  type Txn = B::Txn;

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
    self.begin_cnt.set(self.begin_cnt.get() + 1);
    self.inner.begin(deadline).await
  }
}

#[test]
fn gv3_34_fold_skips_empty_tenant_shards_before_begin() -> Result<(), String> {
  block_on(Box::pin(async {
    let kv = CountingKv::new(MemKvStore::new());
    let filler_table = TableId::new(901);
    let mut txn = kv.begin(None).await.test()?;
    let fence = kv.shard_fence(b"seed").test()?;

    // 1,000 tenants with same-colocation-domain rows but no mail traffic.
    for tid in 1_000..2_000u64 {
      let key = row_key(
        true,
        &tid.to_be_bytes(),
        filler_table,
        &ordkey::encode_u64_arr(0),
      )
      .test()?
      .into_vec();
      let mut val = Vec::new();
      let mut b = RowBuilder::new(&mut val);
      b.start_row(1);
      b.push_col(ColId::new(1), Datum::Uint8(tid)).test()?;
      txn.put_cond(key, val, WriteCond::IfAbsent).test()?;
    }

    // 5 tenants with one sealed-hour usage_delta shard (tenant + domain subjects).
    for tid in 2..=6u64 {
      for (sk, sid) in [(3u8, tid), (4u8, 100 + tid)] {
        let row = UsageDeltaRow {
          tenant_id: tid,
          subject_kind: sk,
          subject_id: sid,
          engine_id: EngineId::MAIL.get(),
          hour_ts: 1,
          req_cnt: 1,
          in_byte: 10,
          ..UsageDeltaRow::default()
        };
        let key = static_row_key::<UsageDeltaRow>(&USAGE_DELTA_SCHEMA, &row.key()).test()?;
        let mut val = Vec::new();
        let aad = RowKeyAad::new(KeyspaceId::default(), &key);
        let mut b = RowBuilder::new_with_aad(&mut val, aad);
        row.encode(&mut b).test()?;
        txn.put_cond(key, val, WriteCond::IfAbsent).test()?;
      }
    }

    txn.commit(&[fence], None).await.test()?;
    let _ = kv.take_begin();

    let folded = fold_mail_usage_to_rollup(&kv, 2).await.test()?;
    assert_eq!(folded, 10);
    assert_eq!(kv.take_begin(), 5);

    // A second pass over now-empty shards opens zero transactions.
    let folded_again = fold_mail_usage_to_rollup(&kv, 3).await.test()?;
    assert_eq!(folded_again, 0);
    assert_eq!(kv.take_begin(), 0);
    Ok(())
  }))
}
