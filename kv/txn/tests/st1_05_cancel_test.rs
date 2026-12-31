//! A primary decision already in the WAL must outlive its cancelled caller.

#[path = "support/t04_env.rs"]
mod t04_env;

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{fs, rc::Rc, time::Duration};

use anydb_kv_format::{WalOp, decode_wal_stream, wal_key};
use anydb_kv_lsm::{DurabilityMode, LsmEngine};
use anydb_kv_txn::{
  KeyGateMgr, PrepareItem, PrepareReq, TxnDecision, TxnStatus, decode_mvcc_val, decode_txn_record,
  encode_intent_key, encode_mvcc_key, encode_mvcc_val, encode_txn_key, participant_abort_with_gate,
  participant_commit_with_gate, participant_prepare_with_gate, participant_status,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KvErr, WriteCond, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, time::timeout};
use hlc_clock::{HlcClock, HlcTs};
use t04_env::{next_dir, open_lsm};

const SHARD: u64 = 7;
const TXN: u64 = 42;
const KEY: &[u8] = b"primary";
const VALUE: &[u8] = b"committed";
const BUDGET: Duration = Duration::from_secs(2);

#[derive(Clone, Default)]
struct DelayedReply {
  inner: MemObjStore,
  pause: Rc<Cell<bool>>,
}

impl ObjStore for DelayedReply {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let meta = self.inner.put(key, data, cond).await?;
    if key.as_str().contains("/wal/") {
      // The test drives the leader explicitly on both sides of this barrier.
      poll_fn(|_| {
        if self.pause.get() {
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      })
      .await;
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for DelayedReply {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

async fn check_primary(eng: &LsmEngine<DelayedReply, PlatDriver>, start: HlcTs, commit: HlcTs) {
  let status = participant_status(eng, TXN, start).await.unwrap();
  let data = eng.get(&encode_mvcc_key(KEY, commit)).await.unwrap();
  assert_eq!(
    (status, data.as_deref().and_then(decode_mvcc_val)),
    (
      TxnStatus::Committed { commit_ts: commit },
      Some(Some(VALUE))
    )
  );
  assert_eq!(eng.get(&encode_intent_key(KEY)).await.unwrap(), None);
  assert_eq!(eng.min_in_flight_commit_ts(), None);
}

#[hio::test]
async fn st1_05_cancelled_primary_commit_excludes_a_late_abort() {
  let dir = next_dir("cancel-primary");
  let obj = DelayedReply::default();
  let clock = HlcClock::new(MockWallClock::new(30_000), 500).unwrap();
  let gates = KeyGateMgr::new();
  let start = clock.now().unwrap();
  let eng = open_lsm(&dir, SHARD, 1, obj.clone()).await;
  participant_prepare_with_gate(
    &eng,
    &clock,
    PrepareReq {
      txn_id: TXN,
      start_ts: start,
      primary_key: KEY.to_vec(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: KEY.to_vec(),
        op: WriteOp::Put(VALUE.to_vec()),
        cond: WriteCond::IfAbsent,
        txn_source: 0,
        conflict_ts: start,
      }],
    },
    &gates,
  )
  .await
  .unwrap();
  let commit = clock.now().unwrap();
  let base = eng.durable_wal_seq();
  {
    obj.pause.set(true);
    let other = WalOp::put(
      encode_mvcc_key(b"unrelated", start),
      encode_mvcc_val(&WriteOp::Put(vec![1])),
    );
    let mut leader = pin!(eng.write_batch(vec![other], Some(DurabilityMode::SyncWal)));
    // Yield with a real executor waker so the primary joins as a follower.
    poll_fn(|cx| {
      assert!(leader.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
    let mut cx = Context::from_waker(Waker::noop());
    {
      let mut primary = pin!(participant_commit_with_gate(
        &eng, &clock, TXN, start, commit, &gates,
      ));
      assert!(primary.as_mut().poll(&mut cx).is_pending());
      assert!(leader.as_mut().poll(&mut cx).is_pending());

      // Prove the decision was persisted before dropping its request, not just queued.
      let key = ObjKey::parse(&wal_key(SHARD, base + 1)).unwrap();
      let stored = obj.inner.get(&key).await.unwrap();
      let batch = decode_wal_stream(&stored.data).unwrap();
      assert!(!batch.truncated_tail);
      assert_eq!(batch.record_li.len(), 2);
      let decision = batch.record_li[1]
        .op_li()
        .iter()
        .find(|op| op.key == encode_txn_key(start, TXN))
        .expect("primary decision missing from WAL");
      let record = decode_txn_record(&decision.val).unwrap();
      assert!(record.is_primary);
      assert_eq!(
        record.decision,
        TxnDecision::Committed { commit_ts: commit }
      );
    }
    assert_eq!(eng.durable_wal_seq(), base);
    assert_eq!(
      eng.min_in_flight_commit_ts(),
      Some((commit.physical_ms, commit.logical))
    );
    let mut abort = pin!(participant_abort_with_gate(&eng, TXN, start, KEY, &gates));
    let early = abort.as_mut().poll(&mut cx);
    obj.pause.set(false);
    assert_eq!(timeout(BUDGET, leader).await.unwrap().unwrap(), base + 1);
    let outcome = match early {
      Poll::Ready(result) => result,
      Poll::Pending => timeout(BUDGET, abort).await.unwrap(),
    };
    check_primary(&eng, start, commit).await;
    assert!(matches!(outcome, Err(KvErr::Conflict | KvErr::KeyLocked)));
  }
  drop(eng);

  let cold = open_lsm(&dir, SHARD, 2, obj).await;
  check_primary(&cold, start, commit).await;
  let gates = KeyGateMgr::new();
  assert_eq!(
    participant_abort_with_gate(&cold, TXN, start, KEY, &gates).await,
    Err(KvErr::Conflict)
  );
  let retry = participant_commit_with_gate(&cold, &clock, TXN, start, commit, &gates)
    .await
    .unwrap();
  assert_eq!(retry.commit_ts, commit);
  check_primary(&cold, start, commit).await;
  drop(cold);
  fs::remove_dir_all(dir).unwrap();
}
