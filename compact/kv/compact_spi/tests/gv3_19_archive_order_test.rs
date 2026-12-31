//! Regression tests for archive-before-CAS ordering in `commit_record_cas`.

use core::{
  cell::Cell,
  error::Error,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{rc::Rc, thread::yield_now};

use anydb_kv_compact_spi::{CompactionsStore, decode_record};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, JobId, ShardId};

type TestResult = Result<(), Box<dyn Error>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  loop {
    match pinned.as_mut().poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => yield_now(),
    }
  }
}

#[derive(Clone, Default)]
struct FaultStore {
  inner: MemObjStore,
  fail_history_put: Rc<Cell<bool>>,
  fail_history_after_head_put: Rc<Cell<bool>>,
  conflict_next_head: Rc<Cell<bool>>,
  head_put_cnt: Rc<Cell<usize>>,
  history_put_cnt: Rc<Cell<usize>>,
}

impl ObjStore for FaultStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let path = key.as_str();
    if path.ends_with("/head.acmp") {
      if self.conflict_next_head.replace(false) {
        return Err(ObjErr::VersionConflict {
          expected: 0,
          actual: 1,
        });
      }
      let meta = self.inner.put(key, data, cond).await?;
      self.head_put_cnt.set(self.head_put_cnt.get() + 1);
      return Ok(meta);
    }
    if path.contains("/history/") {
      if self.fail_history_put.get() {
        return Err(ObjErr::QuorumUnavailable("injected archive failure"));
      }
      if self.fail_history_after_head_put.get() && self.head_put_cnt.get() > 0 {
        return Err(ObjErr::QuorumUnavailable("injected post-commit archive"));
      }
      let meta = self.inner.put(key, data, cond).await?;
      self.history_put_cnt.set(self.history_put_cnt.get() + 1);
      return Ok(meta);
    }
    self.inner.put(key, data, cond).await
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

async fn plan_and_claim<O: ObjStore>(
  store: &CompactionsStore<O>,
  seq: u64,
) -> Result<(JobId, Epoch), Box<dyn Error>> {
  let ts = 1_000 + seq;
  let fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: seq,
    min_l0_ulid_ms: seq,
  };
  let job = store
    .plan_jobs(ShardId::new(1), vec![SstId(seq * 2)], 1, fence, ts)
    .await?;
  let claimed = store
    .claim_job("gv3-w", ts)
    .await?
    .ok_or("missing claimed job")?;
  if claimed.id != job.id {
    return Err("claimed job id mismatch".into());
  }
  Ok((claimed.id, claimed.epoch))
}

async fn seed_failed_jobs<O: ObjStore>(store: &CompactionsStore<O>, cnt: u64) -> TestResult {
  for seq in 1..=cnt {
    let (id, epoch) = plan_and_claim(store, seq).await?;
    store
      .mark_failed(id, "gv3-w", epoch, "seed failure", 1_000 + seq)
      .await?;
  }
  Ok(())
}

fn head_obj_key(scope: &str) -> Result<ObjKey, Box<dyn Error>> {
  Ok(ObjKey::parse(&format!("compactions/{scope}/head.acmp"))?)
}

#[test]
fn archive_failure_leaves_head_version_and_terminal_jobs_unchanged() -> TestResult {
  block_on(Box::pin(async {
    let obj = FaultStore::default();
    let scope = "gv3-19-fail";
    let store = CompactionsStore::new(obj.clone(), scope);
    seed_failed_jobs(&store, 64).await?;
    let head_key = head_obj_key(scope)?;
    let (job_id, epoch) = plan_and_claim(&store, 65).await?;
    let head_before = obj.get(&head_key).await?;
    let rec_before = store.load_record().await?;
    assert_eq!(rec_before.state.job_li.len(), 65);

    obj.fail_history_put.set(true);
    let failed = store
      .mark_failed(job_id, "gv3-w", epoch, "evict trigger", 1_099)
      .await;
    assert!(matches!(failed, Err(CompactErr::Unavailable(_))));
    let head_after = obj.get(&head_key).await?;
    assert_eq!(head_after.meta.version, head_before.meta.version);
    assert_eq!(head_after.data, head_before.data);
    let rec_after = store.load_record().await?;
    assert_eq!(rec_after.state.version, rec_before.state.version);
    assert_eq!(rec_after.state.job_li, rec_before.state.job_li);
    assert!(store.list_versioned_checkpoints().await?.is_empty());

    obj.fail_history_put.set(false);
    store
      .mark_failed(job_id, "gv3-w", epoch, "evict trigger", 1_099)
      .await?;
    let rec_final = store.load_record().await?;
    assert_eq!(rec_final.state.version, rec_before.state.version + 1);
    assert_eq!(rec_final.state.job_li.len(), 64);
    let history = store.list_versioned_checkpoints().await?;
    assert_eq!(history.len(), 1);
    let entry = history.first().ok_or("missing history checkpoint")?;
    let raw = obj.get(&entry.2).await?;
    let archived = decode_record(&raw.data)?;
    assert_eq!(archived.state.job_li.len(), 1);
    let evicted = archived.state.job_li.first().ok_or("missing evicted job")?;
    assert!(rec_before.state.job_li.iter().any(|j| j.id == evicted.id));
    assert!(rec_final.state.job_li.iter().all(|j| j.id != evicted.id));
    Ok(())
  }))
}

#[test]
fn archive_failure_cannot_happen_after_head_cas_success() -> TestResult {
  block_on(Box::pin(async {
    let obj = FaultStore::default();
    let scope = "gv3-19-order";
    let store = CompactionsStore::new(obj.clone(), scope);
    seed_failed_jobs(&store, 64).await?;
    let head_key = head_obj_key(scope)?;
    let (job_id, epoch) = plan_and_claim(&store, 65).await?;
    let head_before = obj.get(&head_key).await?;
    let rec_before = store.load_record().await?;
    obj.head_put_cnt.set(0);
    obj.history_put_cnt.set(0);
    obj.fail_history_after_head_put.set(true);

    let updated = store
      .mark_failed(job_id, "gv3-w", epoch, "commit ok", 1_099)
      .await?;
    assert_eq!(updated.id, job_id);
    let head_after = obj.get(&head_key).await?;
    // MemObjStore assigns one global monotonically increasing version to every write,
    // so the archive write and the head CAS each consume one version.
    assert_eq!(head_after.meta.version, head_before.meta.version + 2);
    assert_eq!(obj.head_put_cnt.get(), 1);
    assert_eq!(obj.history_put_cnt.get(), 1);
    let history = store.list_versioned_checkpoints().await?;
    assert_eq!(history.len(), 1);
    let rec = store.load_record().await?;
    assert_eq!(rec.state.version, rec_before.state.version + 1);
    assert_eq!(rec.state.job_li.len(), 64);
    Ok(())
  }))
}

#[test]
fn archive_is_idempotently_overwritten_after_cas_conflict_retry() -> TestResult {
  block_on(Box::pin(async {
    let obj = FaultStore::default();
    let scope = "gv3-19-conflict";
    let store = CompactionsStore::new(obj.clone(), scope);
    seed_failed_jobs(&store, 64).await?;
    let head_key = head_obj_key(scope)?;
    let (job_id, epoch) = plan_and_claim(&store, 65).await?;
    let head_before = obj.get(&head_key).await?;
    let rec_before = store.load_record().await?;
    obj.history_put_cnt.set(0);
    obj.conflict_next_head.set(true);

    let conflict = store
      .mark_failed(job_id, "gv3-w", epoch, "conflict", 1_099)
      .await;
    assert!(matches!(conflict, Err(CompactErr::CasConflict)));
    let head_after = obj.get(&head_key).await?;
    assert_eq!(head_after.meta.version, head_before.meta.version);
    assert_eq!(head_after.data, head_before.data);
    let rec_after = store.load_record().await?;
    assert_eq!(rec_after.state.job_li, rec_before.state.job_li);
    assert_eq!(obj.history_put_cnt.get(), 1);
    let first_history = store.list_versioned_checkpoints().await?;
    assert_eq!(first_history.len(), 1);
    let first_key = first_history
      .first()
      .ok_or("missing first history key")?
      .2
      .as_str()
      .to_owned();

    store
      .mark_failed(job_id, "gv3-w", epoch, "conflict", 1_099)
      .await?;
    assert_eq!(obj.history_put_cnt.get(), 2);
    let history = store.list_versioned_checkpoints().await?;
    assert_eq!(history.len(), 1);
    let entry = history.first().ok_or("missing retried history key")?;
    assert_eq!(entry.2.as_str(), first_key.as_str());
    let raw = obj.get(&entry.2).await?;
    let archived = decode_record(&raw.data)?;
    assert_eq!(archived.state.job_li.len(), 1);
    let rec_final = store.load_record().await?;
    assert_eq!(rec_final.state.version, rec_before.state.version + 1);
    assert_eq!(rec_final.state.job_li.len(), 64);
    Ok(())
  }))
}
