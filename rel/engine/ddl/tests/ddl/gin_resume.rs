//! GIN backfill cursor durability across pages and a mid-build failure.

use core::cell::Cell;
use std::{cell::RefCell, rc::Rc};

use anydb_base::{ColId, IndexId, TimeoutBudget, TimeoutKind};
use anydb_catalog::{FIRST_USER_OID, IndexKind, IndexMeta, TableMeta};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error, GinBackfillHost, GinPage, IndexBuildReq,
};
use anydb_index::Handle;
use anydb_store::TableStore;
use hio::MockRuntime;
use hio_sync::AbortToken;
use ordkey::next_key;

use super::common::{
  RecordingSafePoint, TestCluster, TestResult, abort_token, backend, begin, call, row_n,
  safe_point_req, seed_parent, table_meta,
};

/// Host that records every page it accepts without writing index rows.
struct CountingHost {
  applied_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl GinBackfillHost for CountingHost {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> anydb_ddl::Result<usize> {
    for (key, _) in page.row_li {
      self.applied_key_li.borrow_mut().push(key.clone());
    }
    Ok(page.row_li.len())
  }
}

/// Host that fails its second page without applying it.
struct AbortSecondPageHost {
  applied_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
  page_cnt: Cell<usize>,
}

impl GinBackfillHost for AbortSecondPageHost {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> anydb_ddl::Result<usize> {
    let seen = self.page_cnt.get();
    self.page_cnt.set(seen.saturating_add(1));
    if seen > 0 {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    for (key, _) in page.row_li {
      self.applied_key_li.borrow_mut().push(key.clone());
    }
    Ok(page.row_li.len())
  }
}

async fn seed_gin_table(cluster: &TestCluster) -> TestResult<(TableMeta, Vec<Vec<u8>>)> {
  seed_parent(cluster, 1).await?;
  let meta = table_meta(1, 60, 61_440);
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut writer = begin(cluster).await?;
  for handle in 1..=3 {
    store.insert(&mut writer, &Handle::Int(handle), &row_n(handle, "alpha"))?;
  }
  writer.commit().await?;
  let key_li = (1..=3_i64)
    .map(|handle| store.row_key(&Handle::Int(handle)))
    .collect();
  Ok((meta, key_li))
}

fn gin_index() -> IndexMeta {
  IndexMeta::new(
    IndexId::new(61),
    "idx_gin_resume",
    FIRST_USER_OID + 61,
    vec![ColId::new(2)],
  )
  .with_kind(IndexKind::Gin { raw: Vec::new() })
}

fn gin_build<'a, G: GinBackfillHost + 'a>(
  gin: &'a mut G,
  abort: &'a AbortToken,
) -> IndexBuildReq<'a, G> {
  IndexBuildReq {
    call: call(abort),
    gin,
  }
}

#[test]
fn a_short_tail_page_still_persists_its_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    let (meta, key_li) = seed_gin_table(&cluster).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let applied = Rc::new(RefCell::new(Vec::new()));
    let mut host = CountingHost {
      applied_key_li: Rc::clone(&applied),
    };
    let report = executor
      .create_index_with_gin(
        &meta,
        gin_index(),
        ColId::new(1),
        // Two rows fill the first page; the third row is a short tail page.
        2,
        safe_point_req(&safe_point, gin_build(&mut host, &abort)),
      )
      .await?;
    let history = executor
      .queue()
      .history(report.shard, TimeoutBudget::empty())
      .await?;
    let job = history
      .iter()
      .find(|job| job.job_id == report.job_id)
      .ok_or("archived GIN job is missing")?;
    let cursor = job.checkpoint()?.cursor;
    let tail = key_li.last().ok_or("missing tail row")?;
    assert_eq!(
      cursor,
      next_key(tail),
      "the tail page cursor must be persisted exactly after the last applied row"
    );
    assert_eq!(applied.borrow().len(), 3);
    Ok(())
  }))
}

#[test]
fn a_crash_after_committed_pages_resumes_from_the_durable_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    let (meta, key_li) = seed_gin_table(&cluster).await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let applied = Rc::new(RefCell::new(Vec::new()));
    let mut host = AbortSecondPageHost {
      applied_key_li: Rc::clone(&applied),
      page_cnt: Cell::new(0),
    };
    let err = executor
      .create_index_with_gin(
        &meta,
        gin_index(),
        ColId::new(1),
        2,
        safe_point_req(&safe_point, gin_build(&mut host, &abort)),
      )
      .await
      .err()
      .ok_or("the aborted build must fail")?;
    assert!(matches!(err, Error::Timeout(_)));
    let shard = executor.queue().shard_of(meta.org_id.get());
    let history = executor
      .queue()
      .history(shard, TimeoutBudget::empty())
      .await?;
    let job = history.last().ok_or("the failed job must stay archived")?;
    let cursor = job.checkpoint()?.cursor;
    let committed_prefix = key_li.get(1).ok_or("missing second row")?;
    assert_eq!(
      cursor,
      next_key(committed_prefix),
      "the durable cursor must stop exactly after the committed prefix"
    );
    assert_eq!(
      applied.borrow().len(),
      2,
      "the aborted page must not be reported as committed"
    );
    Ok(())
  }))
}
