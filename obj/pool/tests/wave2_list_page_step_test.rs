//! Wave 2 regression tests: bounded `list_page_ec_step` across dense tombstones
//! and full S3 `list_page_ec` compatibility.

use core::{error::Error, time::Duration};
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  DeleteCond, DeleteMatch, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, PutMatch, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use hio::{Runtime, time::sleep};

type TestResult = Result<(), Box<dyn Error>>;

const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";

#[derive(Clone, Default)]
struct TombstoneRetainingMeta {
  inner: MemObjStore,
  read_page_cnt: Rc<Cell<usize>>,
  read_page_delay: Rc<Cell<Duration>>,
  inject_delete_conflict_then_get_err: Rc<Cell<bool>>,
  fail_next_meta_get: Rc<Cell<bool>>,
}

impl ObjStore for TombstoneRetainingMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with(OBJ_ENTRY_PREFIX)
      && matches!(cond.match_cond, PutMatch::IfVersion(_))
      && self.inject_delete_conflict_then_get_err.replace(false)
    {
      self.fail_next_meta_get.set(true);
      return Err(ObjErr::VersionConflict {
        expected: 1,
        actual: 2,
      });
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with(OBJ_ENTRY_PREFIX) && self.fail_next_meta_get.replace(false) {
      return Err(ObjErr::Backend(
        "injected catalog read error during delete conflict resolution".into(),
      ));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    // Retain the committed Tombstone record written under `sys/pool/obj/` so
    // catalog scans exercise dense uncompacted tombstone ranges.
    if key.as_str().starts_with(OBJ_ENTRY_PREFIX) {
      return Ok(true);
    }
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if let ReadPageReq::Scan(scan) = &req
      && scan.prefix.starts_with(OBJ_ENTRY_PREFIX)
    {
      self
        .read_page_cnt
        .set(self.read_page_cnt.get().saturating_add(1));
      let delay = self.read_page_delay.get();
      if !delay.is_zero() {
        sleep(delay).await;
      }
    }
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_pool_cfg(prefix: &str) -> PoolCfg<MemObjStore> {
  let profile = single_drive_profile(4096);
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

#[test]
fn list_page_ec_step_bounds_raw_pages_across_dense_tombstones_and_resumes() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = TombstoneRetainingMeta::default();
    let cfg = make_pool_cfg("w2-step");
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;

    let total_keys = 1200_u32;
    let deleted_keys = 1150_u32;
    for i in 0..total_keys {
      let key = ObjKey::parse(&format!("w2/item/{i:04}"))?;
      pool
        .put_ec(&key, &[i as u8; 16], PutCond::if_absent())
        .await?;
    }
    for i in 0..deleted_keys {
      let key = ObjKey::parse(&format!("w2/item/{i:04}"))?;
      assert!(pool.delete_ec(&key).await?);
    }

    // Step across the dense tombstone prefix with max_raw_pages = 4.
    meta.read_page_cnt.set(0);
    let mut cursor: Option<ListCursor> = None;
    let mut collected = Vec::new();
    let mut step_cnt = 0_usize;
    let mut saw_exhausted = false;

    loop {
      let req = ListPageReq {
        prefix: Box::from("w2/item/"),
        start_after: cursor.clone(),
        limit: 16,
      };
      let step = pool.list_page_ec_step(&req, 4, None).await?;
      step_cnt = step_cnt.saturating_add(1);
      assert!(step.page.valid_for(&req));
      assert!(
        step.raw_pages_scanned <= 4,
        "step exceeded raw page cap: {}",
        step.raw_pages_scanned
      );
      if step.exhausted_budget {
        saw_exhausted = true;
        assert!(
          step.cursor_progress.is_some(),
          "exhausted step must return cursor_progress"
        );
      }
      if let (Some(prev), Some(next)) = (&cursor, &step.cursor_progress) {
        assert!(
          next.as_str() > prev.as_str(),
          "cursor_progress must strictly advance: prev={}, next={}",
          prev.as_str(),
          next.as_str()
        );
      }
      for item in step.page.item_li {
        collected.push(item.key.as_str().to_owned());
      }
      if !step.page.truncated && !step.exhausted_budget {
        break;
      }
      cursor = step.cursor_progress;
      assert!(step_cnt < 100, "stepped scan failed to converge");
    }

    assert!(
      saw_exhausted,
      "expected dense tombstones to trigger bounded exhausted_budget step"
    );
    let expected: Vec<String> = (deleted_keys..total_keys)
      .map(|i| format!("w2/item/{i:04}"))
      .collect();
    assert_eq!(collected, expected);

    // Full list_page_ec remains 100% compatible across the same tombstone range.
    let page1 = pool
      .list_page_ec(&ListPageReq::prefix("w2/item/", 30))
      .await?;
    assert_eq!(page1.item_li.len(), 30);
    assert!(page1.truncated);
    let page2 = pool
      .list_page_ec(&ListPageReq {
        prefix: Box::from("w2/item/"),
        start_after: page1.next_cursor,
        limit: 30,
      })
      .await?;
    assert_eq!(page2.item_li.len(), 20);
    assert!(!page2.truncated);
    let combined: Vec<String> = page1
      .item_li
      .into_iter()
      .chain(page2.item_li)
      .map(|m| m.key.as_str().to_owned())
      .collect();
    assert_eq!(combined, expected);

    // Duration budget stops step early even when max_raw_pages is larger.
    meta.read_page_delay.set(Duration::from_millis(12));
    let dur_step = pool
      .list_page_ec_step(
        &ListPageReq::prefix("w2/item/", 16),
        16,
        Some(Duration::from_millis(18)),
      )
      .await?;
    assert!(dur_step.exhausted_budget);
    assert!(
      dur_step.raw_pages_scanned <= 2,
      "duration cap must stop scan early: raw_pages={}",
      dur_step.raw_pages_scanned
    );
    assert!(dur_step.cursor_progress.is_some());
    Ok(())
  }))
}

#[test]
fn list_page_ec_step_sets_pre_live_cursor_and_propagates_delete_get_error() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = TombstoneRetainingMeta::default();
    let cfg = make_pool_cfg("w2-prelive");
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;
    let payload = vec![0x33_u8; 1024];

    // Seed 20 keys; delete 0..16 so 16..20 are live behind dense tombstones.
    let mut keys = Vec::new();
    for idx in 0..20_u32 {
      let key = ObjKey::parse(&format!("pl/item-{idx:04}"))?;
      pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
      keys.push(key);
    }
    for key in keys.iter().take(16) {
      assert!(pool.delete_ec(key).await?);
    }

    // `limit = 16` requests 17 raw rows (0..16 tombstones + first live `item-0016`) on page 1,
    // then hits the 1 ms duration cap with 1 live item and `pre_live_cursor = "pl/item-0015"`.
    meta.read_page_delay.set(Duration::from_millis(12));
    let step = pool
      .list_page_ec_step(
        &ListPageReq::prefix("pl/item-", 16),
        16,
        Some(Duration::from_millis(1)),
      )
      .await?;
    assert!(step.exhausted_budget);
    assert_eq!(step.page.item_li.len(), 1);
    assert_eq!(step.page.item_li[0].key.as_str(), "pl/item-0016");
    assert_eq!(
      step.pre_live_cursor.as_ref().map(ListCursor::as_str),
      Some("pl/item-0015")
    );
    meta.read_page_delay.set(Duration::ZERO);

    // Resuming from pre_live_cursor must NOT skip the first live item-0016.
    let resumed = pool
      .list_page_ec(&ListPageReq {
        prefix: Box::from("pl/item-"),
        start_after: step.pre_live_cursor,
        limit: 16,
      })
      .await?;
    assert_eq!(
      resumed
        .item_li
        .iter()
        .map(|m| m.key.as_str())
        .collect::<Vec<_>>(),
      vec![
        "pl/item-0016",
        "pl/item-0017",
        "pl/item-0018",
        "pl/item-0019",
      ]
    );
    let target_ver = resumed.item_li[0].version;

    // Conditional delete encountering VersionConflict + subsequent meta get error must propagate
    // the Backend error rather than masking it as VersionConflict.
    meta.inject_delete_conflict_then_get_err.set(true);
    let del_err = pool
      .delete(
        &keys[16],
        DeleteCond {
          fence: None,
          match_cond: DeleteMatch::IfVersion(target_ver),
        },
      )
      .await
      .expect_err("injected catalog get failure must propagate");
    assert!(
      matches!(del_err, ObjErr::Backend(_)),
      "expected ObjErr::Backend propagation, got {del_err:?}"
    );
    Ok(())
  }))
}
