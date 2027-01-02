//! LR2_08 regression tests: `list_page_in_pool` mid-page truncation, cursor integrity,
//! `scan.limit` shrinking, and `has_live_objects_in_pool` scan-cap completeness.

use core::{error::Error, future::Future, slice::from_ref};
use std::{cell::RefCell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestCluster = PoolCluster<MemObjStore, FaultMeta>;

const POOL_IDX_PREFIX: &str = "sys/pool/idx/";

#[derive(Clone, Default)]
struct MetaMode {
  ignore_limit_drop_cursor: bool,
  max_page_rows: Option<usize>,
  override_cursor: Option<ListCursor>,
  recorded_limits: Vec<usize>,
}

#[derive(Clone)]
struct FaultMeta {
  inner: MemObjStore,
  mode: Rc<RefCell<MetaMode>>,
}

impl FaultMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      mode: Rc::new(RefCell::new(MetaMode::default())),
    }
  }

  fn set_mode(&self, mode: MetaMode) {
    *self.mode.borrow_mut() = mode;
  }

  fn recorded_limits(&self) -> Vec<usize> {
    self.mode.borrow().recorded_limits.clone()
  }

  async fn collect_all_after(&self, req: &ListPageReq) -> ObjResult<Vec<ObjData>> {
    let mut rows = Vec::new();
    let mut cursor = req.start_after.clone();
    loop {
      let step = ListPageReq {
        prefix: req.prefix.clone(),
        start_after: cursor,
        limit: ReadPageReq::MAX_ITEM,
      };
      let page = self.inner.read_page(ReadPageReq::Scan(&step)).await?;
      rows.extend(page.item_li);
      let Some(next) = page.next_cursor else {
        break;
      };
      cursor = Some(next);
    }
    Ok(rows)
  }
}

impl ObjStore for FaultMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    let ReadPageReq::Scan(scan) = req else {
      return self.inner.read_page(req).await;
    };
    if !scan.prefix.as_ref().starts_with(POOL_IDX_PREFIX) {
      return self.inner.read_page(ReadPageReq::Scan(scan)).await;
    }
    let (ignore_limit_drop_cursor, max_page_rows, override_cursor) = {
      let mut mode = self.mode.borrow_mut();
      mode.recorded_limits.push(scan.limit);
      (
        mode.ignore_limit_drop_cursor,
        mode.max_page_rows,
        mode.override_cursor.clone(),
      )
    };
    if ignore_limit_drop_cursor {
      let item_li = self.collect_all_after(scan).await?;
      return Ok(ReadPage {
        item_li,
        next_cursor: override_cursor,
      });
    }
    let effective_limit = max_page_rows.map_or(scan.limit, |cap| scan.limit.min(cap));
    let capped = ListPageReq {
      prefix: scan.prefix.clone(),
      start_after: scan.start_after.clone(),
      limit: effective_limit,
    };
    let mut page = self.inner.read_page(ReadPageReq::Scan(&capped)).await?;
    if let Some(cur) = override_cursor {
      page.next_cursor = Some(cur);
    }
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn k(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn make_pool_cfg(pool_id: u32, prefix: &str) -> TestResult<PoolCfg<MemObjStore>> {
  let drives: Vec<_> = (0..3)
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  Ok(PoolCfg::new(
    PoolId(pool_id),
    EcProfile::new(2, 1, 4096)?,
    100,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li: drives,
    }],
  ))
}

async fn open_two_pool_cluster(meta: &FaultMeta) -> TestResult<TestCluster> {
  let p1 = make_pool_cfg(1, "p1")?;
  let p2 = make_pool_cfg(2, "p2")?;
  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1]).await?;
  let ticket = cluster.preflight_expand(p2)?;
  cluster.commit_expand_persisted(ticket).await?;
  Ok(cluster)
}

async fn seed_into_pool(cluster: &TestCluster, pool_id: PoolId, keys: &[String]) -> TestResult {
  // Freeze the other pool so targeted objects deterministically land in `pool_id`.
  let other = if pool_id == PoolId(1) {
    PoolId(2)
  } else {
    PoolId(1)
  };
  cluster.set_pool_weight_persisted(other, 0).await?;
  cluster.set_pool_weight_persisted(pool_id, 100).await?;
  for raw in keys {
    let key = k(raw)?;
    cluster.put_ec(&key, raw.as_bytes(), raw_absent()).await?;
  }
  cluster.set_pool_weight_persisted(other, 100).await?;
  Ok(())
}

fn run_test<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  Runtime::new()?.block_on(Box::pin(fut))
}

#[test]
fn lr2_08_list_page_in_pool_mid_page_limit_without_backend_cursor() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let cluster = open_two_pool_cluster(&meta).await?;
    let p1_keys: Vec<String> = (0..5).map(|i| format!("p1/k-{i}")).collect();
    seed_into_pool(&cluster, PoolId(1), &p1_keys).await?;

    meta.set_mode(MetaMode {
      ignore_limit_drop_cursor: true,
      ..MetaMode::default()
    });

    let mut collected = Vec::new();
    let mut cursor = None;
    loop {
      let page = cluster
        .list_page_in_pool(
          PoolId(1),
          &ListPageReq {
            prefix: "p1/".into(),
            start_after: cursor,
            limit: 2,
          },
        )
        .await?;
      collected.extend(page.item_li.into_iter().map(|m| m.key.as_str().to_owned()));
      if !page.truncated {
        assert!(page.next_cursor.is_none());
        break;
      }
      cursor = page.next_cursor;
      assert!(cursor.is_some(), "truncated page must carry a cursor");
    }
    assert_eq!(collected, p1_keys);
    Ok(())
  })
}

#[test]
fn lr2_08_list_page_in_pool_mid_page_scan_cap_without_backend_cursor() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let cluster = open_two_pool_cluster(&meta).await?;
    let p2_keys: Vec<String> = (0..300).map(|i| format!("z/{i:04}")).collect();
    let tail_key = "z/0300".to_owned();
    seed_into_pool(&cluster, PoolId(2), &p2_keys).await?;
    seed_into_pool(&cluster, PoolId(1), from_ref(&tail_key)).await?;

    // Reverse index skips all 300 Pool 2 entries in O(1) without scanning OBJ_ENTRY_PREFIX.
    let fast_p1 = cluster
      .list_page_in_pool(
        PoolId(1),
        &ListPageReq {
          prefix: "z/".into(),
          start_after: None,
          limit: 1,
        },
      )
      .await?;
    assert!(!fast_p1.truncated);
    assert_eq!(
      fast_p1
        .item_li
        .iter()
        .map(|m| m.key.as_str())
        .collect::<Vec<_>>(),
      vec!["z/0300"]
    );
    assert_eq!(meta.recorded_limits(), vec![2]);

    // Stale reverse-index tombstones exceeding scan_cap still paginate cleanly mid-page.
    let stale_keys: Vec<String> = (0..260).map(|i| format!("z/{i:04}")).collect();
    for raw in &stale_keys {
      let idx_key = k(&format!("sys/pool/idx/00000001/{raw}"))?;
      meta.put(&idx_key, &[0_u8; 20], raw_absent()).await?;
    }
    meta.mode.borrow_mut().recorded_limits.clear();
    meta.set_mode(MetaMode {
      ignore_limit_drop_cursor: true,
      ..MetaMode::default()
    });

    let first = cluster
      .list_page_in_pool(
        PoolId(1),
        &ListPageReq {
          prefix: "z/".into(),
          start_after: None,
          limit: 1,
        },
      )
      .await?;
    assert!(first.item_li.is_empty());
    assert!(first.truncated);
    assert_eq!(
      first.next_cursor.as_ref().map(ListCursor::as_str),
      Some("z/0255")
    );

    let second = cluster
      .list_page_in_pool(
        PoolId(1),
        &ListPageReq {
          prefix: "z/".into(),
          start_after: first.next_cursor,
          limit: 1,
        },
      )
      .await?;
    assert!(!second.truncated);
    let got: Vec<_> = second.item_li.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(got, vec!["z/0300"]);

    assert!(cluster.has_live_objects_in_pool(PoolId(1)).await?);
    assert!(cluster.delete_ec(&k(&tail_key)?).await?);
    assert!(!cluster.has_live_objects_in_pool(PoolId(1)).await?);
    Ok(())
  })
}

#[test]
fn lr2_08_list_page_in_pool_cursor_integrity_mid_page_vs_end_of_page() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let cluster = open_two_pool_cluster(&meta).await?;
    let p2_keys: Vec<String> = (0..300).map(|i| format!("c/{i:04}")).collect();
    seed_into_pool(&cluster, PoolId(2), &p2_keys).await?;

    // Seed stale reverse-index entries in Pool 1 (since Pool 2 objects do not pollute Pool 1's index).
    for i in 0..300_u32 {
      let idx_key = k(&format!("sys/pool/idx/00000001/c/{i:04}"))?;
      meta.put(&idx_key, &[0_u8; 20], raw_absent()).await?;
    }

    // Mid-page stop must skip the end-of-page `prev == next_cursor` check.
    meta.set_mode(MetaMode {
      ignore_limit_drop_cursor: true,
      override_cursor: Some(ListCursor::new("sys/pool/idx/00000001/mismatch")),
      ..MetaMode::default()
    });
    let mid = cluster
      .list_page_in_pool(
        PoolId(1),
        &ListPageReq {
          prefix: "c/".into(),
          start_after: None,
          limit: 1,
        },
      )
      .await?;
    assert!(mid.truncated);
    assert_eq!(
      mid.next_cursor.as_ref().map(ListCursor::as_str),
      Some("c/0255")
    );

    // Re-seed stale entries (cleaned by the first scan) and confirm end-of-page cursor check.
    for i in 0..300_u32 {
      let idx_key = k(&format!("sys/pool/idx/00000001/c/{i:04}"))?;
      meta
        .put(
          &idx_key,
          &[0_u8; 20],
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await?;
    }
    meta.set_mode(MetaMode {
      ignore_limit_drop_cursor: false,
      override_cursor: Some(ListCursor::new("sys/pool/idx/00000001/mismatch")),
      ..MetaMode::default()
    });
    let err = cluster
      .list_page_in_pool(
        PoolId(1),
        &ListPageReq {
          prefix: "c/".into(),
          start_after: None,
          limit: 1,
        },
      )
      .await
      .err()
      .ok_or("expected cursor mismatch error")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::Protocol(_))));
    Ok(())
  })
}

#[test]
fn lr2_08_list_page_in_pool_shrinks_scan_limit_to_remaining_scan_cap() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let cluster = open_two_pool_cluster(&meta).await?;
    for i in 0..260_u32 {
      let idx_key = k(&format!("sys/pool/idx/00000001/s/{i:04}"))?;
      meta.put(&idx_key, &[0_u8; 20], raw_absent()).await?;
    }

    meta.set_mode(MetaMode {
      max_page_rows: Some(100),
      ..MetaMode::default()
    });
    let page = cluster
      .list_page_in_pool(
        PoolId(1),
        &ListPageReq {
          prefix: "s/".into(),
          start_after: None,
          limit: 1,
        },
      )
      .await?;
    assert!(page.truncated);
    assert_eq!(
      page.next_cursor.as_ref().map(ListCursor::as_str),
      Some("s/0255")
    );
    assert_eq!(meta.recorded_limits(), vec![2, 254, 154, 54]);
    Ok(())
  })
}
