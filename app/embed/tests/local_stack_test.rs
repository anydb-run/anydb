//! Persistence and restart tests over the real `DiskObjStore + HybridCache + ShardMgr` stack.

#![cfg(feature = "local")]

use std::{
  env,
  fmt::Display,
  fs,
  path::PathBuf,
  pin::pin,
  process,
  task::{Context, Poll, Waker},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb::local::{EPOCH_FILE, LocalCfg, LocalError, NamespaceUsageDelta, open_local};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_obj::{ListPageReq, ObjStore};

fn box_err<E: Display>(err: E) -> Box<str> {
  Box::from(err.to_string())
}

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  env::temp_dir().join(format!("anydb-embed-local-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[hio::test]
async fn local_stack_persists_across_restart() -> Result<(), Box<str>> {
  let dir = CleanDir(temp_root("restart"));
  let key = b"embed/local/key";
  let value = b"persisted-value";

  let node = open_local(&dir.0, LocalCfg::default())
    .await
    .map_err(box_err)?;
  let kv = node.kv_store();
  let fence = kv.shard_fence(key).map_err(box_err)?;
  let mut txn = kv.begin(None).await.map_err(box_err)?;
  txn.put(key.to_vec(), value.to_vec()).map_err(box_err)?;
  txn.commit(&[fence], None).await.map_err(box_err)?;
  node.flush().await.map_err(box_err)?;

  let obj = node.obj_store();
  let sst_page = obj
    .list_page(&ListPageReq::prefix("shard/0/sst/", 8))
    .await
    .map_err(box_err)?;
  assert!(
    !sst_page.item_li.is_empty(),
    "flush must publish at least one real SST object"
  );
  assert!(
    dir.0.join("cache").is_dir(),
    "region cache directory must exist on disk"
  );
  assert!(
    dir.0.join("obj").is_dir(),
    "object store directory must exist on disk"
  );
  node.close().await.map_err(box_err)?;

  let reopened = open_local(&dir.0, LocalCfg::default())
    .await
    .map_err(box_err)?;
  let reopened_kv = reopened.kv_store();
  let got = reopened_kv.get(key, None, None).await.map_err(box_err)?;
  assert_eq!(got.as_deref(), Some(&value[..]));
  reopened.close().await.map_err(box_err)?;
  Ok(())
}

#[hio::test]
async fn local_commit_meter_tracks_namespace_deltas() -> Result<(), Box<str>> {
  let dir = CleanDir(temp_root("meter"));
  let node = open_local(&dir.0, LocalCfg::default())
    .await
    .map_err(box_err)?;
  assert!(node.usage_snapshot().is_zero());
  assert_eq!(node.commit_meter().commit_cnt(), 0);

  let kv = node.kv_store();
  let fence = kv.shard_fence(b"t_row_01").map_err(box_err)?;
  let fences = [fence];
  let mut txn = kv.begin(None).await.map_err(box_err)?;
  txn
    .put(b"t_row_01".to_vec(), b"payload_t1".to_vec())
    .map_err(box_err)?;
  txn
    .put(b"m_cat_01".to_vec(), b"cat_m1".to_vec())
    .map_err(box_err)?;
  txn
    .put(b"o_obj_01".to_vec(), b"obj_o1".to_vec())
    .map_err(box_err)?;
  txn
    .put(b"z_ignored".to_vec(), b"ignored_val".to_vec())
    .map_err(box_err)?;
  txn.commit(&fences, None).await.map_err(box_err)?;

  let snap1 = node.usage_snapshot();
  assert_eq!(
    snap1,
    NamespaceUsageDelta {
      data_bytes: 18,
      catalog_meta_bytes: 14,
      obj_meta_bytes: 14,
      write_rows: 3,
    }
  );
  assert_eq!(node.commit_meter().commit_cnt(), 1);

  let mut txn_upd = kv.begin(None).await.map_err(box_err)?;
  txn_upd
    .put(b"t_row_01".to_vec(), b"v2".to_vec())
    .map_err(box_err)?;
  txn_upd.delete(b"o_obj_01".to_vec()).map_err(box_err)?;
  txn_upd.commit(&fences, None).await.map_err(box_err)?;

  let snap2 = node.usage_snapshot();
  assert_eq!(
    snap2,
    NamespaceUsageDelta {
      data_bytes: 10,
      catalog_meta_bytes: 14,
      obj_meta_bytes: 0,
      write_rows: 2,
    }
  );
  assert_eq!(node.commit_meter().commit_cnt(), 2);

  let mut txn_rb = kv.begin(None).await.map_err(box_err)?;
  txn_rb
    .put(b"t_rb".to_vec(), b"rollback_val".to_vec())
    .map_err(box_err)?;
  txn_rb
    .put(b"m_rb".to_vec(), b"rollback_meta".to_vec())
    .map_err(box_err)?;
  txn_rb.rollback().await.map_err(box_err)?;
  assert_eq!(node.usage_snapshot(), snap2);
  assert_eq!(node.commit_meter().commit_cnt(), 2);

  node.close().await.map_err(box_err)?;
  Ok(())
}

#[hio::test]
async fn local_epoch_atomic_write_increments_and_replaces_stale_tmp() -> Result<(), Box<str>> {
  Box::pin(async {
    let dir = CleanDir(temp_root("epoch-atomic"));
    let epoch_path = dir.0.join(EPOCH_FILE);
    let tmp_path = dir.0.join(format!("{EPOCH_FILE}.tmp"));

    let node1 = open_local(&dir.0, LocalCfg::default())
      .await
      .map_err(box_err)?;
    assert_eq!(node1.lease().epoch.get(), 1);
    assert_eq!(fs::read_to_string(&epoch_path).map_err(box_err)?, "1");
    assert!(
      !tmp_path.exists(),
      "atomic rename must leave no temporary epoch file"
    );
    node1.close().await.map_err(box_err)?;

    fs::write(&tmp_path, b"torn-crash-payload").map_err(box_err)?;
    let node2 = open_local(&dir.0, LocalCfg::default())
      .await
      .map_err(box_err)?;
    assert_eq!(node2.lease().epoch.get(), 2);
    assert_eq!(fs::read_to_string(&epoch_path).map_err(box_err)?, "2");
    assert!(
      !tmp_path.exists(),
      "stale temporary epoch file must be replaced and removed on reopen"
    );
    node2.close().await.map_err(box_err)?;
    Ok(())
  })
  .await
}

#[hio::test]
async fn local_epoch_corrupt_file_fails_closed_without_overwrite() -> Result<(), Box<str>> {
  Box::pin(async {
    let dir = CleanDir(temp_root("epoch-corrupt"));
    let epoch_path = dir.0.join(EPOCH_FILE);
    let tmp_path = dir.0.join(format!("{EPOCH_FILE}.tmp"));
    fs::create_dir_all(&dir.0).map_err(box_err)?;
    fs::write(&epoch_path, b"not-an-epoch").map_err(box_err)?;

    let err = match open_local(&dir.0, LocalCfg::default()).await {
      Ok(_) => return Err(Box::from("corrupt local_epoch must fail closed")),
      Err(err) => err,
    };
    assert!(
      matches!(err, LocalError::InvalidEpoch),
      "expected InvalidEpoch, got {err}"
    );
    assert_eq!(fs::read(&epoch_path).map_err(box_err)?, b"not-an-epoch");
    assert!(
      !tmp_path.exists(),
      "failed epoch read must not stage a temporary file"
    );
    Ok(())
  })
  .await
}

#[test]
fn open_local_without_runtime_returns_no_runtime_error() -> Result<(), Box<str>> {
  let dir = CleanDir(temp_root("no-rt"));
  let fut = open_local(&dir.0, LocalCfg::default());
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  let Poll::Ready(res) = pinned.as_mut().poll(&mut cx) else {
    return Err(Box::from(
      "open_local without runtime must fail immediately",
    ));
  };
  let err = match res {
    Ok(_) => return Err(Box::from("open_local without runtime must fail")),
    Err(err) => err,
  };
  assert!(
    matches!(err, LocalError::NoRuntime),
    "expected NoRuntime, got {err}"
  );
  Ok(())
}
