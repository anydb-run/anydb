//! Regression tests for OS5_27 shared path consolidation and strict !truncated pagination.

use core::error::Error;
use std::{cell::RefCell, rc::Rc};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  SafeGc, ScopeGcTracker, discover_scope_li, load_live_sst_snapshot_from_obj, sst_obj_key,
};
use anydb_kv_format::{
  Manifest, SstMeta, VersionEdit, encode_manifest, encode_version_edit, manifest_edit_key,
  shard_manifest_key, sst_prefix_for_scope,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, SstId};
use anydb_spi_obj::{
  ListCursor, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Default)]
struct SpuriousCursorObj {
  inner: MemObjStore,
  list_reqs: Rc<RefCell<Vec<Box<str>>>>,
  spurious_cursor_when_complete: Rc<RefCell<bool>>,
}

impl ObjStore for SpuriousCursorObj {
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.list_reqs.borrow_mut().push(req.prefix.clone());
    let mut page = self.inner.list_page(req).await?;
    if *self.spurious_cursor_when_complete.borrow() && !page.truncated {
      page.next_cursor = Some(ListCursor::new("spurious/next"));
    }
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn os5_27_discover_and_gc_stop_on_single_page_when_not_truncated() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let obj = SpuriousCursorObj::default();
    let shard_id = 19_u64;
    let scope = "shard/19";

    let mut store = CompactionsStore::new(obj.clone(), scope).with_epoch(Epoch(1));
    store.advance_epoch(Epoch(1)).await?;
    let _ = store.load_state().await?;

    let manifest = Manifest {
      shard_id,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 2,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![SstMeta::new(1, 0, b"a".to_vec(), b"z".to_vec(), 64, 1)],
      checkpoints: Vec::new(),
    };
    let manifest_key = ObjKey::parse(&shard_manifest_key(shard_id))?;
    obj
      .put(
        &manifest_key,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    let edit = VersionEdit {
      shard_id,
      edit_seq: 2,
      epoch: 1,
      next_sst_id: 3,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: vec![SstMeta::new(2, 0, b"b".to_vec(), b"y".to_vec(), 64, 1)],
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
    };
    let edit_key = ObjKey::parse(&manifest_edit_key(shard_id, 2))?;
    obj
      .put(
        &edit_key,
        &encode_version_edit(&edit)?,
        PutCond::overwrite(),
      )
      .await?;

    let orphan_key = sst_obj_key(scope, SstId(9))?;
    assert_eq!(
      orphan_key.as_str(),
      format!("{}00000000000000000009", sst_prefix_for_scope(scope))
    );
    obj
      .put(&orphan_key, b"orphan", PutCond::overwrite())
      .await?;

    *obj.spurious_cursor_when_complete.borrow_mut() = true;

    obj.list_reqs.borrow_mut().clear();
    let scopes = discover_scope_li(&obj).await?;
    assert_eq!(scopes, vec![scope.to_string()]);
    assert_eq!(obj.list_reqs.borrow().len(), 1);

    obj.list_reqs.borrow_mut().clear();
    let snap = load_live_sst_snapshot_from_obj(&obj, scope)
      .await?
      .ok_or("expected manifest snapshot")?;
    assert_eq!(snap.live_sst_li, vec![SstId(1), SstId(2)]);
    assert_eq!(obj.list_reqs.borrow().len(), 1);

    obj.list_reqs.borrow_mut().clear();
    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();
    let _ = gc
      .sweep_scope_if_manifest(10_000, 1_000, &mut tracker)
      .await?;
    let sst_lists = obj
      .list_reqs
      .borrow()
      .iter()
      .filter(|p| p.as_ref() == "shard/19/sst/")
      .count();
    let edit_lists = obj
      .list_reqs
      .borrow()
      .iter()
      .filter(|p| p.as_ref() == "shard/19/manifest.edit/")
      .count();
    assert_eq!(sst_lists, 1);
    assert_eq!(edit_lists, 1);

    Ok(())
  })
}
