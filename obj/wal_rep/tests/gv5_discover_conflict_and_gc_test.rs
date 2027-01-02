//! Regression tests for GV5_26 (discover conflict detection), GV5_27 (shared wire codec),
//! and GV5_29 (GC delete error tracking and batched KeyList list_page fast path).

use core::{error::Error, time::Duration};
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{
  ReplicaNode, WalGcCfg, WalRepStore, WriteVer,
  wire::{RecordKind, SlotState, StateEntry, blob_key_str, parse_blob_key, unary_etag},
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamClass,
};
use anydb_spi_type::Epoch;
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone, Default)]
struct SpyReplicaStore {
  inner: MemObjStore,
  fail_blob_delete: Rc<Cell<bool>>,
  meta_get_cnt: Rc<Cell<usize>>,
  keylist_read_page_cnt: Rc<Cell<usize>>,
}

impl ObjStore for SpyReplicaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("m/") {
      self.meta_get_cnt.set(self.meta_get_cnt.get() + 1);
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
    if key.as_str().starts_with("d/") && self.fail_blob_delete.get() {
      return Err(ObjErr::Backend("injected gc delete failure".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if matches!(req, ReadPageReq::KeyList(_)) {
      self
        .keylist_read_page_cnt
        .set(self.keylist_read_page_cnt.get() + 1);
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

fn make_store() -> ObjResult<(WalRepStore<SpyReplicaStore>, [SpyReplicaStore; 3])> {
  let r0 = SpyReplicaStore::default();
  let r1 = SpyReplicaStore::default();
  let r2 = SpyReplicaStore::default();
  let wal = WalRepStore::with_writer_id(
    vec![
      ReplicaNode::new("n0", r0.clone()),
      ReplicaNode::new("n1", r1.clone()),
      ReplicaNode::new("n2", r2.clone()),
    ],
    7,
  )?;
  Ok((wal, [r0, r1, r2]))
}

#[test]
fn gv5_26_discover_quorum_rejects_same_version_metadata_and_inline_payload_conflicts() -> TestResult
{
  Runtime::new()?.block_on(Box::pin(async {
    let (wal, reps) = make_store()?;
    let key = ObjKey::parse("gv5/conflict")?;
    let mkey = ObjKey::parse("m/gv5/conflict")?;
    let ver = WriteVer {
      epoch: Epoch(1),
      seq: 1,
      writer_id: 7,
      attempt_seq: 1,
    };

    // Case 1: same WriteVer across replicas with conflicting inline bytes.
    let payload_a = b"alpha-payload";
    let payload_b = b"bravo-payload";
    let slot_a = SlotState {
      committed: Some(StateEntry {
        ver,
        kind: RecordKind::Live,
        size_byte: payload_a.len() as u64,
        etag: unary_etag(payload_a, ver.seq),
        checksum: Checksum::compute(ChecksumAlg::Crc32c, payload_a),
        codec: CodecKind::Raw,
        high_entropy_hint: false,
        stream_class: StreamClass::Fresh,
      }),
      committed_data: Some(payload_a.to_vec()),
      prepared: None,
      prepared_data: None,
    };
    let slot_b = SlotState {
      committed: Some(StateEntry {
        ver,
        kind: RecordKind::Live,
        size_byte: payload_b.len() as u64,
        etag: unary_etag(payload_b, ver.seq),
        checksum: Checksum::compute(ChecksumAlg::Crc32c, payload_b),
        codec: CodecKind::Raw,
        high_entropy_hint: false,
        stream_class: StreamClass::Fresh,
      }),
      committed_data: Some(payload_b.to_vec()),
      prepared: None,
      prepared_data: None,
    };
    reps[0]
      .put(&mkey, &slot_a.encode(), PutCond::overwrite())
      .await?;
    reps[1]
      .put(&mkey, &slot_b.encode(), PutCond::overwrite())
      .await?;
    reps[2]
      .put(&mkey, &slot_a.encode(), PutCond::overwrite())
      .await?;

    let err = wal
      .get(&key)
      .await
      .expect_err("same-version conflicting StateEntry metadata must fail closed");
    assert!(
      matches!(err, ObjErr::Protocol(_)),
      "expected ObjErr::Protocol on conflicting records, got {err:?}"
    );

    // Case 2: same WriteVer and identical checksum/size/etag, but differing non-payload metadata.
    let same_entry = StateEntry {
      ver,
      kind: RecordKind::Live,
      size_byte: payload_a.len() as u64,
      etag: unary_etag(payload_a, ver.seq),
      checksum: Checksum::compute(ChecksumAlg::Crc32c, payload_a),
      codec: CodecKind::Raw,
      high_entropy_hint: false,
      stream_class: StreamClass::Fresh,
    };
    let slot_diff_meta = SlotState {
      committed: Some(StateEntry {
        stream_class: StreamClass::ColdRepack,
        ..same_entry
      }),
      committed_data: Some(payload_a.to_vec()),
      prepared: None,
      prepared_data: None,
    };
    reps[1]
      .put(&mkey, &slot_diff_meta.encode(), PutCond::overwrite())
      .await?;
    let meta_err = wal
      .get(&key)
      .await
      .expect_err("same-version conflicting StateEntry fields must fail closed");
    assert!(matches!(meta_err, ObjErr::Protocol(_)));
    Ok(())
  }))
}

#[test]
fn gv5_27_wire_slot_merge_and_blob_key_roundtrip() -> TestResult {
  let ver1 = WriteVer {
    epoch: Epoch(1),
    seq: 10,
    writer_id: 3,
    attempt_seq: 1,
  };
  let ver2 = WriteVer {
    epoch: Epoch(1),
    seq: 11,
    writer_id: 3,
    attempt_seq: 1,
  };
  let bkey = blob_key_str("dir/file", ver2)?;
  assert_eq!(parse_blob_key(bkey.as_str()), Some((ver2, "dir/file")));

  let e1 = StateEntry {
    ver: ver1,
    kind: RecordKind::Live,
    size_byte: 4,
    etag: unary_etag(b"abcd", ver1.seq),
    checksum: Checksum::compute(ChecksumAlg::Crc32c, b"abcd"),
    codec: CodecKind::Raw,
    high_entropy_hint: false,
    stream_class: StreamClass::Fresh,
  };
  let mut slot = SlotState {
    committed: None,
    committed_data: None,
    prepared: Some(e1),
    prepared_data: Some(b"abcd".to_vec()),
  };
  let e2 = StateEntry { ver: ver2, ..e1 };
  slot.merge_from(SlotState {
    committed: Some(e2),
    committed_data: Some(b"abcd".to_vec()),
    prepared: None,
    prepared_data: None,
  });
  assert_eq!(slot.committed, Some(e2));
  assert_eq!(slot.prepared, None);
  let decoded = SlotState::decode(&slot.encode())?;
  assert_eq!(decoded, slot);
  Ok(())
}

#[test]
fn gv5_29_gc_reports_delete_errs_and_list_page_batches_keylist() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (wal, reps) = make_store()?;
    let big_v1 = vec![0x41_u8; 8 * 1024];
    let big_v2 = vec![0x42_u8; 8 * 1024];
    let key = ObjKey::parse("gv5/gc-obj")?;
    wal.put(&key, &big_v1, PutCond::if_absent()).await?;
    wal.put(&key, &big_v2, PutCond::overwrite()).await?;

    // Inject blob delete errors during GC so delete_errs is accurately accounted (not swallowed).
    for rep in &reps {
      rep.fail_blob_delete.set(true);
    }
    let gc_err_stats = wal
      .gc_stale_blobs(WalGcCfg {
        superseded_grace: Duration::ZERO,
        orphan_grace: Duration::ZERO,
        max_scan_per_replica: 64,
        max_delete_per_replica: 64,
        max_tracked: 128,
      })
      .await?;
    // Quorum write places external v1 blob on `quorum = 2` replicas, so both replicas' GC
    // deletes report `delete_errs == 2` while failing and clean up cleanly once recovered.
    assert_eq!(gc_err_stats.delete_errs, 2);
    assert_eq!(gc_err_stats.deleted_superseded, 0);

    for rep in &reps {
      rep.fail_blob_delete.set(false);
    }
    let gc_ok_stats = wal
      .gc_stale_blobs(WalGcCfg {
        superseded_grace: Duration::ZERO,
        orphan_grace: Duration::ZERO,
        max_scan_per_replica: 64,
        max_delete_per_replica: 64,
        max_tracked: 128,
      })
      .await?;
    assert_eq!(gc_ok_stats.delete_errs, 0);
    assert_eq!(gc_ok_stats.deleted_superseded, 2);

    // Populate 12 inline keys and verify list_page resolves fast-path keys via KeyList batching,
    // not N individual `get("m/...")` calls.
    for idx in 0..12_u32 {
      let k = ObjKey::parse(&format!("gv5/list/{idx:02}"))?;
      wal.put(&k, b"inline-val", PutCond::if_absent()).await?;
    }
    for rep in &reps {
      rep.meta_get_cnt.set(0);
      rep.keylist_read_page_cnt.set(0);
    }
    let page = wal.list_page(&ListPageReq::prefix("gv5/list/", 32)).await?;
    assert_eq!(page.item_li.len(), 12);
    let total_meta_gets: usize = reps.iter().map(|r| r.meta_get_cnt.get()).sum();
    let total_keylists: usize = reps.iter().map(|r| r.keylist_read_page_cnt.get()).sum();
    assert_eq!(total_meta_gets, 0);
    assert!(
      total_keylists >= 1,
      "expected batched ReadPageReq::KeyList RPCs, got {total_keylists}"
    );
    Ok(())
  }))
}
