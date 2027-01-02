//! O04 acceptance tests: 1,000,000-key ordered catalog bounds, bidirectional cursor, and crash recovery.

use std::{
  collections::BTreeMap,
  env::temp_dir,
  fs::{self, OpenOptions},
  io::Write,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CATALOG_DIR, CATALOG_IDX_FILE, CATALOG_IDX_TMP_FILE, CATALOG_WAL_FILE, CatalogEntry,
  CatalogIndex, CheckpointMeta, DiskCfg, DiskObjStore, STANDALONE_VOL_ID, SyncPolicy,
  prefix_upper_bound,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjResult,
  ObjStore, PutCond, StreamClass,
};
use anydb_spi_type::Epoch;
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-o04-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn synth_entry(lsn: u64, size_byte: u64) -> CatalogEntry {
  CatalogEntry {
    vol_id: STANDALONE_VOL_ID,
    offset: 0,
    size_byte,
    stored_len: size_byte as u32,
    key_len: 11,
    obj_gen: lsn,
    etag: lsn.wrapping_mul(0x9E37_79B9_7F4A_7C15),
    checksum: Checksum::new(ChecksumAlg::Crc32c, lsn as u32),
    epoch: Epoch(1),
    lsn,
    content_digest: [0x55_u8; 16],
    codec: CodecKind::Raw,
    high_entropy_hint: false,
    stream_class: StreamClass::Fresh,
  }
}

#[test]
fn prefix_upper_bound_edge_cases() {
  assert_eq!(prefix_upper_bound(b""), None);
  assert_eq!(prefix_upper_bound(b"\xff\xff"), None);
  assert_eq!(prefix_upper_bound(b"abc"), Some(b"abd".to_vec()));
  assert_eq!(prefix_upper_bound(b"a\xff"), Some(b"b".to_vec()));
  assert_eq!(prefix_upper_bound(b"pfx/a/"), Some(b"pfx/a0".to_vec()));
}

#[test]
fn million_keys_paginated_lookup_bounds_and_bidirectional_cursor() {
  let dir = CleanDir(temp_root("million"));
  let catalog_dir = dir.0.join(CATALOG_DIR);
  fs::create_dir_all(&catalog_dir).unwrap();

  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    // Initialize store volume binding and materialize a real manifest (`catalog.man` + `lsm_000001.idx`).
    let init_store = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();
    let _ = init_store.checkpoint_catalog().await.unwrap();
    drop(init_store);

    // 1,000,000 sorted keys ("obj/0000000".."obj/0999999") plus bounded prefix keys.
    let million_iter = (0..1_000_000_u64)
      .map(|i| (format!("obj/{i:07}"), synth_entry(i + 1, 100 + (i % 97))))
      .chain((0..20_u64).map(|i| (format!("pfx/a/{i:03}"), synth_entry(1_000_001 + i, 512))))
      .chain((0..10_u64).map(|i| (format!("pfx/b/{i:03}"), synth_entry(1_000_021 + i, 512))));

    let idx = CatalogIndex::write_sorted_checkpoint(
      &catalog_dir,
      million_iter,
      &[],
      CheckpointMeta {
        checkpoint_lsn: 1_000_030,
        max_version: 1_000_030,
        idx_gen: 1,
      },
      SyncPolicy::Buffered,
    )
    .await
    .unwrap();
    let ckpt = idx.checkpoint_stats();
    assert_eq!(ckpt.entry_cnt, 1_000_030);
    assert_eq!(ckpt.tree_height, 3);
    drop(idx);

    let man_path = catalog_dir.join("catalog.man");
    let saved_man = dir.0.join("saved.man");
    fs::rename(&man_path, &saved_man).unwrap();
    let unmanifested_idx_err = DiskObjStore::open(DiskCfg::new(dir.0.clone())).await;
    assert!(
      matches!(unmanifested_idx_err, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest"))
    );

    // Replace the manifested L1 segment `lsm_000001.idx` and verify missing manifest still fails closed.
    fs::rename(
      catalog_dir.join(CATALOG_IDX_FILE),
      catalog_dir.join("lsm_000001.idx"),
    )
    .unwrap();
    let missing_man_err = DiskObjStore::open(DiskCfg::new(dir.0.clone())).await;
    assert!(
      matches!(missing_man_err, Err(ObjErr::Backend(msg)) if msg.contains("missing manifest"))
    );
    fs::rename(&saved_man, &man_path).unwrap();

    let store = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();
    let tree_h = usize::from(ckpt.tree_height);

    // 1. Query beginning of 1M keyspace (limit = 10).
    let (p_start, s_start) = store
      .list_page_with_stats(&ListPageReq {
        prefix: "obj/".into(),
        start_after: None,
        limit: 10,
      })
      .await
      .unwrap();
    assert_eq!(p_start.item_li.len(), 10);
    assert!(p_start.truncated);
    assert_eq!(p_start.item_li[0].key.as_str(), "obj/0000000");
    assert_eq!(p_start.item_li[9].key.as_str(), "obj/0000009");
    assert_eq!(
      p_start.next_cursor.as_ref().map(ListCursor::as_str),
      Some("obj/0000009")
    );
    assert_eq!(s_start.tree_nodes_visited, tree_h);
    assert_eq!(s_start.candidates_visited, 11);
    assert_eq!(s_start.dir_enumerations, 0);

    // 2. Query middle of 1M keyspace strictly after obj/0500000 (limit = 10).
    let (p_mid, s_mid) = store
      .list_page_with_stats(&ListPageReq {
        prefix: "obj/".into(),
        start_after: Some(ListCursor::new("obj/0500000")),
        limit: 10,
      })
      .await
      .unwrap();
    assert_eq!(p_mid.item_li.len(), 10);
    assert!(p_mid.truncated);
    assert_eq!(p_mid.item_li[0].key.as_str(), "obj/0500001");
    assert_eq!(p_mid.item_li[9].key.as_str(), "obj/0500010");
    assert!(s_mid.tree_nodes_visited <= tree_h + 1);
    assert!(s_mid.candidates_visited <= 11);
    assert_eq!(s_mid.dir_enumerations, 0);

    // 3. Query near end of obj/ prefix (must stop at prefix upper bound, not spill into pfx/).
    let (p_end, s_end) = store
      .list_page_with_stats(&ListPageReq {
        prefix: "obj/".into(),
        start_after: Some(ListCursor::new("obj/0999995")),
        limit: 10,
      })
      .await
      .unwrap();
    assert_eq!(p_end.item_li.len(), 4);
    assert!(!p_end.truncated);
    assert_eq!(p_end.next_cursor, None);
    assert_eq!(p_end.item_li[0].key.as_str(), "obj/0999996");
    assert_eq!(p_end.item_li[3].key.as_str(), "obj/0999999");
    assert!(s_end.tree_nodes_visited <= tree_h + 1);
    assert!(s_end.candidates_visited <= 5);
    assert_eq!(s_end.dir_enumerations, 0);

    // 4. Prefix upper bound isolates pfx/a/ from pfx/b/.
    let (p_pfx, s_pfx) = store
      .list_page_with_stats(&ListPageReq {
        prefix: "pfx/a/".into(),
        start_after: Some(ListCursor::new("pfx/a/014")),
        limit: 10,
      })
      .await
      .unwrap();
    let got_keys: Vec<&str> = p_pfx.item_li.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(
      got_keys,
      vec![
        "pfx/a/015",
        "pfx/a/016",
        "pfx/a/017",
        "pfx/a/018",
        "pfx/a/019"
      ]
    );
    assert!(!p_pfx.truncated);
    assert!(s_pfx.tree_nodes_visited <= tree_h + 1);
    assert_eq!(s_pfx.dir_enumerations, 0);

    // 5. Bidirectional cursor crossing leaf boundary (leaf size = 128).
    let mut cur = store.catalog_cursor().await.unwrap();
    cur.seek_after("obj/", Some("obj/0000125")).await.unwrap();
    let mut fwd = Vec::new();
    for _ in 0..6 {
      fwd.push(
        cur
          .next_entry()
          .await
          .unwrap()
          .unwrap()
          .0
          .as_str()
          .to_owned(),
      );
    }
    assert_eq!(
      fwd,
      vec![
        "obj/0000126",
        "obj/0000127",
        "obj/0000128",
        "obj/0000129",
        "obj/0000130",
        "obj/0000131"
      ]
    );

    let mut rev_cur = store.catalog_cursor().await.unwrap();
    rev_cur.seek_prefix_last("pfx/a/").await.unwrap();
    let mut rev = Vec::new();
    while let Some((k, _)) = rev_cur.prev_entry().await.unwrap() {
      rev.push(k.as_str().to_owned());
    }
    let expected_rev: Vec<String> = (0..20).rev().map(|i| format!("pfx/a/{i:03}")).collect();
    assert_eq!(rev, expected_rev);

    // 6. Overlay live put + delete over the 1M-key index and reopen.
    let k_del = ObjKey::parse("pfx/a/018").unwrap();
    assert!(store.delete(&k_del, DeleteCond::any()).await.unwrap());
    let k_new = ObjKey::parse("pfx/a/018b").unwrap();
    store
      .put(&k_new, b"overlay", PutCond::if_absent())
      .await
      .unwrap();
    drop(store);

    let reopened = DiskObjStore::open(DiskCfg::new(dir.0.clone()))
      .await
      .unwrap();
    let (merged, _) = reopened
      .list_page_with_stats(&ListPageReq {
        prefix: "pfx/a/".into(),
        start_after: Some(ListCursor::new("pfx/a/016")),
        limit: 10,
      })
      .await
      .unwrap();
    let merged_keys: Vec<&str> = merged.item_li.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(merged_keys, vec!["pfx/a/017", "pfx/a/018b", "pfx/a/019"]);
    assert_eq!(reopened.get(&k_new).await.unwrap().data, b"overlay");
    assert!(matches!(reopened.head(&k_del).await, Err(ObjErr::NotFound)));
  }));
}

#[test]
fn crash_recovery_reconciles_catalog_with_published_set() {
  let dir = CleanDir(temp_root("recovery"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::SyncAll,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    let mut published: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    for i in 0..20_u32 {
      let key_s = format!("rec/k{i:02}");
      let key = ObjKey::parse(&key_s).unwrap();
      let payload = format!("val-init-{i}").into_bytes();
      store
        .put(&key, &payload, PutCond::if_absent())
        .await
        .unwrap();
      published.insert(key_s, payload);
    }

    // Fence and delete a subset, then checkpoint.
    assert_eq!(store.fence_epoch("rec", Epoch(7)).await.unwrap(), Epoch(7));
    for i in [2_u32, 7, 15] {
      let key_s = format!("rec/k{i:02}");
      let key = ObjKey::parse(&key_s).unwrap();
      assert!(store.delete(&key, DeleteCond::any()).await.unwrap());
      published.remove(&key_s);
    }
    let ckpt = store.checkpoint_catalog().await.unwrap();
    assert_eq!(ckpt.entry_cnt, published.len() as u64);

    // Post-checkpoint mutations in WAL.
    let post_key = ObjKey::parse("rec/k25").unwrap();
    store
      .put(&post_key, b"fenced-v1", PutCond::fence("rec", Epoch(7)))
      .await
      .unwrap();
    published.insert("rec/k25".to_owned(), b"fenced-v1".to_vec());

    let rm_post = ObjKey::parse("rec/k04").unwrap();
    assert!(store.delete(&rm_post, DeleteCond::any()).await.unwrap());
    published.remove("rec/k04");
    drop(store);

    // Inject stale temp checkpoint, orphan data file, and torn trailing WAL bytes.
    let stale_tmp = dir.0.join(CATALOG_DIR).join(CATALOG_IDX_TMP_FILE);
    fs::write(&stale_tmp, b"partial-checkpoint").unwrap();

    fs::create_dir_all(dir.0.join("tmp")).unwrap();
    let orphan_path = dir.0.join("tmp").join("orphan-uncommitted.tmp");
    fs::write(&orphan_path, b"uncommitted-orphan-bytes").unwrap();

    let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);
    let valid_wal_bytes = fs::read(&wal_path).unwrap();
    {
      let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
      f.write_all(&valid_wal_bytes[..7]).unwrap();
      f.sync_all().unwrap();
    }

    // Reopen must clean stale tmp, truncate torn tail, hide orphan, and reconcile 100%.
    let reopened = DiskObjStore::open(cfg.clone()).await.unwrap();
    assert!(!stale_tmp.exists());
    assert_eq!(fs::read(&wal_path).unwrap(), valid_wal_bytes);

    let page = reopened
      .list_page(&ListPageReq {
        prefix: "rec/".into(),
        start_after: None,
        limit: 100,
      })
      .await
      .unwrap();
    assert!(!page.truncated);
    assert_eq!(page.item_li.len(), published.len());
    for meta in &page.item_li {
      let expected = published.get(meta.key.as_str()).unwrap();
      assert_eq!(reopened.head(&meta.key).await.unwrap(), *meta);
      assert_eq!(reopened.get(&meta.key).await.unwrap().data, *expected);
    }

    // Stale write after reopen must still be rejected by persisted fence.
    assert!(matches!(
      reopened
        .put(&post_key, b"stale", PutCond::fence("rec", Epoch(6)))
        .await,
      Err(ObjErr::StaleEpoch { .. })
    ));

    // Re-writing an uncommitted key via IfAbsent must succeed.
    let orphan_key = ObjKey::parse("rec/orphan").unwrap();
    assert!(matches!(
      reopened.head(&orphan_key).await,
      Err(ObjErr::NotFound)
    ));
    reopened
      .put(&orphan_key, b"committed", PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(reopened.get(&orphan_key).await.unwrap().data, b"committed");
    drop(reopened);

    // Corrupt mid-stream WAL frame must fail explicitly with ObjErr::Corrupt.
    let mut corrupt = fs::read(&wal_path).unwrap();
    corrupt[20] ^= 0xFF;
    fs::write(&wal_path, &corrupt).unwrap();
    assert!(matches!(
      DiskObjStore::open(cfg).await,
      Err(ObjErr::Corrupt { .. })
    ));
  }));
}

#[test]
fn disk_store_auto_checkpoints_bounded_overlay_and_preserves_sealed_segments() {
  let dir = CleanDir(temp_root("o04-auto-ckpt"));
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let mut cfg = DiskCfg::new(&dir.0);
    // Keep fsync coverage in crash_recovery; use Buffered for the 4150-key overlay threshold test.
    cfg.sync_policy = SyncPolicy::Buffered;
    let store = DiskObjStore::open(cfg.clone()).await.unwrap();
    // Write 4150 keys without manually calling checkpoint_catalog(): must auto-checkpoint.
    for i in 0..4150_usize {
      let k = ObjKey::parse(&format!("auto/{i:05}")).unwrap();
      let payload = format!("v-{i:05}").into_bytes();
      store.put(&k, &payload, PutCond::overwrite()).await.unwrap();
      if i == 2000 {
        let _sealed = store.seal_active_segment().await.unwrap();
      }
    }
    let cat_dir = dir.0.join("catalog");
    let man_path = cat_dir.join("catalog.man");
    let wal_path = cat_dir.join("catalog.wal");
    assert!(
      man_path.exists(),
      "auto-checkpoint must materialize catalog.man"
    );
    let has_lsm_seg = fs::read_dir(&cat_dir).unwrap().any(|entry| {
      entry.ok().is_some_and(|e| {
        let n = e.file_name();
        let s = n.to_string_lossy();
        s.starts_with("lsm_") && s.ends_with(".idx")
      })
    });
    assert!(has_lsm_seg, "auto-checkpoint must materialize lsm_*.idx");
    let wal_size = fs::metadata(&wal_path).unwrap().len();
    assert!(
      wal_size < 64 * 1024,
      "auto-checkpoint must truncate catalog.wal, got {wal_size} bytes"
    );
    drop(store);

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    for check_i in [0_usize, 1999, 2000, 2001, 4095, 4149] {
      let k = ObjKey::parse(&format!("auto/{check_i:05}")).unwrap();
      let got = reopened.get(&k).await.unwrap().data;
      assert_eq!(got, format!("v-{check_i:05}").into_bytes());
    }
  }));
}

#[test]
fn catalog_cursor_snapshot_isolation_across_put_delete_and_checkpoint() -> ObjResult<()> {
  let dir = CleanDir(temp_root("snapshot-iso"));
  let rt = Runtime::new().map_err(|err| ObjErr::Io(Box::new(err)))?;
  rt.block_on(Box::pin(async {
    let mut cfg = DiskCfg::new(&dir.0);
    cfg.sync_policy = SyncPolicy::Buffered;
    let store = DiskObjStore::open(cfg).await?;

    let ka = ObjKey::parse("snap/a")?;
    let kb = ObjKey::parse("snap/b")?;
    let kc = ObjKey::parse("snap/c")?;
    let kd = ObjKey::parse("snap/d")?;
    let ke = ObjKey::parse("snap/e")?;
    let kf = ObjKey::parse("snap/f")?;

    // Seed LSM baseline.
    store.put(&ka, b"a-v1", PutCond::if_absent()).await?;
    store.put(&kb, b"b-v1", PutCond::if_absent()).await?;
    store.put(&kc, b"c-v1", PutCond::if_absent()).await?;
    let _ = store.checkpoint_catalog().await?;

    // Build pre-snapshot overlay mutations over LSM.
    store
      .put(&kb, b"b-v2-overlay", PutCond::overwrite())
      .await?;
    assert!(store.delete(&kc, DeleteCond::any()).await?);
    store
      .put(&kd, b"d-v1-overlay", PutCond::if_absent())
      .await?;

    // Open cursors pinning the current overlay Rc snapshot.
    let mut cur_fwd = store.catalog_cursor().await?;
    cur_fwd.seek_prefix("snap/").await?;
    let first_fwd = cur_fwd.next_entry().await?;
    assert_eq!(
      first_fwd.map(|(k, e)| (k.as_str().to_owned(), e.size_byte)),
      Some(("snap/a".to_owned(), 4))
    );

    let mut cur_rev = store.catalog_cursor().await?;
    cur_rev.seek_prefix_last("snap/").await?;
    let mut cur_unseeked = store.catalog_cursor().await?;

    // Mutate overlay while cursors are open (triggers CoW via Rc::make_mut).
    store
      .put(&ka, b"a-v2-post-cursor", PutCond::overwrite())
      .await?;
    store
      .put(&kb, b"b-v3-post-cursor", PutCond::overwrite())
      .await?;
    assert!(store.delete(&kd, DeleteCond::any()).await?);
    store
      .put(&ke, b"e-v1-post-cursor", PutCond::if_absent())
      .await?;

    // Live listing must observe the post-mutation state.
    let (live_page, _) = store
      .list_page_with_stats(&ListPageReq {
        prefix: "snap/".into(),
        start_after: None,
        limit: 16,
      })
      .await?;
    let live_items: Vec<(String, u64)> = live_page
      .item_li
      .iter()
      .map(|m| (m.key.as_str().to_owned(), m.size_byte))
      .collect();
    assert_eq!(
      live_items,
      vec![
        ("snap/a".to_owned(), 16),
        ("snap/b".to_owned(), 16),
        ("snap/e".to_owned(), 16),
      ]
    );

    // Mid-scan forward cursor must continue with the pre-mutation snapshot.
    let mut fwd_rest = Vec::new();
    while let Some((k, e)) = cur_fwd.next_entry().await? {
      fwd_rest.push((k.as_str().to_owned(), e.size_byte));
    }
    assert_eq!(
      fwd_rest,
      vec![("snap/b".to_owned(), 12), ("snap/d".to_owned(), 12)]
    );

    // Reverse cursor must also observe the pre-mutation snapshot.
    let mut rev_all = Vec::new();
    while let Some((k, e)) = cur_rev.prev_entry().await? {
      rev_all.push((k.as_str().to_owned(), e.size_byte));
    }
    assert_eq!(
      rev_all,
      vec![
        ("snap/d".to_owned(), 12),
        ("snap/b".to_owned(), 12),
        ("snap/a".to_owned(), 4),
      ]
    );

    // Unseeked cursor opened before mutations must still see the pre-mutation snapshot.
    cur_unseeked.seek_prefix("snap/").await?;
    let mut unseeked_all = Vec::new();
    while let Some((k, e)) = cur_unseeked.next_entry().await? {
      unseeked_all.push((k.as_str().to_owned(), e.size_byte));
    }
    assert_eq!(
      unseeked_all,
      vec![
        ("snap/a".to_owned(), 4),
        ("snap/b".to_owned(), 12),
        ("snap/d".to_owned(), 12),
      ]
    );

    // Open a cursor before checkpoint_catalog + fresh post-checkpoint mutations.
    let mut cur_pre_ckpt = store.catalog_cursor().await?;
    let _ = store.checkpoint_catalog().await?;
    assert!(store.delete(&ka, DeleteCond::any()).await?);
    store
      .put(&kb, b"b-v4-post-ckpt", PutCond::overwrite())
      .await?;
    store
      .put(&kf, b"f-v1-post-ckpt", PutCond::if_absent())
      .await?;

    cur_pre_ckpt.seek_prefix("snap/").await?;
    let mut pre_ckpt_all = Vec::new();
    while let Some((k, e)) = cur_pre_ckpt.next_entry().await? {
      pre_ckpt_all.push((k.as_str().to_owned(), e.size_byte));
    }
    assert_eq!(
      pre_ckpt_all,
      vec![
        ("snap/a".to_owned(), 16),
        ("snap/b".to_owned(), 16),
        ("snap/e".to_owned(), 16),
      ]
    );

    let (post_ckpt_page, _) = store
      .list_page_with_stats(&ListPageReq {
        prefix: "snap/".into(),
        start_after: None,
        limit: 16,
      })
      .await?;
    let post_ckpt_items: Vec<(String, u64)> = post_ckpt_page
      .item_li
      .iter()
      .map(|m| (m.key.as_str().to_owned(), m.size_byte))
      .collect();
    assert_eq!(
      post_ckpt_items,
      vec![
        ("snap/b".to_owned(), 14),
        ("snap/e".to_owned(), 16),
        ("snap/f".to_owned(), 14),
      ]
    );

    Ok(())
  }))
}
