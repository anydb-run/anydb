//! Acceptance tests for OS5_05: zero-N+1 `list_page_ec` and zero-copy `get_stream` handoff.

use core::error::Error;
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster};
use anydb_spi_obj::{
  CodecKind, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond,
  RangeSpec, StreamClass, StreamGetReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone, Default)]
struct CountMetaStore {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
  list_page_cnt: Rc<Cell<usize>>,
}

impl CountMetaStore {
  fn reset_counters(&self) {
    self.get_cnt.set(0);
    self.list_page_cnt.set(0);
  }
}

impl ObjStore for CountMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("sys/pool/obj/") {
      self.get_cnt.set(self.get_cnt.get() + 1);
    }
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

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<anydb_spi_obj::ListPage> {
    self.list_page_cnt.set(self.list_page_cnt.get() + 1);
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_pool(
  pool_id: u32,
  prefix: &str,
  stripe_byte: u32,
) -> Result<PoolCfg<MemObjStore>, Box<dyn Error>> {
  let profile = EcProfile::new(4, 2, stripe_byte)?;
  let drive_li = (0..profile.total_cnt())
    .map(|i| DriveSpec::new(format!("{prefix}-d{i}"), MemObjStore::new()))
    .collect();
  Ok(PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  ))
}

#[test]
fn os5_05_list_page_ec_writes_256_objs_and_incurs_zero_meta_gets() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let meta = CountMetaStore::default();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(1, "os5-256", 256)?],
    )
    .await?;

    // Include prefix-boundary keys ("a", "a-b", "a/1", "a/2") plus overwrites and deletes,
    // leaving exactly 256 live objects.
    let edge_keys = ["a", "a-b", "a/1", "a/2"];
    for name in edge_keys {
      let key = ObjKey::parse(name)?;
      cluster
        .put_ec(&key, name.as_bytes(), PutCond::if_absent())
        .await?;
    }
    for i in 0..256_u32 {
      let key = ObjKey::parse(&format!("obj/{i:03}"))?;
      let payload = vec![(i as u8).wrapping_add(1); 128 + (i as usize % 64)];
      let cond = PutCond::if_absent()
        .with_codec(CodecKind::Raw)
        .with_high_entropy_hint(i % 2 == 0)
        .with_stream_class(if i % 3 == 0 {
          StreamClass::ColdRepack
        } else {
          StreamClass::Fresh
        });
      cluster.put_ec(&key, &payload, cond).await?;
    }
    // Overwrite and delete 4 items so final live count stays 256.
    for i in 0..4_u32 {
      let key = ObjKey::parse(&format!("obj/{i:03}"))?;
      cluster
        .put_ec(&key, b"overwritten-v2", PutCond::overwrite())
        .await?;
      assert!(cluster.delete_ec(&key).await?);
    }

    meta.reset_counters();
    let page = cluster
      .list_page_ec(&ListPageReq {
        prefix: "".into(),
        start_after: None,
        limit: 256,
      })
      .await?;
    assert_eq!(meta.list_page_cnt.get(), 1);
    assert_eq!(meta.get_cnt.get(), 0);
    assert_eq!(page.item_li.len(), 256);
    assert!(!page.truncated);
    assert!(page.next_cursor.is_none());

    // Exact lexicographical ordering across delimiter edge cases ("a" < "a-b" < "a/1" < "a/2").
    let first_four: Vec<&str> = page.item_li[..4].iter().map(|m| m.key.as_str()).collect();
    assert_eq!(first_four, ["a", "a-b", "a/1", "a/2"]);

    // Verify summarized metadata matches head_ec for sampled entries.
    for idx in [0_usize, 1, 2, 3, 4, 127, 255] {
      let listed = &page.item_li[idx];
      let head = cluster.head_ec(&listed.key).await?;
      assert_eq!(listed, &head);
    }

    // Verify start_after cursor across "a" -> "a-b" -> "a/1" -> "a/2" with limit = 1.
    meta.reset_counters();
    let mut cursor = None;
    let mut stepped = Vec::new();
    for _ in 0..4 {
      let sub = cluster
        .list_page_ec(&ListPageReq {
          prefix: "a".into(),
          start_after: cursor,
          limit: 1,
        })
        .await?;
      assert_eq!(sub.item_li.len(), 1);
      stepped.push(sub.item_li[0].key.as_str().to_owned());
      cursor = sub.next_cursor;
    }
    assert_eq!(stepped, ["a", "a-b", "a/1", "a/2"]);
    assert_eq!(meta.get_cnt.get(), 0);
    Ok(())
  })
}

#[test]
fn os5_05_list_page_ec_corrupt_summary_falls_back_to_single_meta_get() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let meta = CountMetaStore::default();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_pool(1, "os5-fb", 256)?],
    )
    .await?;

    for name in ["fb/01", "fb/02", "fb/03"] {
      let key = ObjKey::parse(name)?;
      cluster
        .put_ec(&key, name.as_bytes(), PutCond::if_absent())
        .await?;
    }

    // Replace fb/02 summary key with an unknown/corrupted summary suffix so only fb/02
    // falls back to a single `meta.get`.
    let raw_list = meta
      .inner
      .list_page(&ListPageReq::prefix("sys/pool/list/fb/02", 8))
      .await?;
    assert_eq!(raw_list.item_li.len(), 1);
    assert!(meta.inner.delete(&raw_list.item_li[0].key).await?);
    let corrupt_summary = ObjKey::parse("sys/pool/list/fb/02\x01corrupt")?;
    meta
      .inner
      .put(&corrupt_summary, &[], PutCond::overwrite())
      .await?;

    meta.reset_counters();
    let page = cluster
      .list_page_ec(&ListPageReq::prefix("fb/", 16))
      .await?;
    assert_eq!(meta.list_page_cnt.get(), 1);
    assert_eq!(meta.get_cnt.get(), 1);
    let keys: Vec<&str> = page.item_li.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(keys, ["fb/01", "fb/02", "fb/03"]);
    let head_02 = cluster.head_ec(&ObjKey::parse("fb/02")?).await?;
    assert_eq!(page.item_li[1], head_02);
    Ok(())
  })
}

#[test]
fn os5_05_get_stream_zero_copy_handoff_for_inline_ec_and_raw_range() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let meta = MemObjStore::new();
    let cluster = PoolCluster::open(
      meta,
      ClusterCfg::default(),
      vec![make_pool(1, "os5-stream", 4096)?],
    )
    .await?;

    // 1. Inline small object delivered in one chunk when chunk_byte >= len.
    let inline_key = ObjKey::parse("stream/inline")?;
    let inline_data = b"inline-zero-copy-payload";
    cluster
      .put_inline(&inline_key, inline_data, PutCond::if_absent())
      .await?;
    let mut inline_chunks = Vec::new();
    let got_inline = cluster
      .get_stream(
        StreamGetReq {
          chunk_byte: 4096,
          ..StreamGetReq::new(inline_key.clone())
        },
        |chunk| {
          inline_chunks.push(chunk);
          async { Ok(()) }
        },
      )
      .await?;
    assert_eq!(got_inline, inline_data.len() as u64);
    assert_eq!(inline_chunks.len(), 1);
    assert_eq!(inline_chunks[0], inline_data);

    // 2. EC compressed single-chunk object (> 16 KiB) handed off without cloning when chunk_byte >= raw_len.
    let ec_key = ObjKey::parse("stream/ec-lz4")?;
    let ec_data = vec![0x5A_u8; 32 * 1024];
    cluster
      .put_ec(
        &ec_key,
        &ec_data,
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
      )
      .await?;
    let mut ec_chunks = Vec::new();
    let got_ec = cluster
      .get_stream(
        StreamGetReq {
          chunk_byte: 64 * 1024,
          ..StreamGetReq::new(ec_key.clone())
        },
        |chunk| {
          ec_chunks.push(chunk);
          async { Ok(()) }
        },
      )
      .await?;
    assert_eq!(got_ec, ec_data.len() as u64);
    assert_eq!(ec_chunks.len(), 1);
    assert_eq!(ec_chunks[0], ec_data);

    // 3. Raw object range read handed off directly when window fits chunk_byte.
    let raw_key = ObjKey::parse("stream/raw-range")?;
    let raw_data: Vec<u8> = (0..(24 * 1024)).map(|i| (i % 251) as u8).collect();
    cluster
      .put_ec(
        &raw_key,
        &raw_data,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    let mut range_chunks = Vec::new();
    let got_range = cluster
      .get_stream(
        StreamGetReq {
          chunk_byte: 16 * 1024,
          range: Some(RangeSpec {
            off: 100,
            len: 5000,
          }),
          ..StreamGetReq::new(raw_key)
        },
        |chunk| {
          range_chunks.push(chunk);
          async { Ok(()) }
        },
      )
      .await?;
    assert_eq!(got_range, 5000);
    assert_eq!(range_chunks.len(), 1);
    assert_eq!(range_chunks[0], &raw_data[100..5100]);
    Ok(())
  })
}
