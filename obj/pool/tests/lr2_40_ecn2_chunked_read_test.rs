//! Regression tests for `LR2_40` EC-N2: shards larger than 4 MiB are assembled via chunked
//! `ObjStore::range_read` calls instead of unary `get`, with short-read and EOF/oversize guards.

use core::{error::Error, future::Future};
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::{EcCodec, EcProfile};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

const MAX_UNARY_BYTES: usize = 4 * 1024 * 1024;
const ONE_MIB: usize = 1024 * 1024;

#[derive(Clone, Default)]
struct DriveState {
  unary_get_cnt: Cell<usize>,
  range_read_cnt: Cell<usize>,
  max_range_len: Cell<u32>,
  short_read_cap: Cell<Option<usize>>,
  force_empty_range: Cell<bool>,
  force_oversize_range: Cell<bool>,
}

#[derive(Clone)]
struct ChunkedReadSpyDrive {
  inner: MemObjStore,
  state: Rc<DriveState>,
}

impl ChunkedReadSpyDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(DriveState::default()),
    }
  }

  fn reset_reads(&self) {
    self.state.unary_get_cnt.set(0);
    self.state.range_read_cnt.set(0);
    self.state.max_range_len.set(0);
  }
}

impl ObjStore for ChunkedReadSpyDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self
      .state
      .unary_get_cnt
      .set(self.state.unary_get_cnt.get() + 1);
    let data = self.inner.get(key).await?;
    if data.data.len() > MAX_UNARY_BYTES {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_UNARY_BYTES,
        actual: data.data.len(),
      });
    }
    Ok(data)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .state
      .range_read_cnt
      .set(self.state.range_read_cnt.get() + 1);
    if range.len > self.state.max_range_len.get() {
      self.state.max_range_len.set(range.len);
    }
    if self.state.force_empty_range.get() {
      return Ok(Vec::new());
    }
    let mut out = self.inner.range_read(key, range).await?;
    if self.state.force_oversize_range.get() {
      out.push(0xAA);
      return Ok(out);
    }
    if let Some(cap) = self.state.short_read_cap.get()
      && out.len() > cap
    {
      out.truncate(cap);
    }
    Ok(out)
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

impl ObjStreamStore for ChunkedReadSpyDrive {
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

fn deterministic_item(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| ((i.wrapping_mul(31).wrapping_add(usize::from(seed) * 17)) & 0xff) as u8)
    .collect()
}

#[test]
fn lr2_40_ecn2_large_ec_shard_uses_chunked_range_read() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let profile = EcProfile::new(2, 1, 4096)?;
    let drives: Vec<ChunkedReadSpyDrive> = (0..3).map(|_| ChunkedReadSpyDrive::new()).collect();
    let drive_specs: Vec<DriveSpec<ChunkedReadSpyDrive>> = drives
      .iter()
      .enumerate()
      .map(|(idx, d)| DriveSpec::new(format!("d{idx}"), d.clone()))
      .collect();
    let cfg = vec![PoolCfg::new(
      PoolId(40),
      profile,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: drive_specs,
      }],
    )];
    let cluster = PoolCluster::open(MemObjStore::new(), ClusterCfg::default(), cfg).await?;

    // Ten 1 MiB items produce a >10 MiB single-chunk pack whose EC shards exceed 4 MiB each.
    let owned_items: Vec<(u64, Vec<u8>)> = (1_u64..=10)
      .map(|id| (id, deterministic_item(id as u8, ONE_MIB)))
      .collect();
    let item_refs: Vec<(u64, &[u8])> = owned_items
      .iter()
      .map(|(id, buf)| (*id, buf.as_slice()))
      .collect();
    let pack_key = ObjKey::parse("lr2_40/pack-10m")?;
    let meta = cluster
      .put_ec_packed_batch(&pack_key, 40, &item_refs, PutCond::if_absent())
      .await?;
    let shard_len = profile.shard_len(meta.size_byte) as usize;
    assert!(
      shard_len > MAX_UNARY_BYTES,
      "shard_len {shard_len} must exceed 4 MiB unary ceiling"
    );

    let plan = cluster
      .inspect_ec_heal_plan(&pack_key)
      .await?
      .ok_or("missing heal plan for packed object")?;
    assert_eq!(plan.chunks.len(), 1);
    let mut raw_shards: Vec<Option<Vec<u8>>> = Vec::with_capacity(3);
    for (idx, drive) in drives.iter().enumerate() {
      let data = drive
        .inner
        .get(&plan.chunks[0].shard_key_li[idx])
        .await?
        .data;
      raw_shards.push(Some(data));
    }
    let expected = EcCodec::new(profile)?.reconstruct(&mut raw_shards, meta.size_byte as usize)?;

    for drive in &drives {
      drive.reset_reads();
    }
    let got = cluster.get_ec(&pack_key).await?;
    assert_eq!(got, expected);

    let mut range_drives = 0_usize;
    for drive in &drives {
      assert_eq!(
        drive.state.unary_get_cnt.get(),
        0,
        "large shard read must not invoke unary get"
      );
      assert!(
        drive.state.max_range_len.get() <= MAX_UNARY_BYTES as u32,
        "range_read chunk exceeded 4 MiB cap"
      );
      if drive.state.range_read_cnt.get() >= 2 {
        range_drives += 1;
      }
    }
    assert!(
      range_drives >= usize::from(profile.data_cnt),
      "expected at least K={0} drives to perform multi-chunk range_read, got {range_drives}",
      profile.data_cnt
    );

    // Small objects below 4 MiB keep the unary get fast path.
    let small_key = ObjKey::parse("lr2_40/small")?;
    let small_payload = deterministic_item(99, 64 * 1024);
    cluster
      .put_ec(
        &small_key,
        &small_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    for drive in &drives {
      drive.reset_reads();
    }
    let got_small = cluster.get_ec(&small_key).await?;
    assert_eq!(got_small, small_payload);
    assert!(
      drives
        .iter()
        .map(|d| d.state.unary_get_cnt.get())
        .sum::<usize>()
        >= usize::from(profile.data_cnt),
      "small shard should continue using unary get"
    );
    Ok(())
  }))
}

#[test]
fn lr2_40_ecn2_short_reads_and_eof_oversize_guards() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let drive = ChunkedReadSpyDrive::new();
    let cfg = vec![PoolCfg::new(
      PoolId(41),
      single_drive_profile(4096),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: vec![DriveSpec::new("d0", drive.clone())],
      }],
    )];
    let cluster = PoolCluster::open(MemObjStore::new(), ClusterCfg::default(), cfg).await?;

    let owned_items: Vec<(u64, Vec<u8>)> = (1_u64..=5)
      .map(|id| (id, deterministic_item(id as u8 + 40, ONE_MIB)))
      .collect();
    let item_refs: Vec<(u64, &[u8])> = owned_items
      .iter()
      .map(|(id, buf)| (*id, buf.as_slice()))
      .collect();
    let pack_key = ObjKey::parse("lr2_40/direct-5m")?;
    let meta = cluster
      .put_ec_packed_batch(&pack_key, 41, &item_refs, PutCond::if_absent())
      .await?;
    assert!(meta.size_byte as usize > MAX_UNARY_BYTES);

    let page = drive.inner.list_page(&ListPageReq::prefix("", 16)).await?;
    let shard_key = page
      .item_li
      .first()
      .ok_or("missing direct shard key")?
      .key
      .clone();
    let expected = drive.inner.get(&shard_key).await?.data;

    // 1. Short reads capped at 1 MiB assemble the entire >5 MiB shard without infinite looping.
    drive.reset_reads();
    drive.state.short_read_cap.set(Some(ONE_MIB));
    let got = cluster.get_ec(&pack_key).await?;
    assert_eq!(got, expected);
    assert_eq!(drive.state.unary_get_cnt.get(), 0);
    assert!(drive.state.range_read_cnt.get() >= 6);

    // 2. Empty read (premature EOF / zero progress) aborts cleanly instead of looping forever.
    drive.reset_reads();
    drive.state.short_read_cap.set(None);
    drive.state.force_empty_range.set(true);
    assert!(cluster.get_ec(&pack_key).await.is_err());
    assert_eq!(drive.state.range_read_cnt.get(), 1);

    // 3. Oversized response exceeding requested len aborts cleanly.
    drive.reset_reads();
    drive.state.force_empty_range.set(false);
    drive.state.force_oversize_range.set(true);
    assert!(cluster.get_ec(&pack_key).await.is_err());
    assert_eq!(drive.state.range_read_cnt.get(), 1);
    Ok(())
  }))
}
