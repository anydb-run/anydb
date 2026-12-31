use core::future::Future;
use std::{cell::Cell, collections::BTreeMap, rc::Rc, time::Instant};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactStreamCfg, KeyspacePrefixClassifier, OrdSpaceClassifier, SpaceEntryKind, SpaceKey,
  SpaceKeyClassifier, SpaceUsageDelta, TierCompactCfg, encode_ord_space_key, sst_obj_key,
  stream_compact_with_tier_and_usage,
};
use anydb_kv_format::{EntryKind, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, KeyspaceId, ShardId};
use hio::Runtime;

#[derive(Clone, Default)]
struct IoMeasureObj {
  inner: MemObjStore,
  get_cnt: Rc<Cell<u64>>,
  range_cnt: Rc<Cell<u64>>,
  read_bytes: Rc<Cell<u64>>,
}

impl IoMeasureObj {
  fn reset(&self) {
    self.get_cnt.set(0);
    self.range_cnt.set(0);
    self.read_bytes.set(0);
  }
}

impl ObjStreamStore for IoMeasureObj {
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

impl ObjStore for IoMeasureObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().contains("/sst/") {
      self.get_cnt.set(self.get_cnt.get() + 1);
    }
    let out = self.inner.get(key).await?;
    if key.as_str().contains("/sst/") {
      self
        .read_bytes
        .set(self.read_bytes.get() + out.data.len() as u64);
    }
    Ok(out)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().contains("/sst/") {
      self.range_cnt.set(self.range_cnt.get() + 1);
    }
    let out = self.inner.range_read(key, range).await?;
    if key.as_str().contains("/sst/") {
      self
        .read_bytes
        .set(self.read_bytes.get() + out.len() as u64);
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

#[derive(Default)]
struct NoopClassifier;

impl SpaceKeyClassifier for NoopClassifier {
  #[inline]
  fn classify(&self, _key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    None
  }
}

#[test]
fn m07_bottommost_single_pass_piggyback_zero_extra_io_reconciles_drifted_usage() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(Box::pin(async {
    let obj = IoMeasureObj::default();
    let scope = "m07-usage";

    // Build 3 overlapping L0 SSTs (> 64 KiB each) across multiple (space_kind, org_id, space_id)
    // spaces, including overwritten versions and deleted tombstones that caused prior drift.
    let mut live_map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    let mut input_ids = Vec::new();
    let spaces = [
      (1_u8, 100_u64, 10_u64),
      (1_u8, 100_u64, 11_u64),
      (2_u8, 200_u64, 21_u64),
    ];

    type EntryRow = (Vec<u8>, EntryKind, Vec<u8>);
    for way in 1..=3_u64 {
      let mut entries: Vec<EntryRow> = Vec::new();
      for &(sk, org, sid) in &spaces {
        for i in 0..160_u32 {
          let is_meta = i % 10 == 0;
          let kind = if is_meta {
            SpaceEntryKind::Meta
          } else {
            SpaceEntryKind::Data
          };
          let suffix = format!("row:{i:05}").into_bytes();
          let key = encode_ord_space_key(sk, org, sid, kind, &suffix);
          if (i + way as u32).is_multiple_of(7) {
            live_map.insert(key.clone(), None);
            entries.push((key, EntryKind::Delete, Vec::new()));
          } else {
            let val: Vec<u8> = (0..240_usize)
              .map(|b| ((b as u64).wrapping_mul(31) ^ (i as u64) ^ way) as u8)
              .collect();
            live_map.insert(key.clone(), Some(val.clone()));
            entries.push((key, EntryKind::Put, val));
          }
        }
      }
      entries.sort_by(|a, b| a.0.cmp(&b.0));
      let mut builder = SstBuilder::new(4096).with_level(0).unwrap();
      for (k, ek, v) in entries {
        builder.push(&k, ek, &v).unwrap();
      }
      let built = builder.finish().unwrap();
      assert!(built.bytes.len() > 64 * 1024);
      let id = SstId(way);
      input_ids.push(id);
      obj
        .put(
          &sst_obj_key(scope, id).unwrap(),
          &built.bytes,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }

    let mut expected_spaces: BTreeMap<SpaceKey, SpaceUsageDelta> = BTreeMap::new();
    for (k, opt_v) in &live_map {
      let Some(val) = opt_v else {
        continue;
      };
      let (space, kind) = OrdSpaceClassifier.classify(k, val).unwrap();
      let entry = expected_spaces.entry(space).or_insert(SpaceUsageDelta {
        space,
        data_byte: 0,
        meta_byte: 0,
        obj_cnt: 0,
      });
      let sz = (k.len() + val.len()) as u64;
      match kind {
        SpaceEntryKind::Data => {
          entry.data_byte += sz;
          entry.obj_cnt += 1;
        }
        SpaceEntryKind::Meta => {
          entry.meta_byte += sz;
        }
      }
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
    let input_level_li = input_ids.iter().map(|&id| (0_u8, id)).collect();
    let job = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: input_ids,
        target_level: 6,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 50,
        },
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: true,
        input_level_li,
        now_ms: 100,
      })
      .await
      .unwrap();
    let claimed = store.claim_job("w-m07", 110).await.unwrap().unwrap();
    assert_eq!(claimed.id, job.id);

    // Baseline pass without space accounting measures IO baseline.
    obj.reset();
    let t_base = Instant::now();
    let (base_bytes, _) = stream_compact_with_tier_and_usage(
      &store,
      &claimed,
      CompactStreamCfg {
        worker_id: "w-m07",
        bottommost_level: 6,
        tier_cfg: Some(&TierCompactCfg::default()),
        key_range: None,
      },
      &NoopClassifier,
      |_| {},
    )
    .await
    .unwrap()
    .unwrap();
    let _base_ns = t_base.elapsed();
    let base_gets = obj.get_cnt.get();
    let base_ranges = obj.range_cnt.get();
    let base_read_bytes = obj.read_bytes.get();

    // Accounting pass with OrdSpaceClassifier adds ZERO extra disk IO and converges drifted usage to 0 error.
    obj.reset();
    let mut reconciled: BTreeMap<SpaceKey, SpaceUsageDelta> = BTreeMap::new();
    let mut drifted_store: BTreeMap<SpaceKey, SpaceUsageDelta> = expected_spaces
      .iter()
      .map(|(&sk, &v)| {
        (
          sk,
          SpaceUsageDelta {
            space: sk,
            data_byte: v.data_byte.saturating_add(99_999),
            meta_byte: v.meta_byte.saturating_sub(50),
            obj_cnt: v.obj_cnt + 17,
          },
        )
      })
      .collect();

    let (acc_bytes, report) = stream_compact_with_tier_and_usage(
      &store,
      &claimed,
      CompactStreamCfg {
        worker_id: "w-m07",
        bottommost_level: 6,
        tier_cfg: Some(&TierCompactCfg::default()),
        key_range: None,
      },
      &OrdSpaceClassifier,
      |delta| {
        assert!(
          !reconciled.contains_key(&delta.space),
          "contiguous clustered keys must emit each space exactly once in O(1) memory"
        );
        reconciled.insert(delta.space, delta);
      },
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(acc_bytes, base_bytes);
    assert_eq!(obj.get_cnt.get(), base_gets);
    assert_eq!(obj.range_cnt.get(), base_ranges);
    assert_eq!(obj.read_bytes.get(), base_read_bytes);
    assert!(report.entry_cnt > 0);
    assert_eq!(reconciled, expected_spaces);

    // Bounded correction delta restores drifted ledger to exact ground-truth (0 error).
    for (sk, exact) in &reconciled {
      let cur = drifted_store.get_mut(sk).unwrap();
      let delta_data = exact.data_byte as i128 - cur.data_byte as i128;
      let delta_meta = exact.meta_byte as i128 - cur.meta_byte as i128;
      let delta_obj = exact.obj_cnt as i128 - cur.obj_cnt as i128;
      cur.data_byte = u64::try_from(cur.data_byte as i128 + delta_data).unwrap();
      cur.meta_byte = u64::try_from(cur.meta_byte as i128 + delta_meta).unwrap();
      cur.obj_cnt = u64::try_from(cur.obj_cnt as i128 + delta_obj).unwrap();
    }
    assert_eq!(drifted_store, expected_spaces);

    // Also verify KeyspacePrefixClassifier extracts prefix_bytes keys accurately.
    let ks = KeyspaceId::new(42).unwrap();
    let mut phys = ks.prefix_bytes().to_vec();
    phys.extend_from_slice(b"row:1");
    let (decoded_ks, kind) = KeyspacePrefixClassifier.classify(&phys, b"v").unwrap();
    assert_eq!(
      decoded_ks,
      SpaceKey {
        space_kind: b'x',
        org_id: 0,
        space_id: 42,
      }
    );
    assert_eq!(kind, SpaceEntryKind::Data);
  }));
}
