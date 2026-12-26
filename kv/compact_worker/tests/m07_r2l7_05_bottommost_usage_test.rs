//! Regression tests for `R2L7_05` and `M07`: wiring `BottommostSpaceAcc` into production
//! `execute_one_job`, verifying zero extra SST I/O, fenced `.ausg` persistence, and exact
//! space-ledger reconciliation across `OrdSpaceClassifier` and `KeyspacePrefixClassifier` keys.

use core::{cell::Cell, fmt::Display, future::Future};
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactionWorker, SpaceEntryKind, SpaceKey, SpaceUsageDelta, WorkerCfg, WorkerOutcome,
  encode_ord_space_key, sst_obj_key,
};
use anydb_kv_format::{EntryKind, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, JobId, KeyspaceId, ShardId};
use crc32c_simd::crc32c;
use hio::Runtime;

#[derive(Clone, Default)]
struct SstIoCounter {
  inner: MemObjStore,
  sst_get_cnt: Rc<Cell<u64>>,
  sst_range_cnt: Rc<Cell<u64>>,
  sst_read_bytes: Rc<Cell<u64>>,
}

impl SstIoCounter {
  fn reset(&self) {
    self.sst_get_cnt.set(0);
    self.sst_range_cnt.set(0);
    self.sst_read_bytes.set(0);
  }
}

impl ObjStreamStore for SstIoCounter {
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

impl ObjStore for SstIoCounter {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().contains("/sst/") {
      self.sst_get_cnt.set(self.sst_get_cnt.get() + 1);
    }
    let out = self.inner.get(key).await?;
    if key.as_str().contains("/sst/") {
      self
        .sst_read_bytes
        .set(self.sst_read_bytes.get() + out.data.len() as u64);
    }
    Ok(out)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().contains("/sst/") {
      self.sst_range_cnt.set(self.sst_range_cnt.get() + 1);
    }
    let out = self.inner.range_read(key, range).await?;
    if key.as_str().contains("/sst/") {
      self
        .sst_read_bytes
        .set(self.sst_read_bytes.get() + out.len() as u64);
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

fn test_fail<T>(msg: impl Display) -> Result<T, String> {
  Err(msg.to_string())
}

fn read_u16_le(raw: &[u8], off: usize) -> Result<u16, String> {
  let arr: [u8; 2] = raw
    .get(off..off + 2)
    .and_then(|s| s.try_into().ok())
    .ok_or_else(|| String::from("truncated u16"))?;
  Ok(u16::from_le_bytes(arr))
}

fn read_u32_le(raw: &[u8], off: usize) -> Result<u32, String> {
  let arr: [u8; 4] = raw
    .get(off..off + 4)
    .and_then(|s| s.try_into().ok())
    .ok_or_else(|| String::from("truncated u32"))?;
  Ok(u32::from_le_bytes(arr))
}

fn read_u64_le(raw: &[u8], off: usize) -> Result<u64, String> {
  let arr: [u8; 8] = raw
    .get(off..off + 8)
    .and_then(|s| s.try_into().ok())
    .ok_or_else(|| String::from("truncated u64"))?;
  Ok(u64::from_le_bytes(arr))
}

fn decode_usage_report(raw: &[u8]) -> Result<(JobId, Vec<SpaceUsageDelta>), String> {
  if raw.len() < 24 || raw.get(..4) != Some(&b"AUSG"[..]) {
    return test_fail("bad usage magic/length");
  }
  let ver = read_u16_le(raw, 4)?;
  let flags = read_u16_le(raw, 6)?;
  if ver != 1 || flags != 0 {
    return test_fail("unexpected usage version/flags");
  }
  let job_id =
    JobId::new(read_u64_le(raw, 8)?).ok_or_else(|| String::from("zero job_id in report"))?;
  let cnt = read_u32_le(raw, 16)? as usize;
  let body_end = 20 + cnt * 41;
  if raw.len() != body_end + 4 {
    return test_fail("usage report length mismatch");
  }
  let expected_crc = read_u32_le(raw, body_end)?;
  if crc32c(&raw[..body_end]) != expected_crc {
    return test_fail("usage report crc32c mismatch");
  }
  let mut out = Vec::with_capacity(cnt);
  for i in 0..cnt {
    let off = 20 + i * 41;
    let space = SpaceKey {
      space_kind: raw[off],
      org_id: read_u64_le(raw, off + 1)?,
      space_id: read_u64_le(raw, off + 9)?,
    };
    out.push(SpaceUsageDelta {
      space,
      data_byte: read_u64_le(raw, off + 17)?,
      meta_byte: read_u64_le(raw, off + 25)?,
      obj_cnt: read_u64_le(raw, off + 33)?,
    });
  }
  Ok((job_id, out))
}

#[test]
fn m07_r2l7_05_worker_bottommost_persists_exact_usage_without_extra_sst_io() {
  let res: Result<(), String> = (|| {
    let rt = Runtime::new().map_err(|e| format!("runtime: {e}"))?;
    let obj = SstIoCounter::default();
    rt.block_on(async {
      let scope = "shard/77";
      let mut live_map: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
      let mut input_ids = Vec::new();
      let spaces = [(1_u8, 10_u64, 100_u64), (2_u8, 20_u64, 200_u64)];
      let ks = KeyspaceId::new(55).map_err(|e| format!("bad keyspace id: {e}"))?;

      type Row = (Vec<u8>, EntryKind, Vec<u8>);
      for way in 1_u64..=3 {
        let mut rows: Vec<Row> = Vec::new();
        for &(sk, org, sid) in &spaces {
          for i in 0_u32..140 {
            let kind = if i % 8 == 0 {
              SpaceEntryKind::Meta
            } else {
              SpaceEntryKind::Data
            };
            let key = encode_ord_space_key(sk, org, sid, kind, format!("r:{i:04}").as_bytes());
            if (i + way as u32).is_multiple_of(5) {
              live_map.insert(key.clone(), None);
              rows.push((key, EntryKind::Delete, Vec::new()));
            } else {
              let val = vec![0x20_u8.wrapping_add(way as u8); 180];
              live_map.insert(key.clone(), Some(val.clone()));
              rows.push((key, EntryKind::Put, val));
            }
          }
        }
        // Also seed KeyspacePrefixClassifier (`b'x' || u24_be`) entries.
        for j in 0_u32..24 {
          let mut key = ks.prefix_bytes().to_vec();
          key.extend_from_slice(format!("k:{j:03}").as_bytes());
          if (j + way as u32).is_multiple_of(6) {
            live_map.insert(key.clone(), None);
            rows.push((key, EntryKind::Delete, Vec::new()));
          } else {
            let val = vec![0x5a_u8; 64];
            live_map.insert(key.clone(), Some(val.clone()));
            rows.push((key, EntryKind::Put, val));
          }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        let mut builder = SstBuilder::new(4096)
          .with_level(0)
          .map_err(|e| format!("builder: {e}"))?;
        for (k, ek, v) in rows {
          builder.push(&k, ek, &v).map_err(|e| format!("push: {e}"))?;
        }
        let built = builder.finish().map_err(|e| format!("finish: {e}"))?;
        let id = SstId(way);
        input_ids.push(id);
        let key = sst_obj_key(scope, id).map_err(|e| format!("sst key: {e}"))?;
        obj
          .put(&key, &built.bytes, PutCond::if_absent())
          .await
          .map_err(|e| format!("put sst: {e}"))?;
      }

      let mut expected: BTreeMap<SpaceKey, SpaceUsageDelta> = BTreeMap::new();
      for (k, opt_v) in &live_map {
        let Some(v) = opt_v else {
          continue;
        };
        let (sk, kind) = if k.first() == Some(&b'x') {
          (
            SpaceKey {
              space_kind: b'x',
              org_id: 0,
              space_id: 55,
            },
            SpaceEntryKind::Data,
          )
        } else {
          let org = u64::from_be_bytes([k[1], k[2], k[3], k[4], k[5], k[6], k[7], k[8]]);
          let sid = u64::from_be_bytes([k[9], k[10], k[11], k[12], k[13], k[14], k[15], k[16]]);
          let ek = if k[17] == 2 {
            SpaceEntryKind::Meta
          } else {
            SpaceEntryKind::Data
          };
          (
            SpaceKey {
              space_kind: k[0],
              org_id: org,
              space_id: sid,
            },
            ek,
          )
        };
        let entry = expected.entry(sk).or_insert(SpaceUsageDelta {
          space: sk,
          data_byte: 0,
          meta_byte: 0,
          obj_cnt: 0,
        });
        let sz = (k.len() + v.len()) as u64;
        match kind {
          SpaceEntryKind::Data => {
            entry.data_byte += sz;
            entry.obj_cnt += 1;
          }
          SpaceEntryKind::Meta => entry.meta_byte += sz,
        }
      }

      let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
      let input_level_li: Vec<(u8, SstId)> = input_ids.iter().map(|&id| (0, id)).collect();
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1,
        min_l0_ulid_ms: 50,
      };

      // 1. Non-bottommost job (`target_level = 1 < 6`) must NOT emit `.ausg` usage report.
      let non_bot = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(77),
          input_sst_li: input_ids.clone(),
          target_level: 1,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: input_level_li.clone(),
          now_ms: 100,
        })
        .await
        .map_err(|e| format!("plan non_bot: {e}"))?;
      let mut w1 = CompactionWorker::new(
        store.clone(),
        WorkerCfg {
          worker_id: "w-non-bot".into(),
          bottommost_level: 6,
          next_output_sst_id: 100,
        },
      );
      obj.reset();
      let WorkerOutcome::Compacted { .. } = w1
        .run_once(110)
        .await
        .map_err(|e| format!("run non_bot: {e}"))?
      else {
        return test_fail("expected non_bot Compacted");
      };
      let base_gets = obj.sst_get_cnt.get();
      let base_ranges = obj.sst_range_cnt.get();
      let base_read_bytes = obj.sst_read_bytes.get();
      let non_bot_usage_key = ObjKey::parse(&format!(
        "compactions/{scope}/usage/{:020}.ausg",
        non_bot.id.get()
      ))
      .map_err(|e| format!("usage key: {e}"))?;
      match obj.head(&non_bot_usage_key).await {
        Err(ObjErr::NotFound) => {}
        other => return test_fail(format!("non-bottommost must not emit usage: {other:?}")),
      }

      // 2. Bottommost job (`target_level = 6`, `can_drop_tombstones = true`) emits exact `.ausg`
      //    with ZERO extra SST reads.
      let bot = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(77),
          input_sst_li: input_ids,
          target_level: 6,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: true,
          input_level_li,
          now_ms: 200,
        })
        .await
        .map_err(|e| format!("plan bot: {e}"))?;
      let mut w2 = CompactionWorker::new(
        store,
        WorkerCfg {
          worker_id: "w-bot".into(),
          bottommost_level: 6,
          next_output_sst_id: 200,
        },
      );
      obj.reset();
      let WorkerOutcome::Compacted { .. } = w2
        .run_once(210)
        .await
        .map_err(|e| format!("run bot: {e}"))?
      else {
        return test_fail("expected bot Compacted");
      };
      if obj.sst_get_cnt.get() != base_gets
        || obj.sst_range_cnt.get() != base_ranges
        || obj.sst_read_bytes.get() != base_read_bytes
      {
        return test_fail("bottommost usage accounting issued extra SST reads");
      }

      let bot_usage_key = ObjKey::parse(&format!(
        "compactions/{scope}/usage/{:020}.ausg",
        bot.id.get()
      ))
      .map_err(|e| format!("bot usage key: {e}"))?;
      let raw = obj
        .get(&bot_usage_key)
        .await
        .map_err(|e| format!("get bot usage: {e}"))?;
      let (rep_job_id, deltas) = decode_usage_report(&raw.data)?;
      if rep_job_id != bot.id {
        return test_fail("usage report job_id mismatch");
      }
      let mut actual = BTreeMap::new();
      for d in deltas {
        if actual.insert(d.space, d).is_some() {
          return test_fail("duplicate SpaceKey in usage report");
        }
      }
      if actual != expected {
        return test_fail(format!(
          "usage reconciliation mismatch: got {actual:?}, expected {expected:?}"
        ));
      }
      Ok(())
    })
  })();
  assert_eq!(res, Ok(()));
}
