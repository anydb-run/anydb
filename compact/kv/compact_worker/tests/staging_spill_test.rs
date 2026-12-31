//! Regression test for the worker upload staging spill: an output SST larger than the
//! in-memory chunk window must stream from the staging file and decode byte-identically.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use core::{cell::Cell, error::Error};
use std::{env, fs, process};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{CodecKind, EntryKind, MIN_BLOCK_SIZE, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, MAX_INFLIGHT_CHUNKS, ObjStreamStore, PutCond, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;
use sst_decode::decode_sst;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// Deterministic incompressible value so the merged output stays larger than the chunk window.
fn noise(len: usize, seed: u64) -> Vec<u8> {
  let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
  let mut out = vec![0_u8; len];
  for byte in out.iter_mut() {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    *byte = (state >> 24) as u8;
  }
  out
}

#[test]
fn large_part_spills_staging_file_and_round_trips() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "shard/9";
    let key_cnt = 64_usize;
    let val_byte = 64 * 1024;

    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
      .with_level(0)?
      .with_compression(CodecKind::Raw);
    let mut expected = Vec::with_capacity(key_cnt);
    for i in 0..key_cnt {
      let key = format!("spill:{i:04}").into_bytes();
      let val = noise(val_byte, i as u64 + 1);
      builder.push(&key, EntryKind::Put, &val)?;
      expected.push((key, val));
    }
    let built = builder.finish()?;
    let input_key = sst_obj_key(scope, SstId(1))?;
    // Input SST exceeds `MAX_SMALL_OBJ_BYTE`, so upload it in bounded streaming chunks.
    let total_len = built.bytes.len();
    let off = Cell::new(0_usize);
    obj
      .put_stream(StreamPutInit::new(input_key, PutCond::if_absent()), || {
        let cur = off.get();
        let chunk = (cur < total_len).then(|| {
          let next_end = cur.saturating_add(DEFAULT_CHUNK_BYTE).min(total_len);
          off.set(next_end);
          built.bytes[cur..next_end].to_vec()
        });
        async move { Ok(chunk) }
      })
      .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    let _job = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(9),
        input_sst_li: vec![SstId(1)],
        target_level: 1,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await?;

    let staging_dir = env::temp_dir().join(format!("anydb-staging-spill-{}", process::id()));
    let mut worker = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-staging-spill".into(),
        bottommost_level: 6,
        next_output_sst_id: 100,
      },
    )
    .with_staging_dir(staging_dir.clone());
    let WorkerOutcome::Compacted {
      output_sst_id,
      entry_cnt,
      ..
    } = worker.run_once(200).await?
    else {
      return Err("expected compaction output for the planned job".into());
    };
    assert_eq!(entry_cnt, key_cnt);

    let out_key = sst_obj_key(scope, output_sst_id)?;
    let mut out_bytes = Vec::new();
    obj
      .get_stream(StreamGetReq::new(out_key), |chunk| {
        out_bytes.extend_from_slice(&chunk);
        async { Ok(()) }
      })
      .await?;
    let window_byte = MAX_INFLIGHT_CHUNKS * DEFAULT_CHUNK_BYTE;
    assert!(
      out_bytes.len() > window_byte,
      "output SST {} must exceed the {window_byte}-byte head window to stage on disk",
      out_bytes.len()
    );

    let decoded = decode_sst(&out_bytes)?;
    assert_eq!(decoded.len(), expected.len());
    for (got, (key, val)) in decoded.iter().zip(expected.iter()) {
      assert_eq!(&got.key, key);
      assert_eq!(got.value.as_deref(), Some(val.as_slice()));
    }
    let _ = fs::remove_dir_all(&staging_dir);
    Ok(())
  }))
}
