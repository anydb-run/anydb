//! LR2_23 tests: streaming cross-pool staging (`stage_relocate_put_stream`), pool-filtered
//! `range_read_ec_in_pool`, inline/empty edge cases, and abort/discard orphan GC cleanup.

use core::{error::Error, future::Future};
use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, ExtentKeyCodec, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec, StreamPutInit,
};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;
use ihash::hash64;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestCluster = PoolCluster<MemObjStore, MemObjStore>;

const GRACE: Duration = Duration::from_secs(30);
const STREAM_STEP: usize = 64 * 1024;
const MULTI_CHUNK_LEN: usize = 600 * 1024;

fn k(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn raw_over() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
  (0..len)
    .map(|i| ((i.wrapping_mul(31) + usize::from(seed)) % 251) as u8)
    .collect()
}

fn make_drives() -> Vec<MemObjStore> {
  (0..3).map(|_| MemObjStore::new()).collect()
}

fn make_pool_cfg(
  pool_id: u32,
  prefix: &str,
  drives: &[MemObjStore],
) -> TestResult<PoolCfg<MemObjStore>> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("{prefix}-d{i}"), d.clone()))
    .collect();
  Ok(PoolCfg::new(
    PoolId(pool_id),
    EcProfile::new(2, 1, 4096)?,
    100,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  ))
}

async fn open_two_pool() -> TestResult<(TestCluster, Vec<MemObjStore>, Vec<MemObjStore>)> {
  let meta = MemObjStore::new();
  let p1_drives = make_drives();
  let p2_drives = make_drives();
  let p1 = make_pool_cfg(1, "p1", &p1_drives)?;
  let p2 = make_pool_cfg(2, "p2", &p2_drives)?;
  let cfg = ClusterCfg {
    gc_grace: GRACE,
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(meta, cfg, vec![p1]).await?;
  let ticket = cluster.preflight_expand(p2)?;
  cluster.commit_expand_persisted(ticket).await?;
  Ok((cluster, p1_drives, p2_drives))
}

async fn count_shards(drives: &[MemObjStore], frag: &str) -> TestResult<usize> {
  let target_hash = hash64(frag.as_bytes());
  let mut total = 0_usize;
  for drv in drives {
    let page = drv.list_page(&ListPageReq::prefix("", 512)).await?;
    total += page
      .item_li
      .iter()
      .filter(|m| {
        ExtentKeyCodec::decode_shard_key(m.key.as_str())
          .is_some_and(|(ext, ..)| ext.obj_hash == target_hash)
      })
      .count();
  }
  Ok(total)
}

async fn stream_relocate_key(
  cluster: &TestCluster,
  key: &ObjKey,
  total_len: u64,
  src_pool: PoolId,
  dst_pool: PoolId,
) -> TestResult<u64> {
  let mut init = StreamPutInit::new(key.clone(), raw_over());
  init.chunk_byte = STREAM_STEP;
  let cursor = Rc::new(Cell::new(0_u64));
  let staged = cluster
    .stage_relocate_put_stream(init, src_pool, Some(dst_pool), || {
      let c = cluster.clone();
      let k = key.clone();
      let cur = Rc::clone(&cursor);
      async move {
        let off = cur.get();
        if off >= total_len {
          return Ok(None);
        }
        let len = (total_len - off).min(STREAM_STEP as u64) as u32;
        let part = c
          .range_read_ec_in_pool(&k, src_pool, RangeSpec { off, len })
          .await
          .map_err(ObjErr::from)?;
        cur.set(off + part.len() as u64);
        Ok(Some(part))
      }
    })
    .await?;
  Ok(staged.version)
}

fn run_test<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  Runtime::new()?.block_on(Box::pin(fut))
}

#[test]
fn lr2_23_stage_relocate_stream_and_range_read_in_pool() -> TestResult {
  run_test(async {
    let (cluster, ..) = open_two_pool().await?;
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    cluster.set_pool_weight_persisted(PoolId(1), 100).await?;

    let big_key = k("lr2_23/big-stream")?;
    let big_data = pattern(MULTI_CHUNK_LEN, 7);
    let src_meta = cluster.put_ec(&big_key, &big_data, raw_absent()).await?;

    let cross = RangeSpec {
      off: 500 * 1024,
      len: 32 * 1024,
    };
    let slice = cluster
      .range_read_ec_in_pool(&big_key, PoolId(1), cross)
      .await?;
    assert_eq!(slice, big_data[500 * 1024..532 * 1024]);
    assert!(matches!(
      cluster
        .range_read_ec_in_pool(&big_key, PoolId(2), cross)
        .await,
      Err(PoolErr::Obj(ObjErr::NotFound))
    ));

    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;
    let dst_ver =
      stream_relocate_key(&cluster, &big_key, src_meta.size_byte, PoolId(1), PoolId(2)).await?;
    // Live entry must remain on pool 1 until CAS commit completes.
    assert_eq!(
      cluster.head_ec_in_pool(&big_key, PoolId(1)).await?.version,
      src_meta.version
    );
    assert!(matches!(
      cluster.head_ec_in_pool(&big_key, PoolId(2)).await,
      Err(PoolErr::Obj(ObjErr::NotFound))
    ));

    let moved = cluster
      .commit_relocate_cas(&big_key, PoolId(1), src_meta.version, dst_ver)
      .await?;
    assert!(moved);
    assert_eq!(
      cluster.head_ec_in_pool(&big_key, PoolId(2)).await?.version,
      dst_ver
    );
    assert!(matches!(
      cluster.head_ec_in_pool(&big_key, PoolId(1)).await,
      Err(PoolErr::Obj(ObjErr::NotFound))
    ));
    assert_eq!(cluster.get_ec(&big_key).await?, big_data);
    assert_eq!(
      cluster
        .range_read_ec_in_pool(&big_key, PoolId(2), cross)
        .await?,
      big_data[500 * 1024..532 * 1024]
    );
    assert!(matches!(
      cluster
        .range_read_ec_in_pool(&big_key, PoolId(1), cross)
        .await,
      Err(PoolErr::Obj(ObjErr::NotFound))
    ));

    // Inline and empty payloads also relocate cleanly through the streaming staging path.
    for (raw_key, payload) in [
      ("lr2_23/inline", pattern(4 * 1024, 19)),
      ("lr2_23/empty", Vec::new()),
    ] {
      cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
      let key = k(raw_key)?;
      let meta = cluster.put_ec(&key, &payload, raw_absent()).await?;
      cluster.set_pool_weight_persisted(PoolId(2), 100).await?;
      let ver = stream_relocate_key(&cluster, &key, meta.size_byte, PoolId(1), PoolId(2)).await?;
      assert!(
        cluster
          .commit_relocate_cas(&key, PoolId(1), meta.version, ver)
          .await?
      );
      assert_eq!(cluster.head_ec_in_pool(&key, PoolId(2)).await?.version, ver);
      assert_eq!(cluster.get_ec(&key).await?, payload);
    }
    Ok(())
  })
}

#[test]
fn lr2_23_stage_relocate_stream_abort_and_discard_clean_orphans() -> TestResult {
  run_test(async {
    let (cluster, p1_drives, p2_drives) = open_two_pool().await?;
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    let key = k("lr2_23/abort-discard")?;
    let payload = pattern(MULTI_CHUNK_LEN, 41);
    let src_meta = cluster.put_ec(&key, &payload, raw_absent()).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;

    // Abort after flushing at least one full EC chunk (> 512 KiB).
    let mut init = StreamPutInit::new(key.clone(), raw_over());
    init.chunk_byte = STREAM_STEP;
    let sent = Rc::new(Cell::new(0_usize));
    let abort_data = payload.clone();
    let err = cluster
      .stage_relocate_put_stream(init, PoolId(1), Some(PoolId(2)), || {
        let sent = Rc::clone(&sent);
        let data = abort_data.clone();
        async move {
          let off = sent.get();
          if off >= 520 * 1024 {
            return Err(ObjErr::Cancelled);
          }
          let end = (off + STREAM_STEP).min(data.len());
          sent.set(end);
          Ok(Some(data[off..end].to_vec()))
        }
      })
      .await
      .err()
      .ok_or("expected cancelled error")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::Cancelled)));
    assert_eq!(cluster.get_ec(&key).await?, payload);

    let t0 = Instant::now();
    let _ = cluster.run_gc_pass_at(t0, 64).await?;
    let t1 = t0 + GRACE;
    let _ = cluster.run_gc_pass_at(t1, 64).await?;
    assert_eq!(count_shards(&p2_drives, key.as_str()).await?, 0);
    assert_eq!(count_shards(&p1_drives, key.as_str()).await?, 6);

    // Complete stage followed by discard cleans up destination shards without moving the object.
    let dst_ver =
      stream_relocate_key(&cluster, &key, src_meta.size_byte, PoolId(1), PoolId(2)).await?;
    assert!(count_shards(&p2_drives, key.as_str()).await? > 0);
    cluster.discard_staged_relocate(&key, dst_ver).await?;
    let _ = cluster.run_gc_pass_at(t1, 64).await?;
    let _ = cluster.run_gc_pass_at(t1 + GRACE, 64).await?;
    assert_eq!(count_shards(&p2_drives, key.as_str()).await?, 0);
    assert_eq!(
      cluster.head_ec_in_pool(&key, PoolId(1)).await?.version,
      src_meta.version
    );
    assert_eq!(cluster.get_ec(&key).await?, payload);
    Ok(())
  })
}
