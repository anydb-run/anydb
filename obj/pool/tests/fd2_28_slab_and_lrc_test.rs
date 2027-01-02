//! FD2_28 regression tests: `ShardSlab` contiguous layout & dispatch, `LocalShardPool` reuse,
//! `LrcLayoutHint`, `adaptive_lrc_stripe_align`, and `POOL_ALG_EC_LRC` rejection / round-trip invariants.

use core::{error::Error as StdError, iter::repeat_n, time::Duration};
use std::future::Future;

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, LocalShardPool, LrcLayoutHint,
  POOL_ALG_EC_LRC, POOL_ALG_EC_SIMD, POOL_STRIPE_FLAG_ENCRYPTED, PoolCfg, PoolCluster, PoolErr,
  ShardSlab, adaptive_lrc_stripe_align, single_drive_profile,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{PoolId, SetId};
use crc32c_simd::crc32c;
use ec_simd::EcProfile;
use hio::Runtime;
use ihash::hash128;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn run_test<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  Runtime::new()?.block_on(Box::pin(fut))
}

fn recompute_pobj_crcs(raw: &mut [u8]) {
  let body_len = u32::from_le_bytes([raw[88], raw[89], raw[90], raw[91]]) as usize;
  let body_crc = crc32c(&raw[112..112 + body_len]);
  raw[92..96].copy_from_slice(&body_crc.to_le_bytes());
  let head_crc = crc32c(&raw[..108]);
  raw[108..112].copy_from_slice(&head_crc.to_le_bytes());
}

fn recompute_anyframe_crcs(raw: &mut [u8]) {
  let payload_len = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]) as usize;
  let payload_crc = crc32c(&raw[24..24 + payload_len]);
  raw[16..20].copy_from_slice(&payload_crc.to_le_bytes());
  let hdr_crc = crc32c(&raw[..20]);
  raw[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
}

#[test]
fn fd2_28_shard_slab_contiguous_layout_boundaries_and_pool_reuse() {
  let pool = LocalShardPool::default();
  assert_eq!(pool.free_cnt(), 0);

  // Build a 4-shard contiguous slab backed by `LocalShardPool`.
  let shard_cnt = 4_usize;
  let shard_len = 512_usize;
  let mut buf = pool.acquire(shard_cnt * shard_len);
  for s in 0..shard_cnt {
    buf.extend(repeat_n((0x10 + s) as u8, shard_len));
  }
  let slab = ShardSlab::from_contiguous(buf, shard_cnt, shard_len);
  assert!(slab.is_contiguous());
  assert_eq!(slab.shard_cnt(), shard_cnt);
  for s in 0..shard_cnt {
    let slice = slab.shard(s);
    assert_eq!(slice.len(), shard_len);
    assert!(slice.iter().all(|&b| b == (0x10 + s) as u8));
  }
  assert!(slab.shard(shard_cnt).is_empty());
  assert!(slab.shard(usize::MAX).is_empty());

  slab.recycle_into(&pool);
  assert_eq!(pool.free_cnt(), 1);

  // Also cache a tiny buffer after the large one and verify `acquire` prefers the large buffer.
  pool.release(Vec::with_capacity(64));
  assert_eq!(pool.free_cnt(), 2);
  let large_reused = pool.acquire(2048);
  assert!(large_reused.capacity() >= 2048);
  assert!(large_reused.is_empty());
  assert_eq!(pool.free_cnt(), 1);
  let small_reused = pool.acquire(32);
  assert!(small_reused.capacity() >= 64);
  assert_eq!(pool.free_cnt(), 0);

  // Truncated contiguous buffer boundary: never panics even when `idx * shard_len >= buf.len()`.
  let short = ShardSlab::from_contiguous(vec![0xAB_u8; 700], 4, 512);
  assert_eq!(short.shard(0).len(), 512);
  assert_eq!(short.shard(1).len(), 188);
  assert!(short.shard(2).is_empty());
  assert!(short.shard(3).is_empty());
  short.recycle_into(&pool);
  assert_eq!(pool.free_cnt(), 1);
}

#[test]
fn fd2_28_shard_slab_dispatch_direct_and_ec_roundtrip() -> TestResult {
  run_test(async {
    // 1. Direct `1+0` pool dispatching via `ShardSlab::Contiguous` and `LocalShardPool`.
    let meta_direct = MemObjStore::new();
    let d_direct = MemObjStore::new();
    let cfg_direct = PoolCfg::new(
      PoolId(1),
      single_drive_profile(1024),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: vec![DriveSpec::new("direct-d0", d_direct)],
      }],
    );
    let direct_cluster =
      PoolCluster::open(meta_direct, ClusterCfg::default(), vec![cfg_direct]).await?;

    let direct_key = ObjKey::parse("fd2_28/direct-multi")?;
    let direct_payload: Vec<u8> = (0..DEFAULT_HOT_CHUNK_BYTE + 8192)
      .map(|i| ((i * 17 + 3) & 0xff) as u8)
      .collect();
    let direct_meta = direct_cluster
      .put_ec(
        &direct_key,
        &direct_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    assert_eq!(direct_meta.size_byte, direct_payload.len() as u64);
    assert_eq!(direct_cluster.get_ec(&direct_key).await?, direct_payload);
    assert_eq!(
      direct_cluster
        .range_read_ec(
          &direct_key,
          RangeSpec {
            off: DEFAULT_HOT_CHUNK_BYTE as u64 - 64,
            len: 256,
          }
        )
        .await?,
      direct_payload[DEFAULT_HOT_CHUNK_BYTE - 64..DEFAULT_HOT_CHUNK_BYTE + 192]
    );

    // 2. `4+2` EC pool dispatching unary, streaming, and packed batches through `ShardSlab`.
    let meta_ec = MemObjStore::new();
    let ec_drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let ec_drive_li = ec_drives
      .iter()
      .enumerate()
      .map(|(i, drv)| DriveSpec::new(format!("ec-d{i}"), drv.clone()))
      .collect();
    let cfg_ec = PoolCfg::new(
      PoolId(2),
      EcProfile::new(4, 2, 1024)?,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: ec_drive_li,
      }],
    );
    let ec_cluster = PoolCluster::open(meta_ec, ClusterCfg::default(), vec![cfg_ec]).await?;

    let ec_key = ObjKey::parse("fd2_28/ec-multi")?;
    let ec_payload: Vec<u8> = (0..DEFAULT_HOT_CHUNK_BYTE + 4096)
      .map(|i| ((i * 29 + 11) & 0xff) as u8)
      .collect();
    ec_cluster
      .put_ec(
        &ec_key,
        &ec_payload,
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
      )
      .await?;
    assert_eq!(ec_cluster.get_ec(&ec_key).await?, ec_payload);

    let stream_key = ObjKey::parse("fd2_28/ec-stream")?;
    let pieces = [vec![0x5A_u8; 200_000], vec![0xA5_u8; 200_000]];
    let mut sent = 0_usize;
    ec_cluster
      .put_stream(
        StreamPutInit::new(
          stream_key.clone(),
          PutCond::if_absent().with_codec(CodecKind::Raw),
        ),
        || {
          let out = pieces.get(sent).cloned();
          sent += 1;
          async move { Ok(out) }
        },
      )
      .await?;
    let mut got_stream = Vec::new();
    ec_cluster
      .get_stream(StreamGetReq::new(stream_key), |chunk| {
        got_stream.extend_from_slice(&chunk);
        async { Ok(()) }
      })
      .await?;
    assert_eq!(
      got_stream,
      [pieces[0].as_slice(), pieces[1].as_slice()].concat()
    );

    let pack_key = ObjKey::parse("fd2_28/ec-pack")?;
    let n1 = vec![0x31_u8; 20 * 1024];
    let n2 = vec![0x42_u8; 24 * 1024];
    ec_cluster
      .put_ec_packed_batch(&pack_key, 77, &[(10, &n1), (20, &n2)], PutCond::if_absent())
      .await?;
    assert_eq!(ec_cluster.get_ec_packed_needle(&pack_key, 10).await?, n1);
    assert_eq!(ec_cluster.get_ec_packed_needle(&pack_key, 20).await?, n2);
    Ok(())
  })
}

#[test]
fn fd2_28_lrc_layout_hint_and_adaptive_stripe_align_invariants() -> TestResult {
  let p42 = EcProfile::new(4, 2, 256)?;
  assert_eq!(adaptive_lrc_stripe_align(p42, 0), 256);
  assert_eq!(adaptive_lrc_stripe_align(p42, 1), 256);
  assert_eq!(adaptive_lrc_stripe_align(p42, 2), 256);
  // `lcm(256, 3 * 16 = 48) == 768` preserves divisibility for both 256 and 3 local groups.
  assert_eq!(adaptive_lrc_stripe_align(p42, 3), 768);
  assert_eq!(768 % p42.stripe_byte, 0);
  assert_eq!(768 % (3 * 16), 0);

  let p82 = EcProfile::new(8, 2, 1024)?;
  let align_82_g4 = adaptive_lrc_stripe_align(p82, 4);
  assert_eq!(align_82_g4 % p82.stripe_byte, 0);
  assert_eq!(align_82_g4 % (4 * 16), 0);

  // Checked overflow guard falls back to base `stripe_byte` instead of saturating to `u32::MAX`.
  let huge = EcProfile::new(4, 2, 1_u32 << 30)?;
  assert_eq!(adaptive_lrc_stripe_align(huge, 5), 1_u32 << 30);

  let hint_rs = LrcLayoutHint::from_profile(p82, 0, 2);
  assert_eq!(hint_rs.local_parity_cnt, 0);
  assert_eq!(hint_rs.stripe_align_byte, 1024);
  assert!(hint_rs.is_valid());

  let hint_lrc = LrcLayoutHint::from_profile(p82, 2, 1);
  assert_eq!(hint_lrc.data_cnt, 8);
  assert_eq!(hint_lrc.local_group_cnt, 2);
  assert_eq!(hint_lrc.local_parity_cnt, 1);
  assert_eq!(hint_lrc.global_parity_cnt, 2);
  assert!(hint_lrc.is_valid());

  // `local_group_cnt == 1` must also enforce 16-byte alignment when `stripe_byte % 16 != 0`.
  let p31 = EcProfile::new(3, 1, 72)?;
  assert_eq!(adaptive_lrc_stripe_align(p31, 1), 144);
  let hint_g1 = LrcLayoutHint::from_profile(p31, 1, 1);
  assert_eq!(hint_g1.stripe_align_byte, 144);
  assert!(hint_g1.is_valid());

  // Invalid `LrcLayoutHint` boundary rejections.
  assert!(
    !LrcLayoutHint {
      data_cnt: 0,
      ..hint_rs
    }
    .is_valid()
  );
  assert!(
    !LrcLayoutHint {
      data_cnt: 5,
      local_group_cnt: 2,
      local_parity_cnt: 1,
      global_parity_cnt: 2,
      stripe_align_byte: 320,
    }
    .is_valid()
  );
  assert!(
    !LrcLayoutHint {
      local_parity_cnt: 0,
      ..hint_lrc
    }
    .is_valid()
  );
  assert!(
    !LrcLayoutHint {
      local_group_cnt: 4,
      local_parity_cnt: 64,
      ..hint_lrc
    }
    .is_valid()
  );
  assert!(
    !LrcLayoutHint {
      stripe_align_byte: 32,
      ..hint_lrc
    }
    .is_valid()
  );
  assert!(
    !LrcLayoutHint {
      stripe_align_byte: 1024,
      data_cnt: 6,
      local_group_cnt: 3,
      local_parity_cnt: 1,
      global_parity_cnt: 2,
    }
    .is_valid()
  );
  Ok(())
}

#[test]
fn fd2_28_pool_alg_lrc_rejection_and_simd_roundtrip() -> TestResult {
  run_test(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cfg = PoolCfg::new(
      PoolId(1),
      EcProfile::new(4, 2, 1024)?,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: drives
          .iter()
          .enumerate()
          .map(|(i, drv)| DriveSpec::new(format!("lrc-d{i}"), drv.clone()))
          .collect(),
      }],
    );
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

    let key = ObjKey::parse("fd2_28/alg-check")?;
    let payload = vec![0x6B_u8; 32 * 1024];
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    cluster.flush_storage_stats().await?;

    let ekey = ObjKey::parse("sys/pool/obj/fd2_28/alg-check")?;
    let orig_entry = meta.get(&ekey).await?.data;
    assert_eq!(orig_entry[6], POOL_ALG_EC_SIMD);
    assert_eq!(&orig_entry[10..12], &[0, 0]);
    assert_eq!(orig_entry[12], 0);

    // Reject reserved `POOL_ALG_EC_LRC` and unknown alg_id values in both full decode and prefix probe.
    for bad_alg in [0_u8, POOL_ALG_EC_LRC, 3_u8, 255_u8] {
      let mut tampered = orig_entry.clone();
      tampered[6] = bad_alg;
      recompute_pobj_crcs(&mut tampered);
      meta
        .put(
          &ekey,
          &tampered,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await?;

      let get_err = cluster.get_ec(&key).await.unwrap_err();
      assert!(
        matches!(get_err, PoolErr::Obj(ObjErr::Protocol(_))),
        "expected Protocol error for POBJ alg_id={bad_alg}, got {get_err:?}"
      );
      let head_err = cluster.head_ec(&key).await.unwrap_err();
      assert!(matches!(head_err, PoolErr::Obj(ObjErr::Protocol(_))));
      let prefix_err = cluster
        .reconcile_storage_stats_paged(64, Duration::ZERO)
        .await
        .unwrap_err();
      assert!(
        matches!(prefix_err, PoolErr::Obj(ObjErr::Protocol(_))),
        "expected Protocol error on prefix probe for alg_id={bad_alg}, got {prefix_err:?}"
      );
    }

    // Reject reserved `POOL_STRIPE_FLAG_ENCRYPTED` in `POBJ`.
    let mut enc_entry = orig_entry.clone();
    enc_entry[12] = POOL_STRIPE_FLAG_ENCRYPTED;
    recompute_pobj_crcs(&mut enc_entry);
    meta
      .put(
        &ekey,
        &enc_entry,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    assert!(matches!(
      cluster.get_ec(&key).await,
      Err(PoolErr::Obj(ObjErr::Protocol(_)))
    ));

    // Restore valid `POBJ` and verify full round-trip + stats reconciliation.
    meta
      .put(
        &ekey,
        &orig_entry,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    assert_eq!(cluster.get_ec(&key).await?, payload);
    let stats = cluster
      .reconcile_storage_stats_paged(64, Duration::ZERO)
      .await?;
    assert_eq!(stats.live_obj_cnt, 1);

    // Reject `POOL_ALG_EC_LRC` in `PTOP` (`sys/pool/topo/head`).
    let topo_key = ObjKey::parse("sys/pool/topo/head")?;
    let orig_topo = meta.get(&topo_key).await?.data;
    assert_eq!(orig_topo[24], POOL_ALG_EC_SIMD);
    let mut lrc_topo = orig_topo.clone();
    lrc_topo[24] = POOL_ALG_EC_LRC;
    recompute_anyframe_crcs(&mut lrc_topo);
    meta
      .put(
        &topo_key,
        &lrc_topo,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    let topo_err =
      match PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await {
        Ok(_) => return Err("expected PTOP POOL_ALG_EC_LRC rejection".into()),
        Err(err) => err,
      };
    assert!(
      matches!(topo_err, PoolErr::Obj(ObjErr::Protocol(_))),
      "expected Protocol error for PTOP POOL_ALG_EC_LRC, got {topo_err:?}"
    );

    // Restore valid `PTOP` and verify reopen round-trip.
    meta
      .put(
        &topo_key,
        &orig_topo,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await?;
    assert_eq!(reopened.get_ec(&key).await?, payload);
    Ok(())
  })
}

#[test]
fn gv11_07_pool_cfg_lrc_validation_multichunk_single_pass_crc_and_digest() -> TestResult {
  run_test(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cfg = PoolCfg::new(
      PoolId(1),
      EcProfile::new(4, 2, 1024)?,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: drives
          .iter()
          .enumerate()
          .map(|(i, drv)| DriveSpec::new(format!("gv11-d{i}"), drv.clone()))
          .collect(),
      }],
    );

    // PoolCfg LRC alignment integration: 1024 is divisible by 32 (2*16), but not 48 (3*16).
    let ok_hint = cfg.validate_lrc_alignment(2, 1)?;
    assert_eq!(ok_hint.stripe_align_byte, 1024);
    assert!(matches!(
      cfg.validate_lrc_alignment(3, 1),
      Err(PoolErr::InvalidProfile(_))
    ));

    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;

    // Multi-chunk `put_ec_verified` must reject corrupted checksum before writing any drive shard.
    let multi_payload: Vec<u8> = (0..DEFAULT_HOT_CHUNK_BYTE * 2 + 12_345)
      .map(|i| ((i * 37 + 5) & 0xff) as u8)
      .collect();
    let good_crc = crc32c(&multi_payload);
    let bad_key = ObjKey::parse("gv11_07/bad-multi")?;
    let bad_res = cluster
      .put_ec_verified(
        &bad_key,
        &multi_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
        Checksum::new(ChecksumAlg::Crc32c, good_crc ^ 1),
      )
      .await;
    assert!(matches!(
      bad_res,
      Err(PoolErr::Obj(ObjErr::Corrupt {
        expected,
        actual,
      })) if expected == (good_crc ^ 1) && actual == good_crc
    ));
    for drv in &drives {
      assert!(
        drv
          .list_page(&ListPageReq::prefix("", 16))
          .await?
          .item_li
          .is_empty()
      );
    }

    // Valid multi-chunk `put_ec_verified` succeeds with real 128-bit `content_digest` in `POBJ`.
    let good_key = ObjKey::parse("gv11_07/good-multi")?;
    let good_meta = cluster
      .put_ec_verified(
        &good_key,
        &multi_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
        Checksum::new(ChecksumAlg::Crc32c, good_crc),
      )
      .await?;
    assert_eq!(good_meta.size_byte, multi_payload.len() as u64);
    assert_eq!(cluster.get_ec(&good_key).await?, multi_payload);

    let ekey = ObjKey::parse("sys/pool/obj/gv11_07/good-multi")?;
    let raw_pobj = meta.get(&ekey).await?.data;
    assert_eq!(&raw_pobj[72..88], &hash128(&multi_payload).to_le_bytes());
    let loc = cluster
      .locator_async(&good_key)
      .await?
      .ok_or("missing locator")?;
    assert_eq!(loc.content_digest, hash128(&multi_payload).to_le_bytes());
    Ok(())
  })
}

#[test]
fn fd2_28_put_ec_verified_multi_pool_single_swrr_advance() -> TestResult {
  run_test(async {
    let meta = MemObjStore::new();
    let p1 = EcProfile::new(4, 2, 1024)?;
    let p2 = EcProfile::new(4, 2, 2048)?;
    let d1: Vec<MemObjStore> = (0..p1.total_cnt()).map(|_| MemObjStore::new()).collect();
    let d2: Vec<MemObjStore> = (0..p2.total_cnt()).map(|_| MemObjStore::new()).collect();
    let cfg1 = PoolCfg::new(
      PoolId(11),
      p1,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: d1
          .iter()
          .enumerate()
          .map(|(i, s)| DriveSpec::new(format!("p11-d{i}"), s.clone()))
          .collect(),
      }],
    );
    let cfg2 = PoolCfg::new(
      PoolId(12),
      p2,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: d2
          .iter()
          .enumerate()
          .map(|(i, s)| DriveSpec::new(format!("p12-d{i}"), s.clone()))
          .collect(),
      }],
    );

    let cluster = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg1, cfg2]).await?;
    let payload = vec![0x5C_u8; DEFAULT_HOT_CHUNK_BYTE + 4096];
    let crc = crc32c(&payload);

    let mut placed_pools = Vec::new();
    for idx in 0..4_usize {
      let key = ObjKey::parse(&format!("gv11_07/swrr/{idx}"))?;
      cluster
        .put_ec_verified(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
          Checksum::new(ChecksumAlg::Crc32c, crc),
        )
        .await?;
      let loc = cluster.locator_async(&key).await?.ok_or("missing loc")?;
      placed_pools.push(loc.pool_id);
      assert_eq!(cluster.get_ec(&key).await?, payload);
    }

    let p11_cnt = placed_pools.iter().filter(|id| **id == PoolId(11)).count();
    let p12_cnt = placed_pools.iter().filter(|id| **id == PoolId(12)).count();
    assert_eq!(
      (p11_cnt, p12_cnt),
      (2, 2),
      "expected single SWRR advance per put_ec_verified across 2 equal-weight pools, got {placed_pools:?}"
    );
    Ok(())
  })
}
