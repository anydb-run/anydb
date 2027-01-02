//! LR2_09 regression tests: durable `next_chunk_idx` checkpointing, `PGCI v2` 6-field
//! compatibility, contiguous progress barriers, late-arrival confirmation, and replay safety.

use core::{error::Error, future::Future};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, GcPassBudget, PoolCfg, PoolCluster};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use byte_b64::B64_ORD;
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use hio::Runtime;
use icode::{Decode, Encode};
use ihash::hash128;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestCluster = PoolCluster<TestDrive, MemObjStore>;

const C_SMALL: &[u8; 37] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Encode, Decode)]
enum TestGcOrigin {
  #[default]
  Unpublished,
  Obsolete,
  UnpublishedInflight,
  UnpublishedConfirmed,
}

#[derive(Encode)]
struct LegacyGcIntent {
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
  origin: TestGcOrigin,
}

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
struct FullGcIntent {
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
  origin: TestGcOrigin,
  next_chunk_idx: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode)]
#[repr(u8)]
enum TestHandoffKind {
  Obsolete = 1,
  Unpublished = 2,
  UnpublishedInflight = 3,
}

#[derive(Encode)]
struct TestGcHandoff {
  kind: TestHandoffKind,
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
}

#[derive(Default)]
struct DriveCounters {
  deletes: Cell<usize>,
}

#[derive(Clone)]
struct TestDrive {
  inner: MemObjStore,
  counters: Rc<DriveCounters>,
  fail_key: Rc<RefCell<Option<ObjKey>>>,
}

impl TestDrive {
  fn new(counters: Rc<DriveCounters>) -> Self {
    Self {
      inner: MemObjStore::new(),
      counters,
      fail_key: Rc::new(RefCell::new(None)),
    }
  }
}

impl ObjStore for TestDrive {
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.counters.deletes.set(self.counters.deletes.get() + 1);
    if self.fail_key.borrow().as_ref() == Some(key) {
      return Err(ObjErr::Backend("injected shard delete error".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn k(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn push_u64(out: &mut String, mut v: u64) {
  if v < C_SMALL.len() as u64 {
    out.push(char::from(C_SMALL[v as usize]));
    return;
  }
  let (mut buf, mut len) = ([0_u8; 11], 0_usize);
  while v > 0 {
    buf[len] = B64_ORD[(v & 63) as usize];
    v >>= 6;
    len += 1;
  }
  out.push(char::from(b'a' + (len as u8 - 1)));
  for &b in buf[..len].iter().rev() {
    out.push(char::from(b));
  }
}

fn shard_key(ver: u64, chunk: usize, key: &ObjKey, shard: usize) -> TestResult<ObjKey> {
  let mut raw = String::with_capacity(24 + key.as_str().len());
  raw.push_str("p0-");
  push_u64(&mut raw, ver);
  if chunk == 0 {
    raw.push('o');
  } else {
    raw.push('c');
    push_u64(&mut raw, chunk as u64);
  }
  raw.push('/');
  raw.push_str(key.as_str());
  raw.push('/');
  push_u64(&mut raw, shard as u64);
  k(&raw)
}

fn seal_frame(magic: &[u8; 4], version: u16, payload: Vec<u8>) -> Vec<u8> {
  let mut raw = Vec::with_capacity(6 + payload.len() + 4);
  raw.extend_from_slice(magic);
  raw.extend_from_slice(&version.to_le_bytes());
  raw.extend_from_slice(&payload);
  raw.extend_from_slice(&crc32c(&raw).to_le_bytes());
  raw
}

async fn put_legacy_intent(
  meta: &MemObjStore,
  key: &ObjKey,
  version: u64,
  chunk_cnt: u32,
  origin: TestGcOrigin,
) -> TestResult<ObjKey> {
  let bucket = u8::from(origin == TestGcOrigin::Obsolete);
  let payload = icode::encode(&LegacyGcIntent {
    pool_id: 1,
    set_id: 0,
    version,
    chunk_cnt,
    key: key.as_str().to_owned(),
    origin,
  });
  let gkey = k(&format!(
    "sys/pool/gc/{bucket}/{version:016x}/{}",
    key.as_str()
  ))?;
  meta
    .put(&gkey, &seal_frame(b"PGCI", 2, payload), raw_absent())
    .await?;
  Ok(gkey)
}

async fn put_full_intent(meta: &MemObjStore, intent: &FullGcIntent) -> TestResult<ObjKey> {
  let bucket = u8::from(intent.origin == TestGcOrigin::Obsolete);
  let gkey = k(&format!(
    "sys/pool/gc/{bucket}/{:016x}/{}",
    intent.version, intent.key
  ))?;
  meta
    .put(
      &gkey,
      &seal_frame(b"PGCI", 2, icode::encode(intent)),
      raw_absent(),
    )
    .await?;
  Ok(gkey)
}

async fn decode_intent(meta: &MemObjStore, gkey: &ObjKey) -> TestResult<FullGcIntent> {
  let data = meta.get(gkey).await?.data;
  if data.len() < 10 || &data[..4] != b"PGCI" {
    return Err("invalid PGCI frame".into());
  }
  let body = &data[6..data.len() - 4];
  Ok(icode::decode(body).map_err(|err| format!("decode PGCI failed: {err}"))?)
}

async fn seed_shards(drives: &[TestDrive], key: &ObjKey, ver: u64, chunk_cnt: usize) -> TestResult {
  let cond = raw_absent();
  for c in 0..chunk_cnt {
    for (s, drv) in drives.iter().enumerate() {
      drv
        .inner
        .put(&shard_key(ver, c, key, s)?, b"shard", cond.clone())
        .await?;
    }
  }
  Ok(())
}

async fn count_drive_shards(drive: &MemObjStore, frag: &str) -> TestResult<usize> {
  let page = drive.list_page(&ListPageReq::prefix("", 1024)).await?;
  Ok(
    page
      .item_li
      .iter()
      .filter(|m| m.key.as_str().contains(frag))
      .count(),
  )
}

fn setup_drives() -> (MemObjStore, Rc<DriveCounters>, Vec<TestDrive>) {
  let meta = MemObjStore::new();
  let counters = Rc::new(DriveCounters::default());
  let drives = (0..6)
    .map(|_| TestDrive::new(Rc::clone(&counters)))
    .collect();
  (meta, counters, drives)
}

async fn open_cluster(
  meta: &MemObjStore,
  drives: &[TestDrive],
  gc_grace: Duration,
) -> TestResult<TestCluster> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("cp-d{i}"), d.clone()))
    .collect();
  let pool = PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096)?,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cfg = ClusterCfg {
    gc_grace,
    ..ClusterCfg::default()
  };
  Ok(PoolCluster::open(meta.clone(), cfg, vec![pool]).await?)
}

fn run_test<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  Runtime::new()?.block_on(Box::pin(fut))
}

#[test]
fn lr2_09_pgci_v2_backward_compat_and_checkpoint_resume() -> TestResult {
  run_test(async {
    let grace = Duration::from_secs(30);
    let (meta, counters, drives) = setup_drives();
    let cluster = open_cluster(&meta, &drives, grace).await?;
    let (legacy_bad, bad_ver) = (k("lr2_09/legacy-truncated")?, 10_u64);
    seed_shards(&drives, &legacy_bad, bad_ver, 2).await?;
    let bad_gkey =
      put_legacy_intent(&meta, &legacy_bad, bad_ver, 2, TestGcOrigin::Obsolete).await?;
    let bad_out = cluster
      .run_gc_pass_bounded(GcPassBudget {
        max_intents: 4,
        max_deleted_shards: Some(32),
        max_duration: None,
      })
      .await?;
    assert_eq!(bad_out.stats.retry_later, 1);
    assert_eq!(bad_out.stats.reclaimed_intents, 0);
    assert_eq!(counters.deletes.get(), 0);
    meta.delete(&bad_gkey, DeleteCond::any()).await?;

    let (doomed, ver, chunks) = (k("lr2_09/legacy-resume")?, 11_u64, 10_usize);
    seed_shards(&drives, &doomed, ver, chunks).await?;
    let gkey = put_full_intent(
      &meta,
      &FullGcIntent {
        pool_id: 1,
        set_id: 0,
        version: ver,
        chunk_cnt: chunks as u32,
        key: doomed.as_str().to_owned(),
        origin: TestGcOrigin::Obsolete,
        next_chunk_idx: 0,
      },
    )
    .await?;

    let t0 = Instant::now();
    let arm = cluster
      .run_gc_pass_bounded_at(
        t0,
        GcPassBudget {
          max_intents: 8,
          max_deleted_shards: Some(64),
          max_duration: None,
        },
      )
      .await?;
    assert_eq!(arm.stats.deferred_grace, 1);

    let p1 = cluster
      .run_gc_pass_bounded_at(
        t0 + grace,
        GcPassBudget {
          max_intents: 8,
          max_deleted_shards: Some(20),
          max_duration: None,
        },
      )
      .await?;
    assert!(p1.budget_exhausted && p1.has_more);
    assert_eq!(p1.stats.advanced_intents, 1);
    assert_eq!(p1.stats.reclaimed_intents, 0);
    assert_eq!(p1.stats.deleted_shards, 20);
    assert_eq!(decode_intent(&meta, &gkey).await?.next_chunk_idx, 3);
    drop(cluster);

    // Reopen must still enforce gc_grace when next_chunk_idx > 0.
    let reopened = open_cluster(&meta, &drives, grace).await?;
    counters.deletes.set(0);
    let t1 = Instant::now();
    let gated = reopened
      .run_gc_pass_bounded_at(
        t1,
        GcPassBudget {
          max_intents: 8,
          max_deleted_shards: Some(128),
          max_duration: None,
        },
      )
      .await?;
    assert_eq!(gated.stats.deferred_grace, 1);
    assert_eq!(counters.deletes.get(), 0);

    let done = reopened
      .run_gc_pass_bounded_at(
        t1 + grace,
        GcPassBudget {
          max_intents: 8,
          max_deleted_shards: Some(128),
          max_duration: None,
        },
      )
      .await?;
    assert_eq!(done.stats.reclaimed_intents, 1);
    assert_eq!(done.stats.deleted_shards, 40);
    assert_eq!(counters.deletes.get(), (chunks - 3) * drives.len());
    assert!(matches!(meta.head(&gkey).await, Err(ObjErr::NotFound)));
    for drv in &drives {
      assert_eq!(
        count_drive_shards(&drv.inner, "lr2_09/legacy-resume").await?,
        0
      );
    }
    Ok(())
  })
}

#[test]
fn lr2_09_mid_wave_error_and_offline_drive_do_not_advance_past_gap() -> TestResult {
  run_test(async {
    // Part A: contiguous checkpoint stops before chunk 1 when chunk 1 shard 2 errors.
    let (meta, _counters, drives) = setup_drives();
    let cluster = open_cluster(&meta, &drives, Duration::ZERO).await?;
    let (key_a, ver_a) = (k("lr2_09/err-gap")?, 21_u64);
    seed_shards(&drives, &key_a, ver_a, 6).await?;
    let gkey_a = put_full_intent(
      &meta,
      &FullGcIntent {
        pool_id: 1,
        set_id: 0,
        version: ver_a,
        chunk_cnt: 6,
        key: key_a.as_str().to_owned(),
        origin: TestGcOrigin::Obsolete,
        next_chunk_idx: 0,
      },
    )
    .await?;
    *drives[2].fail_key.borrow_mut() = Some(shard_key(ver_a, 1, &key_a, 2)?);

    let out_a = cluster
      .run_gc_pass_bounded(GcPassBudget {
        max_intents: 4,
        max_deleted_shards: Some(24),
        max_duration: None,
      })
      .await?;
    assert!(out_a.budget_exhausted);
    assert_eq!(out_a.stats.advanced_intents, 1);
    assert_eq!(decode_intent(&meta, &gkey_a).await?.next_chunk_idx, 1);

    // Part B: offline drive blocks checkpoint advancement entirely.
    let (meta_b, _counters_b, drives_b) = setup_drives();
    let cluster_b = open_cluster(&meta_b, &drives_b, Duration::ZERO).await?;
    let (key_b, ver_b) = (k("lr2_09/offline-gap")?, 22_u64);
    seed_shards(&drives_b, &key_b, ver_b, 6).await?;
    let gkey_b = put_full_intent(
      &meta_b,
      &FullGcIntent {
        pool_id: 1,
        set_id: 0,
        version: ver_b,
        chunk_cnt: 6,
        key: key_b.as_str().to_owned(),
        origin: TestGcOrigin::Obsolete,
        next_chunk_idx: 0,
      },
    )
    .await?;
    assert!(cluster_b.set_drive_online("cp-d4", false));

    let out_b = cluster_b
      .run_gc_pass_bounded(GcPassBudget {
        max_intents: 4,
        max_deleted_shards: Some(12),
        max_duration: None,
      })
      .await?;
    assert!(out_b.budget_exhausted);
    assert_eq!(out_b.stats.advanced_intents, 0);
    assert_eq!(decode_intent(&meta_b, &gkey_b).await?.next_chunk_idx, 0);
    Ok(())
  })
}

#[test]
fn lr2_09_unpublished_and_inflight_checkpoint_trigger_confirm_from_zero() -> TestResult {
  run_test(async {
    let (meta, _counters, drives) = setup_drives();
    let cluster = open_cluster(&meta, &drives, Duration::ZERO).await?;

    // Unpublished intent checkpointed mid-way must transition to UnpublishedConfirmed with reset 0.
    let (u_key, u_ver) = (k("lr2_09/unpub-confirm")?, 31_u64);
    seed_shards(&drives, &u_key, u_ver, 6).await?;
    let u_gkey = put_full_intent(
      &meta,
      &FullGcIntent {
        pool_id: 1,
        set_id: 0,
        version: u_ver,
        chunk_cnt: 6,
        key: u_key.as_str().to_owned(),
        origin: TestGcOrigin::Unpublished,
        next_chunk_idx: 0,
      },
    )
    .await?;

    let p1 = cluster
      .run_gc_pass_bounded(GcPassBudget {
        max_intents: 4,
        max_deleted_shards: Some(18),
        max_duration: None,
      })
      .await?;
    assert_eq!(p1.stats.advanced_intents, 1);
    assert_eq!(decode_intent(&meta, &u_gkey).await?.next_chunk_idx, 3);

    let p2 = cluster
      .run_gc_pass_bounded(GcPassBudget {
        max_intents: 4,
        max_deleted_shards: Some(128),
        max_duration: None,
      })
      .await?;
    assert_eq!(
      (
        p2.stats.reclaimed_intents,
        p2.stats.advanced_intents,
        p2.stats.retry_later
      ),
      (0, 0, 1)
    );
    let view = decode_intent(&meta, &u_gkey).await?;
    assert_eq!(view.origin, TestGcOrigin::UnpublishedConfirmed);
    assert_eq!(view.next_chunk_idx, 0);

    let p3 = cluster
      .run_gc_pass_bounded(GcPassBudget {
        max_intents: 4,
        max_deleted_shards: Some(128),
        max_duration: None,
      })
      .await?;
    assert_eq!(p3.stats.reclaimed_intents, 1);

    // UnpublishedInflight starting at next_chunk_idx == chunk_cnt must still confirm from 0.
    let (i_key, i_ver) = (k("lr2_09/inflight-tail")?, 32_u64);
    let i_gkey = put_full_intent(
      &meta,
      &FullGcIntent {
        pool_id: 1,
        set_id: 0,
        version: i_ver,
        chunk_cnt: 6,
        key: i_key.as_str().to_owned(),
        origin: TestGcOrigin::UnpublishedInflight,
        next_chunk_idx: 6,
      },
    )
    .await?;
    let i1 = cluster
      .run_gc_pass_bounded(GcPassBudget {
        max_intents: 4,
        max_deleted_shards: Some(128),
        max_duration: None,
      })
      .await?;
    assert_eq!((i1.stats.reclaimed_intents, i1.stats.retry_later), (0, 1));
    let i_view = decode_intent(&meta, &i_gkey).await?;
    assert_eq!(i_view.origin, TestGcOrigin::UnpublishedConfirmed);
    assert_eq!(i_view.next_chunk_idx, 0);
    let i2 = cluster
      .run_gc_pass_bounded(GcPassBudget {
        max_intents: 4,
        max_deleted_shards: Some(128),
        max_duration: None,
      })
      .await?;
    assert_eq!(i2.stats.reclaimed_intents, 1);
    Ok(())
  })
}

#[test]
fn lr2_09_handoff_replay_does_not_reset_checkpoint_or_confirmed() -> TestResult {
  run_test(async {
    let (meta, _counters, drives) = setup_drives();
    let cluster = open_cluster(&meta, &drives, Duration::ZERO).await?;
    let cases = [
      (
        "lr2_09/replay-unpub",
        41_u64,
        TestGcOrigin::UnpublishedConfirmed,
        4_u32,
        TestHandoffKind::Unpublished,
      ),
      (
        "lr2_09/replay-inflight",
        42_u64,
        TestGcOrigin::UnpublishedConfirmed,
        5_u32,
        TestHandoffKind::UnpublishedInflight,
      ),
      (
        "lr2_09/replay-obsolete",
        43_u64,
        TestGcOrigin::Obsolete,
        3_u32,
        TestHandoffKind::Obsolete,
      ),
    ];
    let mut expected = Vec::with_capacity(cases.len());
    for (raw_key, ver, origin, next_chunk_idx, handoff_kind) in cases {
      let key = k(raw_key)?;
      let gkey = put_full_intent(
        &meta,
        &FullGcIntent {
          pool_id: 1,
          set_id: 0,
          version: ver,
          chunk_cnt: 8,
          key: key.as_str().to_owned(),
          origin,
          next_chunk_idx,
        },
      )
      .await?;
      let key_hash = hash128(key.as_str().as_bytes());
      let hkey = k(&format!("sys/pool/handoff/{key_hash:032x}/{ver:016x}"))?;
      let payload = icode::encode(&TestGcHandoff {
        kind: handoff_kind,
        pool_id: 1,
        set_id: 0,
        version: ver,
        chunk_cnt: 8,
        key: key.as_str().to_owned(),
      });
      meta
        .put(&hkey, &seal_frame(b"PGCH", 1, payload), raw_absent())
        .await?;
      expected.push((gkey, origin, next_chunk_idx));
    }

    let out = cluster
      .run_gc_cycle_bounded(GcPassBudget {
        max_intents: 8,
        max_deleted_shards: Some(0),
        max_duration: None,
      })
      .await?;
    assert_eq!(out.replayed_handoffs, expected.len());
    for (gkey, origin, next_chunk_idx) in expected {
      let after = decode_intent(&meta, &gkey).await?;
      assert_eq!(after.origin, origin);
      assert_eq!(after.next_chunk_idx, next_chunk_idx);
    }
    Ok(())
  })
}
