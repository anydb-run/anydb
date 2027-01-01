//! Regression tests for LR1_03: streamed uploads spill outside the disk write lock,
//! enforce staging quotas, and clean up uncommitted spills on cancellation and reopen.

use core::{error::Error, time::Duration};
use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond,
  StreamGetReq, StreamPutInit,
};
use hio::{
  Runtime, spawn_local,
  time::{now_ns, sleep, timeout},
};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;

const STREAM_STAGE_DIR: &str = "stream_stage";
const CHUNK_BYTE: usize = 256 * 1024;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr1-03-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn stage_file_count(root: &Path) -> usize {
  let dir = root.join(STREAM_STAGE_DIR);
  match fs::read_dir(dir) {
    Ok(entries) => entries
      .filter_map(Result::ok)
      .filter(|entry| entry.path().is_file())
      .count(),
    Err(_) => 0,
  }
}

fn disk_cfg(root: &Path) -> DiskCfg {
  DiskCfg {
    root: root.to_path_buf(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

async fn read_all(store: &DiskObjStore<MemVolStore>, key: &ObjKey) -> ObjResult<Vec<u8>> {
  let out = Rc::new(RefCell::new(Vec::new()));
  let out_ref = Rc::clone(&out);
  store
    .get_stream(
      StreamGetReq {
        chunk_byte: 128 * 1024,
        ..StreamGetReq::new(key.clone())
      },
      |chunk| {
        let out_ref = Rc::clone(&out_ref);
        async move {
          out_ref.borrow_mut().extend_from_slice(&chunk);
          Ok(())
        }
      },
    )
    .await?;
  let bytes = out.borrow().clone();
  Ok(bytes)
}

async fn stream_fixture(
  store: Rc<DiskObjStore<MemVolStore>>,
  key: String,
  chunk_cnt: usize,
  delay: Duration,
) -> ObjResult<()> {
  let key = ObjKey::parse(&key)?;
  let emitted = Cell::new(0_usize);
  store
    .put_stream(
      StreamPutInit {
        chunk_byte: CHUNK_BYTE,
        ..StreamPutInit::new(key, PutCond::if_absent().with_codec(CodecKind::Raw))
      },
      || {
        let call = emitted.get();
        emitted.set(call + 1);
        async move {
          if call >= chunk_cnt {
            return Ok(None);
          }
          if !delay.is_zero() {
            sleep(delay).await;
          }
          Ok(Some(vec![0x6B_u8; CHUNK_BYTE]))
        }
      },
    )
    .await?;
  Ok(())
}

#[test]
fn lr1_03_paused_stream_chunk_does_not_block_reads_or_writes() -> TestResult {
  let dir = CleanDir(temp_root("paused-stream"));
  let seg_bytes = 4 * 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = disk_cfg(&dir.0);

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?);
    for slot in 0..4_u32 {
      let key = ObjKey::parse(&format!("lr1_03/seed/{slot}"))?;
      store
        .put(
          &key,
          format!("seed-{slot}").as_bytes(),
          PutCond::if_absent(),
        )
        .await?;
    }

    let emitted = Rc::new(Cell::new(0_usize));
    let paused = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    let slow_task = {
      let store = Rc::clone(&store);
      let emitted = Rc::clone(&emitted);
      let paused = Rc::clone(&paused);
      let release = Rc::clone(&release);
      spawn_local(async move {
        let key = ObjKey::parse("lr1_03/paused").unwrap();
        store
          .put_stream(
            StreamPutInit {
              chunk_byte: CHUNK_BYTE,
              ..StreamPutInit::new(key, PutCond::if_absent().with_codec(CodecKind::Raw))
            },
            || {
              let call = emitted.get();
              emitted.set(call + 1);
              let paused = Rc::clone(&paused);
              let release = Rc::clone(&release);
              async move {
                if call == 1 {
                  paused.notify_one();
                  release.notified().await;
                }
                if call < 4 {
                  Ok(Some(vec![0x5A_u8; CHUNK_BYTE]))
                } else {
                  Ok(None)
                }
              }
            },
          )
          .await
      })
    };

    timeout(Duration::from_secs(10), async {
      while emitted.get() < 2 {
        paused.notified().await;
      }
    })
    .await
    .map_err(|_| "slow stream did not pause between staged chunks")?;
    assert!(
      emitted.get() >= 2,
      "slow stream must be paused between staged chunks"
    );
    assert_eq!(stage_file_count(&dir.0), 1);

    let probe = Rc::clone(&store);
    timeout(Duration::from_secs(10), async move {
      let mut lat_ns = Vec::with_capacity(1100);
      for round in 0..1000_u32 {
        let key = ObjKey::parse(&format!("lr1_03/seed/{}", round % 4)).unwrap();
        let start_ns = now_ns();
        let got = probe.get(&key).await.unwrap();
        lat_ns.push(now_ns().saturating_sub(start_ns));
        assert_eq!(got.data, format!("seed-{}", round % 4).as_bytes());
      }
      for round in 0..100_u32 {
        let key = ObjKey::parse(&format!("lr1_03/small/{round}")).unwrap();
        let start_ns = now_ns();
        probe
          .put(&key, b"small-value", PutCond::if_absent())
          .await
          .unwrap();
        lat_ns.push(now_ns().saturating_sub(start_ns));
      }
      lat_ns.sort_unstable();
      let p99_idx = (lat_ns.len() * 99 / 100).min(lat_ns.len() - 1);
      let p99_ns = lat_ns[p99_idx];
      assert!(
        p99_ns < 10_000_000,
        "same-disk P99 latency {p99_ns} ns must stay under 10 ms while a stream chunk is paused"
      );
    })
    .await
    .map_err(|_| "paused stream chunk blocked same-disk reads or writes")?;

    release.notify_one();
    let slow_meta: ObjMeta = slow_task.await.unwrap()?;
    assert_eq!(slow_meta.size_byte, (4 * CHUNK_BYTE) as u64);
    assert_eq!(stage_file_count(&dir.0), 0);

    let paused_key = ObjKey::parse("lr1_03/paused")?;
    let got = read_all(&store, &paused_key).await?;
    assert_eq!(got, vec![0x5A_u8; 4 * CHUNK_BYTE]);
    Ok(())
  }))
}

#[test]
fn lr1_03_stage_quota_rejects_oversize_and_reopen_cleans_residue() -> TestResult {
  let dir = CleanDir(temp_root("quota-residue"));
  let seg_bytes = 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = disk_cfg(&dir.0);

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let oversize_key = ObjKey::parse("lr1_03/oversize")?;
    let mut emitted = 0_usize;
    let err = store
      .put_stream(
        StreamPutInit {
          chunk_byte: CHUNK_BYTE,
          ..StreamPutInit::new(
            oversize_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Raw),
          )
        },
        || {
          emitted += 1;
          let next = if emitted <= 5 {
            Some(vec![0x33_u8; CHUNK_BYTE])
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await
      .err()
      .ok_or("stream above the single-file stage quota must fail")?;
    assert!(matches!(err, ObjErr::PayloadTooLarge { .. }));
    assert_eq!(stage_file_count(&dir.0), 0);
    assert!(matches!(
      store.head(&oversize_key).await,
      Err(ObjErr::NotFound)
    ));

    let ok_key = ObjKey::parse("lr1_03/ok")?;
    store.put(&ok_key, b"ok", PutCond::if_absent()).await?;

    store.checkpoint_catalog().await?;
    drop(store);

    let stage_dir = dir.0.join(STREAM_STAGE_DIR);
    fs::create_dir_all(&stage_dir)?;
    fs::write(stage_dir.join("stale-leftover.part"), b"uncommitted")?;
    fs::write(stage_dir.join("unrelated.txt"), b"keep")?;
    assert_eq!(stage_file_count(&dir.0), 2);

    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert_eq!(stage_file_count(&dir.0), 1);
    assert!(
      stage_dir.join("unrelated.txt").exists(),
      "cleanup must only remove .part spill files"
    );
    fs::remove_file(stage_dir.join("unrelated.txt"))?;
    assert!(matches!(
      reopened.head(&oversize_key).await,
      Err(ObjErr::NotFound)
    ));
    assert_eq!(reopened.get(&ok_key).await?.data, b"ok");
    Ok(())
  }))
}

#[test]
fn lr1_03_cancelled_stream_drops_stage_without_visible_object() -> TestResult {
  let dir = CleanDir(temp_root("cancel-stage"));
  let seg_bytes = 2 * 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = disk_cfg(&dir.0);

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), mem.clone(), seg_bytes).await?;
    let key = ObjKey::parse("lr1_03/cancelled")?;
    let emitted = Rc::new(Cell::new(0_usize));
    let emitted_cb = Rc::clone(&emitted);
    let cancelled = timeout(Duration::from_millis(50), {
      store.put_stream(
        StreamPutInit {
          chunk_byte: CHUNK_BYTE,
          ..StreamPutInit::new(key.clone(), PutCond::if_absent().with_codec(CodecKind::Raw))
        },
        || {
          let call = emitted_cb.get();
          emitted_cb.set(call + 1);
          async move {
            if call < 2 {
              Ok(Some(vec![0x77_u8; CHUNK_BYTE]))
            } else {
              sleep(Duration::from_secs(60)).await;
              Ok(None)
            }
          }
        },
      )
    })
    .await;
    assert!(
      cancelled.is_err(),
      "cancelled stream must be aborted by timeout"
    );
    assert_eq!(stage_file_count(&dir.0), 0);
    assert!(matches!(store.head(&key).await, Err(ObjErr::NotFound)));

    drop(store);
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?;
    assert_eq!(stage_file_count(&dir.0), 0);
    assert!(matches!(reopened.head(&key).await, Err(ObjErr::NotFound)));
    Ok(())
  }))
}

#[test]
fn lr1_03_stage_total_quota_caps_concurrent_spills() -> TestResult {
  let dir = CleanDir(temp_root("total-quota"));
  let seg_bytes = 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 12 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = disk_cfg(&dir.0);

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?);
    let staged = Rc::new(Cell::new(0_usize));
    let all_staged = Rc::new(Notify::new());
    let releases: Vec<Rc<Notify>> = (0..8).map(|_| Rc::new(Notify::new())).collect();
    let mut tasks = Vec::new();
    for (slot, release) in releases.iter().enumerate() {
      let store = Rc::clone(&store);
      let staged = Rc::clone(&staged);
      let all_staged = Rc::clone(&all_staged);
      let release = Rc::clone(release);
      tasks.push(spawn_local(async move {
        let key = ObjKey::parse(&format!("lr1_03/quota/{slot}")).unwrap();
        let emitted = Cell::new(0_usize);
        store
          .put_stream(
            StreamPutInit {
              chunk_byte: CHUNK_BYTE,
              ..StreamPutInit::new(key, PutCond::if_absent().with_codec(CodecKind::Raw))
            },
            || {
              let call = emitted.get();
              emitted.set(call + 1);
              let staged = Rc::clone(&staged);
              let all_staged = Rc::clone(&all_staged);
              let release = Rc::clone(&release);
              async move {
                match call {
                  0..=2 => Ok(Some(vec![0x3C_u8; CHUNK_BYTE])),
                  3 => {
                    let done = staged.get() + 1;
                    staged.set(done);
                    if done >= 8 {
                      all_staged.notify_one();
                    }
                    release.notified().await;
                    Ok(None)
                  }
                  _ => Ok(None),
                }
              }
            },
          )
          .await
      }));
    }

    timeout(Duration::from_secs(10), async {
      while staged.get() < 8 {
        all_staged.notified().await;
      }
    })
    .await
    .map_err(|_| "eight uploads did not pause after staging")?;
    assert_eq!(
      staged.get(),
      8,
      "all eight uploads must pause after staging"
    );
    assert_eq!(stage_file_count(&dir.0), 8);

    let over_key = ObjKey::parse("lr1_03/quota/over")?;
    let mut emitted = 0_usize;
    let err = store
      .put_stream(
        StreamPutInit {
          chunk_byte: CHUNK_BYTE,
          ..StreamPutInit::new(
            over_key.clone(),
            PutCond::if_absent().with_codec(CodecKind::Raw),
          )
        },
        || {
          emitted += 1;
          let next = if emitted <= 2 {
            Some(vec![0x3C_u8; CHUNK_BYTE])
          } else {
            None
          };
          async move { Ok(next) }
        },
      )
      .await
      .err()
      .ok_or("upload above the disk-wide stage total quota must fail")?;
    assert!(matches!(err, ObjErr::PayloadTooLarge { .. }));
    assert_eq!(stage_file_count(&dir.0), 8);
    assert!(matches!(store.head(&over_key).await, Err(ObjErr::NotFound)));

    for release in &releases {
      release.notify_one();
    }
    for task in tasks {
      let meta = task.await.unwrap()?;
      assert_eq!(meta.size_byte, (3 * CHUNK_BYTE) as u64);
    }
    assert_eq!(stage_file_count(&dir.0), 0);
    Ok(())
  }))
}

#[test]
fn lr1_03_eight_concurrent_streams_beat_single_by_four_times() -> TestResult {
  let dir = CleanDir(temp_root("concurrent-throughput"));
  let seg_bytes = 4 * 1024 * 1024_u64;
  let total_bytes = SUPERBLOCK_GUARD_SIZE as u64 + 12 * seg_bytes;
  let mem = MemVolStore::new(total_bytes, 4096)?;
  let cfg = disk_cfg(&dir.0);
  let chunk_cnt = 4_usize;
  // In-memory volume has no device bandwidth cap, so the per-chunk sleep models a
  // network-bound stream client: serialized lock-held pulls would need ~8x longer.
  let delay = Duration::from_millis(20);

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = Rc::new(DiskObjStore::open_with_vol_and_seg(cfg, mem, seg_bytes).await?);
    let single_start = now_ns();
    stream_fixture(Rc::clone(&store), "lr1_03/tp/single".into(), chunk_cnt, delay).await?;
    let single_elapsed = now_ns().saturating_sub(single_start).max(1);

    let many_start = now_ns();
    let mut tasks = Vec::new();
    for slot in 0..8_u32 {
      let store = Rc::clone(&store);
      tasks.push(spawn_local(async move {
        stream_fixture(store, format!("lr1_03/tp/many-{slot}"), chunk_cnt, delay).await
      }));
    }
    for task in tasks {
      task.await.unwrap()?;
    }
    let many_elapsed = now_ns().saturating_sub(many_start).max(1);

    let object_bytes = (chunk_cnt * CHUNK_BYTE) as f64;
    let single_tp = object_bytes / single_elapsed as f64;
    let many_tp = object_bytes * 8.0 / many_elapsed as f64;
    assert!(
      many_tp >= single_tp * 4.0,
      "8-way throughput {many_tp:.3e} B/s must reach 4x single-stream {single_tp:.3e} B/s (single {single_elapsed} ns, many {many_elapsed} ns)"
    );
    Ok(())
  }))
}

#[test]
fn lr1_03_shared_open_preserves_active_stage_files() -> TestResult {
  let dir = CleanDir(temp_root("shared-stage"));
  fs::create_dir_all(&dir.0)?;
  let stage_dir = dir.0.join(STREAM_STAGE_DIR);

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let first = DiskObjStore::open(disk_cfg(&dir.0)).await?;
    assert!(!first.is_catalog_shared());
    let key = ObjKey::parse("lr1_03/shared")?;
    first.put(&key, b"seed", PutCond::if_absent()).await?;
    let _ = first.checkpoint_catalog().await?;

    fs::create_dir_all(&stage_dir)?;
    fs::write(stage_dir.join("active-upload.part"), b"in-flight")?;

    let second = DiskObjStore::open(disk_cfg(&dir.0)).await?;
    assert!(first.is_catalog_shared());
    assert!(second.is_catalog_shared());
    assert!(
      stage_dir.join("active-upload.part").exists(),
      "shared mount must keep in-flight .part spills"
    );
    assert_eq!(second.get(&key).await?.data, b"seed");
    drop(second);
    drop(first);

    let solo = DiskObjStore::open(disk_cfg(&dir.0)).await?;
    assert!(!solo.is_catalog_shared());
    assert!(
      !stage_dir.join("active-upload.part").exists(),
      "solo mount must clean stale .part spills"
    );
    assert_eq!(solo.get(&key).await?.data, b"seed");
    Ok(())
  }))
}
