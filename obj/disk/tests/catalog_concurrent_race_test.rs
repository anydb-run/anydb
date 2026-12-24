//! Regression tests for per-core concurrent catalog sync, WAL append serialization,
//! and cancellation safety in `DiskObjStore`.

use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  collections::BTreeMap,
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{
  CatalogGate, CatalogGateAcquire, CatalogGateGuard, DiskCfg, DiskObjStore, SyncPolicy,
};
use anydb_spi_obj::{
  ChecksumAlg, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::{Runtime, select, spawn_local, yield_now};

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  env::temp_dir().join(format!(
    "anydb-obj-disk-race-{tag}-{}-{nanos}",
    process::id()
  ))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[test]
fn same_core_concurrent_writes_fences_deletes_and_reads_never_corrupt_wal() {
  let dir = CleanDir(temp_root("concurrent-rw"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let store_w = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());
    let store_r = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());

    // Seed initial keys so readers always hit live objects immediately.
    for i in 0..16_u32 {
      let k = ObjKey::parse(&format!("race/seed/{i:02}")).unwrap();
      let val = format!("seed-value-{i:02}").into_bytes();
      store_w.put(&k, &val, PutCond::if_absent()).await.unwrap();
    }

    let mut handles = Vec::new();

    // Writer task 1: overwrite + if_absent + delete across shared keys.
    {
      let s = Rc::clone(&store_w);
      handles.push(spawn_local(async move {
        for round in 0..120_u32 {
          let slot = round % 16;
          let k_over = ObjKey::parse(&format!("race/hot/{slot:02}")).unwrap();
          let payload = format!("hot-v{round:04}-payload-{}", "x".repeat(32)).into_bytes();
          let meta = s.put(&k_over, &payload, PutCond::overwrite()).await.unwrap();
          let got = s.get(&k_over).await.unwrap();
          assert!(got.meta.version >= meta.version);

          let k_once = ObjKey::parse(&format!("race/once/{round:04}")).unwrap();
          let once_payload = format!("once-{round:04}").into_bytes();
          let m_once = s.put(&k_once, &once_payload, PutCond::if_absent()).await.unwrap();
          assert!(matches!(
            s.put(&k_once, b"dup", PutCond::if_absent()).await,
            Err(ObjErr::AlreadyExists)
          ));
          let got_once = s.get(&k_once).await.unwrap();
          assert_eq!(got_once.meta, m_once);
          assert_eq!(got_once.data, once_payload);

          if round % 5 == 0 {
            let k_del = ObjKey::parse(&format!("race/temp/{slot:02}")).unwrap();
            let _ = s.put(&k_del, b"ephemeral", PutCond::overwrite()).await.unwrap();
            let _ = s.delete(&k_del).await.unwrap();
          }
          if round % 40 == 39 {
            let _ = s.checkpoint_catalog().await.unwrap();
          }
        }
      }));
    }

    // Writer task 2: fence_epoch + fenced puts + deletes on same store instance.
    {
      let s = Rc::clone(&store_w);
      handles.push(spawn_local(async move {
        let mut cur_epoch = 1_u64;
        for step in 0..80_u32 {
          if step % 4 == 0 {
            cur_epoch += 1;
            let got = s.fence_epoch("race-scope", Epoch(cur_epoch)).await.unwrap();
            assert_eq!(got, Epoch(cur_epoch));
          }
          let k = ObjKey::parse(&format!("race/fenced/{:02}", step % 8)).unwrap();
          let val = format!("fenced-{cur_epoch}-{step}").into_bytes();
          s.put(&k, &val, PutCond::fence("race-scope", Epoch(cur_epoch)))
            .await
            .unwrap();
          if step % 10 == 9 {
            let _ = s.delete(&k).await.unwrap();
          }
          if step % 35 == 34 {
            let _ = s.seal_active_segment().await.unwrap();
          }
        }
      }));
    }

    // Concurrent reader tasks on BOTH the same instance (`store_w`) and sibling handle (`store_r`).
    for (idx, s) in [Rc::clone(&store_w), Rc::clone(&store_r)].into_iter().enumerate() {
      handles.push(spawn_local(async move {
        for iter in 0..160_u32 {
          let seed_k = ObjKey::parse(&format!("race/seed/{:02}", iter % 16)).unwrap();
          let seed = s.get(&seed_k).await.unwrap();
          assert_eq!(seed.data, format!("seed-value-{:02}", iter % 16).into_bytes());

          let hot_k = ObjKey::parse(&format!("race/hot/{:02}", (iter + idx as u32) % 16)).unwrap();
          match s.head(&hot_k).await {
            Ok(meta) => {
              let data = s.get(&hot_k).await.unwrap();
              assert!(data.meta.version >= meta.version);
              let slice = s
                .range_read(&hot_k, RangeSpec { off: 0, len: 4 })
                .await
                .unwrap();
              assert_eq!(&slice, b"hot-");
            }
            Err(ObjErr::NotFound) => {}
            Err(err) => panic!("unexpected head error: {err:?}"),
          }

          let page = s
            .list_page(&ListPageReq {
              prefix: "race/".into(),
              start_after: None,
              limit: 32,
            })
            .await
            .unwrap();
          assert!(!page.item_li.is_empty());
          if iter % 7 == 0 {
            yield_now().await;
          }
        }
      }));
    }

    // Extra task performing concurrent list_page + get + range_read with mid-flight cancellations.
    {
      let s = Rc::clone(&store_w);
      handles.push(spawn_local(async move {
        for iter in 0..100_u32 {
          let k = ObjKey::parse(&format!("race/seed/{:02}", iter % 16)).unwrap();
          let _ = select(s.get(&k), yield_now()).await;
          let _ = select(
            s.list_page(&ListPageReq {
              prefix: "race/".into(),
              start_after: None,
              limit: 16,
            }),
            yield_now(),
          )
          .await;
        }
      }));
    }

    for h in handles {
      h.await.unwrap();
    }

    // Deterministic read-after-write verification and reopen WAL replay verification.
    let mut expected: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for i in 0..120_u32 {
      let k_str = format!("race/final/{i:03}");
      let k = ObjKey::parse(&k_str).unwrap();
      let v = format!("final-payload-{i:03}").into_bytes();
      store_w.put(&k, &v, PutCond::if_absent()).await.unwrap();
      expected.insert(k_str, v);
    }
    for (k_str, v) in &expected {
      let k = ObjKey::parse(k_str).unwrap();
      assert_eq!(store_w.get(&k).await.unwrap().data, *v);
      assert_eq!(store_r.get(&k).await.unwrap().data, *v);
    }
    drop(store_w);
    drop(store_r);

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    for (k_str, v) in &expected {
      let k = ObjKey::parse(k_str).unwrap();
      assert_eq!(reopened.get(&k).await.unwrap().data, *v);
    }
    let once_page = reopened
      .list_page(&ListPageReq {
        prefix: "race/once/".into(),
        start_after: None,
        limit: 200,
      })
      .await
      .unwrap();
    assert_eq!(once_page.item_li.len(), 120);
  });
}

#[test]
fn cancelling_mid_flight_read_futures_preserves_catalog_state_and_gate_progress() {
  let dir = CleanDir(temp_root("cancel-read"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::SyncData,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let s1 = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());
    let s2 = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());

    for i in 0..10_u32 {
      let k = ObjKey::parse(&format!("cancel/k{i:02}")).unwrap();
      s1.put(&k, format!("init-{i:02}").as_bytes(), PutCond::if_absent())
        .await
        .unwrap();
    }

    // Force `s2` to load WAL frames, then cancel multiple read futures mid-poll before completion.
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    for round in 0..40_u32 {
      let k_new = ObjKey::parse(&format!("cancel/round/{round:03}")).unwrap();
      let val_new = format!("round-val-{round:03}").into_bytes();
      s1.put(&k_new, &val_new, PutCond::if_absent()).await.unwrap();

      // Poll `s2.get(&k_new)` and `s2.list_page(...)` once (entering reload_catalog_state_only) and drop!
      {
        let mut get_fut = pin!(s2.get(&k_new));
        if let Poll::Ready(res) = get_fut.as_mut().poll(&mut cx) {
          assert_eq!(res.unwrap().data, val_new);
        }
      }
      {
        let req = ListPageReq {
          prefix: "cancel/".into(),
          start_after: None,
          limit: 64,
        };
        let mut list_fut = pin!(s2.list_page(&req));
        if let Poll::Ready(res) = list_fut.as_mut().poll(&mut cx) {
          assert!(!res.unwrap().item_li.is_empty());
        }
      }

      // Immediately write on `s2` too; must never overwrite earlier WAL frames with offset 0.
      let k_s2 = ObjKey::parse(&format!("cancel/s2/{round:03}")).unwrap();
      let val_s2 = format!("s2-val-{round:03}").into_bytes();
      s2.put(&k_s2, &val_s2, PutCond::if_absent()).await.unwrap();

      assert_eq!(s1.get(&k_s2).await.unwrap().data, val_s2);
      assert_eq!(s2.get(&k_new).await.unwrap().data, val_new);
    }

    // Also test cancelling a queued waiter while another task holds the gate via concurrent spawns.
    let mut tasks = Vec::new();
    for i in 0..12_u32 {
      let s = Rc::clone(&s2);
      tasks.push(spawn_local(async move {
        let k = ObjKey::parse(&format!("cancel/concurrent/{i:02}")).unwrap();
        if i % 3 == 0 {
          let _ = select(s.get(&k), yield_now()).await;
        } else {
          s.put(&k, format!("c-{i:02}").as_bytes(), PutCond::overwrite())
            .await
            .unwrap();
          assert_eq!(s.get(&k).await.unwrap().data, format!("c-{i:02}").as_bytes());
        }
      }));
    }
    for t in tasks {
      t.await.unwrap();
    }

    drop(s1);
    drop(s2);
    let reopened = DiskObjStore::open(cfg).await.unwrap();
    for round in 0..40_u32 {
      let k_new = ObjKey::parse(&format!("cancel/round/{round:03}")).unwrap();
      let k_s2 = ObjKey::parse(&format!("cancel/s2/{round:03}")).unwrap();
      assert_eq!(
        reopened.get(&k_new).await.unwrap().data,
        format!("round-val-{round:03}").into_bytes()
      );
      assert_eq!(
        reopened.get(&k_s2).await.unwrap().data,
        format!("s2-val-{round:03}").into_bytes()
      );
    }
  });
}

#[test]
fn step_poll_cancel_get_head_range_list_during_dense_mut_and_checkpoint_reopen_clean() {
  let dir = CleanDir(temp_root("step-cancel"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let s1 = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());
    let s2 = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());

    for i in 0..24_u32 {
      let k = ObjKey::parse(&format!("step/seed/{i:02}")).unwrap();
      let v = format!("seed-{i:02}-{}", "a".repeat(96)).into_bytes();
      s1.put(&k, &v, PutCond::if_absent()).await.unwrap();
    }

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Cancel reads after 1..=4 polls across get, range_read, head, and list_page while
    // same-core tasks concurrently mutate, fence, delete, seal, and checkpoint.
    let mut expected: BTreeMap<String, Option<Vec<u8>>> = BTreeMap::new();
    for i in 0..24_u32 {
      expected.insert(
        format!("step/seed/{i:02}"),
        Some(format!("seed-{i:02}-{}", "a".repeat(96)).into_bytes()),
      );
    }

    let s1_mut = Rc::clone(&s1);
    let mut_task = spawn_local(async move {
      let mut out = BTreeMap::new();
      let mut epoch = 1_u64;
      for step in 0..90_u32 {
        let k_str = format!("step/live/{:02}", step % 12);
        let k = ObjKey::parse(&k_str).unwrap();
        if step % 6 == 0 {
          epoch += 1;
          s1_mut.fence_epoch("step-fence", Epoch(epoch)).await.unwrap();
        }
        if step % 5 == 4 {
          let _ = s1_mut.delete(&k).await.unwrap();
          out.insert(k_str, None);
        } else {
          let val = format!("step-v{step:03}-epoch-{epoch}-{}", "z".repeat(48)).into_bytes();
          s1_mut
            .put(&k, &val, PutCond::fence("step-fence", Epoch(epoch)))
            .await
            .unwrap();
          out.insert(k_str, Some(val));
        }
        if step % 15 == 14 {
          let _ = s1_mut.checkpoint_catalog().await.unwrap();
        }
        if step == 25 || step == 55 {
          let _ = s1_mut.seal_active_segment().await.unwrap();
        }
        if step % 2 == 0 {
          yield_now().await;
        }
      }
      out
    });

    for round in 0..90_u32 {
      let target = ObjKey::parse(&format!("step/seed/{:02}", round % 24)).unwrap();
      let drop_polls = (round % 4) + 1;

      {
        let mut fut = pin!(s2.get(&target));
        for _ in 0..drop_polls {
          if fut.as_mut().poll(&mut cx).is_ready() {
            break;
          }
        }
      }
      {
        let mut fut = pin!(s2.range_read(&target, RangeSpec { off: 2, len: 16 }));
        for _ in 0..drop_polls {
          if fut.as_mut().poll(&mut cx).is_ready() {
            break;
          }
        }
      }
      {
        let mut fut = pin!(s2.head(&target));
        for _ in 0..drop_polls {
          if fut.as_mut().poll(&mut cx).is_ready() {
            break;
          }
        }
      }
      {
        let req = ListPageReq {
          prefix: "step/".into(),
          start_after: None,
          limit: 16,
        };
        let mut fut = pin!(s2.list_page(&req));
        for _ in 0..drop_polls {
          if fut.as_mut().poll(&mut cx).is_ready() {
            break;
          }
        }
      }
      // Also exercise same-handle cancellation on s1 alongside mut_task.
      {
        let mut fut = pin!(s1.get(&target));
        let _ = fut.as_mut().poll(&mut cx);
      }
      yield_now().await;
    }

    let mut_out = mut_task.await.unwrap();
    for (k, v) in mut_out {
      expected.insert(k, v);
    }

    // Test single-handle same-core checkpoint+put interleaved with concurrent reads & cancellations.
    for r in 0..30_u32 {
      let k_a = ObjKey::parse(&format!("step/chk/{r:02}-a")).unwrap();
      let k_b = ObjKey::parse(&format!("step/chk/{r:02}-b")).unwrap();
      let va = format!("chk-a-{r:02}-{}", "m".repeat(120)).into_bytes();
      let vb = format!("chk-b-{r:02}-{}", "n".repeat(240)).into_bytes();
      s1.put(&k_a, &va, PutCond::overwrite()).await.unwrap();

      let s1_r = Rc::clone(&s1);
      let k_probe = ObjKey::parse("step/seed/00").unwrap();
      let reader_h = spawn_local(async move {
        s1_r.get(&k_probe).await
      });
      s1.checkpoint_catalog().await.unwrap();
      s1.put(&k_b, &vb, PutCond::overwrite()).await.unwrap();
      let read_res = reader_h.await.unwrap();
      read_res.expect("same-handle reader across checkpoint+truncate+put must succeed");

      expected.insert(format!("step/chk/{r:02}-a"), Some(va));
      expected.insert(format!("step/chk/{r:02}-b"), Some(vb));
    }

    drop(s1);
    drop(s2);

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    for (k_str, val_opt) in &expected {
      let k = ObjKey::parse(k_str).unwrap();
      match val_opt {
        Some(v) => assert_eq!(reopened.get(&k).await.unwrap().data, *v, "key {k_str} mismatch"),
        None => assert!(matches!(reopened.get(&k).await, Err(ObjErr::NotFound)), "deleted key {k_str} resurrected"),
      }
    }
  });
}

#[test]
fn fifo_order_and_cancelled_front_waiter_wakes_next() {
  let gate = CatalogGate::default();
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  let mut f1: CatalogGateAcquire<'_> = gate.acquire();
  let g1: CatalogGateGuard<'_> = match Pin::new(&mut f1).poll(&mut cx) {
    Poll::Ready(g) => g,
    Poll::Pending => panic!("f1 must acquire immediately"),
  };

  let mut f3 = pin!(gate.acquire());
  let mut f4 = pin!(gate.acquire());
  {
    let mut f2 = pin!(gate.acquire());
    assert!(f2.as_mut().poll(&mut cx).is_pending());
    assert!(f3.as_mut().poll(&mut cx).is_pending());

    // Release g1 so f2 is at front while unlocked, then drop f2 before polling f2.
    drop(g1);

    // A newcomer must not barge ahead of queued waiters even when unlocked.
    assert!(f4.as_mut().poll(&mut cx).is_pending());
  }

  // f2 exited scope (cancelled); f3 must now be at front and acquire immediately.
  let g3 = match f3.as_mut().poll(&mut cx) {
    Poll::Ready(g) => g,
    Poll::Pending => panic!("f3 must acquire after f2 cancellation"),
  };
  assert!(f4.as_mut().poll(&mut cx).is_pending());
  drop(g3);

  let _g4 = match f4.as_mut().poll(&mut cx) {
    Poll::Ready(g) => g,
    Poll::Pending => panic!("f4 must acquire after g3 release"),
  };
}

#[test]
fn cross_handle_checkpoint_truncate_never_corrupts_concurrent_readers() {
  let dir = CleanDir(temp_root("cross-checkpoint"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 64,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let s1 = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());
    let s2 = Rc::new(DiskObjStore::open(cfg.clone()).await.unwrap());

    for i in 0..16_u32 {
      let k = ObjKey::parse(&format!("xchk/seed/{i:02}")).unwrap();
      let v = format!("seed-data-{i:02}-{}", "s".repeat(48)).into_bytes();
      s1.put(&k, &v, PutCond::if_absent()).await.unwrap();
    }
    s1.checkpoint_catalog().await.unwrap();

    let s1_w = Rc::clone(&s1);
    let writer = spawn_local(async move {
      let mut expected: BTreeMap<String, Option<Vec<u8>>> = BTreeMap::new();
      for round in 0..160_u32 {
        let slot = round % 16;
        let k_mut = format!("xchk/mut/{slot:02}");
        let k_obj = ObjKey::parse(&k_mut).unwrap();
        let val = format!("mut-r{round:03}-{}", "w".repeat(40)).into_bytes();
        s1_w.put(&k_obj, &val, PutCond::overwrite()).await.unwrap();
        expected.insert(k_mut, Some(val));

        let k_ephem_str = format!("xchk/ephem/{round:03}");
        let k_ephem = ObjKey::parse(&k_ephem_str).unwrap();
        s1_w
          .put(&k_ephem, b"ephemeral-payload", PutCond::if_absent())
          .await
          .unwrap();
        if round % 2 == 0 {
          assert!(s1_w.delete(&k_ephem).await.unwrap());
          expected.insert(k_ephem_str, None);
        } else {
          expected.insert(k_ephem_str, Some(b"ephemeral-payload".to_vec()));
        }

        if round % 4 == 3 {
          let _ = s1_w.checkpoint_catalog().await.unwrap();
        }
        yield_now().await;
      }
      expected
    });

    let mut readers = Vec::new();
    for reader_id in 0..2_u32 {
      let s2_r = Rc::clone(&s2);
      readers.push(spawn_local(async move {
        for iter in 0..320_u32 {
          let seed_k = ObjKey::parse(&format!("xchk/seed/{:02}", iter % 16)).unwrap();
          let seed = s2_r.get(&seed_k).await.unwrap();
          assert_eq!(
            seed.data,
            format!("seed-data-{:02}-{}", iter % 16, "s".repeat(48)).into_bytes()
          );

          let mut_k = ObjKey::parse(&format!("xchk/mut/{:02}", (iter + reader_id) % 16)).unwrap();
          match s2_r.get(&mut_k).await {
            Ok(obj) => assert!(obj.data.starts_with(b"mut-r")),
            Err(ObjErr::NotFound) => {}
            Err(err) => panic!("cross-handle get failed under checkpoint: {err:?}"),
          }

          let page = s2_r
            .list_page(&ListPageReq {
              prefix: "xchk/".into(),
              start_after: None,
              limit: 32,
            })
            .await
            .unwrap();
          assert!(!page.item_li.is_empty());

          if iter % 5 == 0 {
            let _ = select(s2_r.get(&seed_k), yield_now()).await;
          }
          yield_now().await;
        }
      }));
    }

    let expected = writer.await.unwrap();
    for r in readers {
      r.await.unwrap();
    }

    for (k_str, val_opt) in &expected {
      let k = ObjKey::parse(k_str).unwrap();
      match val_opt {
        Some(v) => assert_eq!(s2.get(&k).await.unwrap().data, *v),
        None => assert!(matches!(s2.get(&k).await, Err(ObjErr::NotFound))),
      }
    }
    drop(s1);
    drop(s2);

    let reopened = DiskObjStore::open(cfg).await.unwrap();
    for (k_str, val_opt) in &expected {
      let k = ObjKey::parse(k_str).unwrap();
      match val_opt {
        Some(v) => assert_eq!(reopened.get(&k).await.unwrap().data, *v),
        None => assert!(matches!(reopened.get(&k).await, Err(ObjErr::NotFound))),
      }
    }
  });
}
