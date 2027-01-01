//! Regression tests for wave3 worker host fastpaths, bounded MetaCache, 60s reclaim,
//! and Valkey binding table inline/indexed lookup.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{MAX_SMALL_OBJ_BYTE, PutCond};
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  ObjGetExRes, ObjGetOpt, ObjHost, ObjHttpMeta, ObjListExOpt, ObjListOpt, ObjOnlyIf, ObjPutExOpt,
  ValkeyBindingSpec, WorkerErr,
};
use anydb_worker_host::{ObjHostAdapter, ValkeyBindingTable};
use hio_exec::{CoreContext, RECLAIM_INTERVAL_NS};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

const META_CACHE_MAX_ENTRIES: usize = 8192;
const META_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;

fn block_on_sync<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[hio::test]
async fn meta_cache_enforces_entry_and_byte_caps_and_skips_oversized_entry() -> TestResult {
  let adapter = ObjHostAdapter::scoped(MemObjStore::new(), "tenant/11", false)?;

  // 200 objects x ~32 KiB custom metadata exceeds 4 MiB cache byte cap.
  let big_val: Box<str> = Box::from("v".repeat(32 * 1024));
  for idx in 0..200_usize {
    let key = format!("cap/{idx:04}.txt");
    let opt = ObjPutExOpt {
      cond: PutCond::overwrite(),
      http_meta: ObjHttpMeta::default(),
      custom_meta: vec![(Box::from("payload"), big_val.clone())],
      only_if: None,
    };
    let saved = adapter.put_ex(&key, b"x", opt).await?;
    if saved.is_none() {
      return Err("put_ex must return metadata".into());
    }
  }
  let (cnt, bytes) = adapter.meta_cache_stats();
  assert!(cnt > 0 && cnt < 200, "byte cap must evict excess entries");
  assert!(
    bytes <= META_CACHE_MAX_BYTES,
    "tracked cache bytes {bytes} exceeded hard cap {META_CACHE_MAX_BYTES}"
  );

  adapter.clear_meta_cache();
  assert_eq!(adapter.meta_cache_stats(), (0, 0));

  // Single sidecar > 64 KiB (yet < 4 MiB object limit) bypasses cache without error.
  let huge_val: Box<str> = Box::from("h".repeat(72 * 1024));
  let huge_opt = ObjPutExOpt {
    cond: PutCond::overwrite(),
    http_meta: ObjHttpMeta::default(),
    custom_meta: vec![(Box::from("huge"), huge_val.clone())],
    only_if: None,
  };
  let saved_huge = adapter.put_ex("cap/huge.txt", b"y", huge_opt).await?;
  if saved_huge.is_none() {
    return Err("huge sidecar put_ex must succeed".into());
  }
  let loaded_huge = adapter
    .head_ex("cap/huge.txt")
    .await?
    .ok_or("huge object missing")?;
  assert_eq!(loaded_huge.custom_meta.len(), 1);
  assert_eq!(loaded_huge.custom_meta[0].1, huge_val);
  assert_eq!(adapter.meta_cache_stats(), (0, 0));

  // Entry count hard cap <= 8192 across 8300 small objects.
  for idx in 0..8300_usize {
    let key = format!("many/{idx:05}");
    let _ = adapter.put_ex(&key, b"1", ObjPutExOpt::default()).await?;
  }
  let (many_cnt, many_bytes) = adapter.meta_cache_stats();
  assert!(
    many_cnt <= META_CACHE_MAX_ENTRIES,
    "entry count {many_cnt} exceeded cap {META_CACHE_MAX_ENTRIES}"
  );
  assert!(many_bytes <= META_CACHE_MAX_BYTES);
  Ok(())
}

#[hio::test]
async fn meta_cache_delete_reinsert_preserves_live_entry_and_reclaims_empty() -> TestResult {
  let adapter = ObjHostAdapter::new(MemObjStore::new());

  // Repeatedly delete & reinsert `hot` then insert 100 distinct keys: stale queue entries
  // from earlier generations must never evict the latest live `hot` entry.
  for round in 0..100_usize {
    let _ = adapter
      .put_ex(
        "hot.txt",
        b"v",
        ObjPutExOpt {
          cond: PutCond::overwrite(),
          http_meta: ObjHttpMeta {
            content_type: Some(Box::from(format!("text/plain; r={round}"))),
            ..ObjHttpMeta::default()
          },
          custom_meta: Vec::new(),
          only_if: None,
        },
      )
      .await?;
    let _ = adapter.head_ex("hot.txt").await?;
    if round < 99 {
      let deleted = adapter.delete_batch(&["hot.txt"]).await?;
      assert_eq!(deleted, 1);
    }
  }
  for idx in 0..100_usize {
    let key = format!("fill/{idx:03}");
    let _ = adapter.put_ex(&key, b"f", ObjPutExOpt::default()).await?;
  }
  let hot_head = adapter.head_ex("hot.txt").await?.ok_or("hot missing")?;
  assert_eq!(
    hot_head.http_meta.content_type.as_deref(),
    Some("text/plain; r=99")
  );
  assert!(adapter.meta_cache_stats().0 >= 101);

  adapter.clear_meta_cache();
  assert_eq!(adapter.meta_cache_stats(), (0, 0));
  Ok(())
}

#[test]
fn meta_cache_reclaim_hook_trims_and_drains_after_60s_idle() -> TestResult {
  let ctx = CoreContext::with_now_ns(RECLAIM_INTERVAL_NS);
  let _guard = ctx.enter();

  let adapter = ObjHostAdapter::new(MemObjStore::new());
  block_on_sync(async {
    for idx in 0..320_usize {
      let key = format!("idle/{idx:04}");
      let _ = adapter.put_ex(&key, b"x", ObjPutExOpt::default()).await?;
      let _ = adapter.head_ex(&key).await?;
    }
    Ok::<(), Box<dyn StdError>>(())
  })?;
  assert_eq!(adapter.meta_cache_stats().0, 320);

  // Short 1s tick retains active cache entries.
  ctx.advance_time(2 * RECLAIM_INTERVAL_NS);
  assert_eq!(adapter.meta_cache_stats().0, 320);

  // Soft idle at >=15s trims down to <= 256 entries.
  ctx.advance_time(17 * RECLAIM_INTERVAL_NS);
  let (trimmed_cnt, _) = adapter.meta_cache_stats();
  assert!(
    trimmed_cnt <= 256,
    "expected soft trim <= 256, got {trimmed_cnt}"
  );

  // Full drain at >=60s idle clears and releases cache memory.
  ctx.advance_time(62 * RECLAIM_INTERVAL_NS);
  assert_eq!(adapter.meta_cache_stats(), (0, 0));
  Ok(())
}

#[hio::test]
async fn unscoped_fastpath_ops_preserve_r2_parity_and_pagination() -> TestResult {
  let adapter = ObjHostAdapter::new(MemObjStore::new());

  // Oversized metadata > MAX_SMALL_OBJ_BYTE must reject before mutating main object.
  let too_big = ObjPutExOpt {
    cond: PutCond::overwrite(),
    http_meta: ObjHttpMeta::default(),
    custom_meta: vec![(
      Box::from("oversize"),
      Box::from("z".repeat(MAX_SMALL_OBJ_BYTE + 64)),
    )],
    only_if: None,
  };
  let err = adapter
    .put_ex("reject.txt", b"payload", too_big)
    .await
    .err()
    .ok_or("oversized metadata must fail")?;
  assert!(matches!(err, WorkerErr::Obj(_)));
  assert!(adapter.head("reject.txt").await?.is_none());

  // Put objects with & without metadata and paginate with delimiter + cursor.
  for key in ["dir/a.txt", "dir/b.txt", "dir/sub1/x.txt", "dir/sub2/y.txt"] {
    let _ = adapter
      .put_ex(
        key,
        b"body-bytes",
        ObjPutExOpt {
          cond: PutCond::if_absent(),
          http_meta: ObjHttpMeta {
            content_type: Some(Box::from("text/plain")),
            ..ObjHttpMeta::default()
          },
          custom_meta: vec![(Box::from("k"), Box::from(key))],
          only_if: None,
        },
      )
      .await?;
  }

  let get_fail = adapter
    .get_ex(
      "dir/a.txt",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          uploaded_after_ms: Some(u64::MAX),
          ..ObjOnlyIf::default()
        }),
      },
    )
    .await?;
  assert!(matches!(get_fail, ObjGetExRes::PreconditionFailed(_)));

  let get_ok = adapter
    .get_ex(
      "dir/a.txt",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          uploaded_after_ms: Some(1),
          ..ObjOnlyIf::default()
        }),
      },
    )
    .await?;
  assert!(matches!(get_ok, ObjGetExRes::Inline { data, .. } if data == b"body-bytes"));

  let mut collected_keys = Vec::new();
  let mut collected_prefixes = Vec::new();
  let mut cursor = None;
  loop {
    let page = adapter
      .list_ex(ObjListExOpt {
        base: ObjListOpt {
          prefix: Some(Box::from("dir/")),
          limit: 2,
          cursor,
          delimiter: Some(Box::from("/")),
        },
        include_http_meta: true,
        include_custom_meta: true,
      })
      .await?;
    for obj in page.object_li {
      assert_eq!(obj.http_meta.content_type.as_deref(), Some("text/plain"));
      collected_keys.push(obj.meta.key.as_str().to_owned());
    }
    for pref in page.delimited_prefix_li {
      collected_prefixes.push(pref.into_string());
    }
    if !page.truncated {
      break;
    }
    cursor = page.cursor;
  }
  assert_eq!(collected_keys, vec!["dir/a.txt", "dir/b.txt"]);
  assert_eq!(collected_prefixes, vec!["dir/sub1/", "dir/sub2/"]);
  Ok(())
}

#[test]
fn valkey_binding_table_inline_and_indexed_paths_validate_and_resolve() -> TestResult {
  let t7 = TenantId::new(7).ok_or("non-zero tenant")?;
  let t8 = TenantId::new(8).ok_or("non-zero tenant")?;

  let empty = ValkeyBindingTable::build(t7, &[])?;
  assert!(empty.is_empty());
  assert_eq!(empty.len(), 0);
  assert!(matches!(empty.resolve("VK"), Err(WorkerErr::Db(_))));

  let mk_spec = |name: &str, db: u64, tid: TenantId| ValkeyBindingSpec {
    binding: Box::from(name),
    tenant_id: tid,
    db,
    prefix: Box::from("app:"),
    read_only: false,
    allow_script: true,
  };

  // Inline fast path (<= 8 bindings).
  let inline_specs = vec![mk_spec("CACHE", 0, t7), mk_spec("SESSION", 2, t7)];
  let inline_tbl = ValkeyBindingTable::build(t7, &inline_specs)?;
  assert_eq!(inline_tbl.len(), 2);
  assert_eq!(inline_tbl.resolve("CACHE")?.db, 0);
  assert_eq!(inline_tbl.resolve("SESSION")?.db, 2);
  assert!(matches!(
    inline_tbl.resolve("MISSING"),
    Err(WorkerErr::Db(_))
  ));

  // Indexed path (> 8 bindings).
  let many_specs: Vec<ValkeyBindingSpec> = (0..12_u64)
    .map(|i| mk_spec(&format!("VK_{i}"), i % 16, t7))
    .collect();
  let many_tbl = ValkeyBindingTable::build(t7, &many_specs)?;
  assert_eq!(many_tbl.len(), 12);
  for i in 0..12_u64 {
    assert_eq!(many_tbl.resolve(&format!("VK_{i}"))?.db, i % 16);
  }
  assert!(matches!(many_tbl.resolve("VK_99"), Err(WorkerErr::Db(_))));

  // Validation failures across inline & indexed sizes.
  assert!(matches!(
    ValkeyBindingTable::build(t7, &[mk_spec("VK", 0, t8)]),
    Err(WorkerErr::Bundle(_))
  ));
  assert!(matches!(
    ValkeyBindingTable::build(t7, &[mk_spec("  ", 0, t7)]),
    Err(WorkerErr::Bundle(_))
  ));
  assert!(matches!(
    ValkeyBindingTable::build(t7, &[mk_spec("VK", 16, t7)]),
    Err(WorkerErr::Bundle(_))
  ));
  assert!(matches!(
    ValkeyBindingTable::build(
      t7,
      &[ValkeyBindingSpec {
        prefix: Box::from("p".repeat(1025)),
        ..mk_spec("VK", 0, t7)
      }]
    ),
    Err(WorkerErr::Bundle(_))
  ));
  assert!(matches!(
    ValkeyBindingTable::build(t7, &[mk_spec("DUP", 0, t7), mk_spec("DUP", 1, t7)]),
    Err(WorkerErr::Bundle(_))
  ));
  let mut dup_many = many_specs;
  dup_many.push(mk_spec("VK_3", 0, t7));
  assert!(matches!(
    ValkeyBindingTable::build(t7, &dup_many),
    Err(WorkerErr::Bundle(_))
  ));
  Ok(())
}
