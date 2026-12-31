use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use anydb_spi_worker::{
  ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjOnlyIf, ObjPutOpt, WorkerErr,
};
use anydb_worker_host::{ObjHostAdapter, ObjR2Meta};

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  head_cnt: Rc<Cell<usize>>,
  get_cnt: Rc<Cell<usize>>,
  range_read_cnt: Rc<Cell<usize>>,
  put_cnt: Rc<Cell<usize>>,
  delete_cnt: Rc<Cell<usize>>,
}

impl CountingObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      head_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
      range_read_cnt: Rc::new(Cell::new(0)),
      put_cnt: Rc::new(Cell::new(0)),
      delete_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset_read_counts(&self) {
    self.head_cnt.set(0);
    self.get_cnt.set(0);
    self.range_read_cnt.set(0);
  }
}

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_read_cnt.set(self.range_read_cnt.get() + 1);
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.head_cnt.set(self.head_cnt.get() + 1);
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.delete_cnt.set(self.delete_cnt.get() + 1);
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn get_reads_payload_and_metadata_atomically_in_single_call() {
  let store = CountingObjStore::new(MemObjStore::new());
  let adapter = ObjHostAdapter::scoped(store.clone(), "tenant/7", false).expect("scoped adapter");

  let meta = adapter
    .put("doc/hello.txt", b"hello-world", ObjPutOpt::default())
    .await
    .expect("put")
    .expect("meta");

  // Full get must issue 1 atomic `store.get` and 0 `store.head` calls.
  store.reset_read_counts();
  let res = adapter
    .get("doc/hello.txt", ObjGetOpt::default())
    .await
    .expect("get");
  assert_eq!(store.head_cnt.get(), 0);
  assert_eq!(store.get_cnt.get(), 1);
  assert_eq!(store.range_read_cnt.get(), 0);
  match res {
    ObjGetRes::Body(body) => {
      assert_eq!(body.meta.etag, meta.etag);
      assert_eq!(body.data, b"hello-world");
      assert_eq!(body.range, None);
    }
    other => panic!("expected body, got {other:?}"),
  }

  // Conditional `only_if` full get also executes in 1 `store.get` call without `head`.
  store.reset_read_counts();
  let cond_ok = adapter
    .get(
      "doc/hello.txt",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          etag_matches: Some(meta.etag),
          etag_does_not_match: None,
          uploaded_before_ms: None,
          uploaded_after_ms: None,
        }),
      },
    )
    .await
    .expect("conditional get");
  assert_eq!(store.head_cnt.get(), 0);
  assert_eq!(store.get_cnt.get(), 1);
  assert!(matches!(cond_ok, ObjGetRes::Body(_)));

  // Mismatched `only_if` full get returns PreconditionFailed in 1 `store.get` call.
  store.reset_read_counts();
  let cond_fail = adapter
    .get(
      "doc/hello.txt",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          etag_matches: Some(meta.etag.wrapping_add(1)),
          etag_does_not_match: None,
          uploaded_before_ms: None,
          uploaded_after_ms: None,
        }),
      },
    )
    .await
    .expect("precondition failed get");
  assert_eq!(store.head_cnt.get(), 0);
  assert_eq!(store.get_cnt.get(), 1);
  assert!(matches!(cond_fail, ObjGetRes::PreconditionFailed(_)));

  // Ranged get avoids whole-object amplification by using `head` + `range_read`.
  store.reset_read_counts();
  let ranged = adapter
    .get(
      "doc/hello.txt",
      ObjGetOpt {
        range: Some(RangeSpec { off: 6, len: 5 }),
        only_if: None,
      },
    )
    .await
    .expect("ranged get");
  assert_eq!(store.head_cnt.get(), 1);
  assert_eq!(store.get_cnt.get(), 0);
  assert_eq!(store.range_read_cnt.get(), 1);
  match ranged {
    ObjGetRes::Body(body) => assert_eq!(body.data, b"world"),
    other => panic!("expected ranged body, got {other:?}"),
  }
}

#[hio::test]
async fn put_honors_content_type_and_custom_meta_round_trip() {
  let mem = MemObjStore::new();
  let adapter = ObjHostAdapter::scoped(mem.clone(), "tenant/7", false).expect("scoped adapter");

  let opt = ObjPutOpt {
    cond: PutCond::if_absent(),
    content_type: Some(Box::from("application/json; charset=utf-8")),
    custom_meta: vec![
      (Box::from("author"), Box::from("alice")),
      (Box::from("env"), Box::from("prod")),
    ],
  };
  let meta = adapter
    .put("cfg/app.json", br#"{"ok":true}"#, opt)
    .await
    .expect("put with r2 meta")
    .expect("inserted");
  assert_eq!(meta.size_byte, 11);

  // Round-trip from the same adapter and from a fresh adapter instance sharing the store.
  let expected = ObjR2Meta {
    content_type: Some(Box::from("application/json; charset=utf-8")),
    custom_meta: vec![
      (Box::from("author"), Box::from("alice")),
      (Box::from("env"), Box::from("prod")),
    ],
  };
  assert_eq!(
    adapter.r2_meta("cfg/app.json").await.expect("r2_meta"),
    Some(expected.clone())
  );
  let reopened = ObjHostAdapter::scoped(mem.clone(), "tenant/7", false).expect("reopened");
  assert_eq!(
    reopened
      .r2_meta("cfg/app.json")
      .await
      .expect("reopened r2_meta"),
    Some(expected.clone())
  );

  // Failed `IfAbsent` put must not clobber existing `content_type` or `custom_meta`.
  let conflict = adapter
    .put(
      "cfg/app.json",
      b"other",
      ObjPutOpt {
        cond: PutCond::if_absent(),
        content_type: Some(Box::from("text/plain")),
        custom_meta: vec![(Box::from("author"), Box::from("mallory"))],
      },
    )
    .await
    .expect("if_absent conflict");
  assert!(conflict.is_none());
  assert_eq!(
    adapter
      .r2_meta("cfg/app.json")
      .await
      .expect("preserved r2_meta"),
    Some(expected)
  );

  // Internal metadata sidecars must never leak through scoped or unscoped `list`.
  let scoped_list = adapter
    .list(ObjListOpt::default())
    .await
    .expect("scoped list");
  assert_eq!(scoped_list.object_li.len(), 1);
  assert_eq!(scoped_list.object_li[0].key.as_str(), "cfg/app.json");
  let unscoped = ObjHostAdapter::new(mem.clone());
  let unscoped_list = unscoped
    .list(ObjListOpt::default())
    .await
    .expect("unscoped list");
  assert_eq!(unscoped_list.object_li.len(), 1);
  assert_eq!(
    unscoped_list.object_li[0].key.as_str(),
    "tenant/7/cfg/app.json"
  );

  // Direct access to the reserved metadata prefix is denied.
  assert!(matches!(
    unscoped.head("~r2meta/tenant/7/cfg/app.json").await,
    Err(WorkerErr::EgressDenied(_))
  ));

  // Overwriting without custom metadata clears stale `content_type` / `custom_meta`.
  adapter
    .put("cfg/app.json", b"{}", ObjPutOpt::default())
    .await
    .expect("overwrite without r2 meta")
    .expect("overwritten");
  assert_eq!(
    adapter
      .r2_meta("cfg/app.json")
      .await
      .expect("cleared r2_meta"),
    Some(ObjR2Meta::default())
  );

  // Put new metadata again and confirm `delete_batch` cleans up the sidecar.
  adapter
    .put(
      "cfg/app.json",
      b"{}",
      ObjPutOpt {
        cond: PutCond::overwrite(),
        content_type: Some(Box::from("text/plain")),
        custom_meta: vec![(Box::from("k"), Box::from("v"))],
      },
    )
    .await
    .expect("re-put")
    .expect("meta");
  assert_eq!(
    adapter
      .delete_batch(&["cfg/app.json"])
      .await
      .expect("delete"),
    1
  );
  assert_eq!(
    adapter.r2_meta("cfg/app.json").await.expect("after delete"),
    None
  );

  // Oversized R2 metadata rejects before mutating main object; sidecar failure compensates main put.
  let huge_opt = ObjPutOpt {
    cond: PutCond::overwrite(),
    content_type: Some(Box::from("application/octet-stream")),
    custom_meta: vec![(
      Box::from("big"),
      Box::from("a".repeat(MAX_SMALL_OBJ_BYTE + 32)),
    )],
  };
  let err = adapter
    .put("cfg/oversized.json", b"payload", huge_opt)
    .await
    .expect_err("oversized r2 metadata rejected");
  assert!(matches!(err, WorkerErr::Obj(_)));
  assert!(
    adapter
      .head("cfg/oversized.json")
      .await
      .expect("head")
      .is_none()
  );

  #[derive(Clone)]
  struct SidecarFailStore {
    inner: MemObjStore,
    fail_sidecar_put: Rc<Cell<bool>>,
  }

  impl ObjStore for SidecarFailStore {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      if self.fail_sidecar_put.get() && key.as_str().starts_with("~r2meta/") {
        return Err(ObjErr::VersionConflict {
          expected: 1,
          actual: 2,
        });
      }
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
      self.inner.delete(key, cond).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.inner.list_page(req).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }
  }

  let fail_store = SidecarFailStore {
    inner: MemObjStore::new(),
    fail_sidecar_put: Rc::new(Cell::new(true)),
  };
  let fail_adapter = ObjHostAdapter::new(fail_store.clone());
  let put_err = fail_adapter
    .put(
      "cfg/atomic.json",
      b"hello",
      ObjPutOpt {
        cond: PutCond::if_absent(),
        content_type: Some(Box::from("text/plain")),
        custom_meta: vec![(Box::from("k"), Box::from("v"))],
      },
    )
    .await
    .expect_err("sidecar failure surfaced");
  assert!(matches!(put_err, WorkerErr::Obj(_)));
  assert!(
    fail_adapter
      .head("cfg/atomic.json")
      .await
      .expect("head after rollback")
      .is_none(),
    "failed sidecar write must compensate and delete orphan main object"
  );
}

#[hio::test]
async fn df1_54_r2_meta_header_version_and_corrupt_rejection() {
  let mem = MemObjStore::new();
  let adapter = ObjHostAdapter::scoped(mem.clone(), "tenant/7", false).ok();
  assert!(adapter.is_some());
  let Some(adapter) = adapter else {
    return;
  };

  let opt = ObjPutOpt {
    cond: PutCond::if_absent(),
    content_type: Some(Box::from("application/json")),
    custom_meta: vec![(Box::from("author"), Box::from("alice"))],
  };
  let put_res = adapter.put("df1_54/hdr.json", b"{}", opt).await;
  assert!(matches!(put_res, Ok(Some(_))));

  let sidecar_key = ObjKey::parse("~r2meta/tenant/7/df1_54/hdr.json");
  assert!(sidecar_key.is_ok());
  let Ok(sidecar_key) = sidecar_key else {
    return;
  };
  let raw_obj = mem.get(&sidecar_key).await;
  assert!(raw_obj.is_ok());
  let Ok(raw_obj) = raw_obj else {
    return;
  };
  assert!(raw_obj.data.len() > 4);
  assert_eq!(&raw_obj.data[..4], b"R2M\x01");

  // Corrupting any magic or version header byte must return WorkerErr::Obj.
  for byte_idx in 0..4_usize {
    let mut bad = raw_obj.data.clone();
    bad[byte_idx] ^= 0x01;
    let overwrite = mem.put(&sidecar_key, &bad, PutCond::overwrite()).await;
    assert!(overwrite.is_ok());
    let res = adapter.r2_meta("df1_54/hdr.json").await;
    assert!(
      matches!(res, Err(WorkerErr::Obj(_))),
      "corrupt header byte {byte_idx} must return WorkerErr::Obj"
    );
  }

  // Legacy headless payload without `R2M\x01` prefix must also be rejected cleanly.
  let headless = raw_obj.data[4..].to_vec();
  let overwrite = mem.put(&sidecar_key, &headless, PutCond::overwrite()).await;
  assert!(overwrite.is_ok());
  let res = adapter.r2_meta("df1_54/hdr.json").await;
  assert!(matches!(res, Err(WorkerErr::Obj(_))));
}

#[hio::test]
async fn only_if_uploaded_timestamp_strict_bounds_and_fail_closed_missing_sidecar() {
  let mem = MemObjStore::new();
  let clock_ms = Rc::new(Cell::new(1_000_u64));
  let clock_ref = Rc::clone(&clock_ms);
  let adapter = ObjHostAdapter::scoped(mem.clone(), "tenant/7", false)
    .expect("scoped adapter")
    .with_clock(move || clock_ref.get());

  let m1 = adapter
    .put("ts/item.txt", b"v1-data", ObjPutOpt::default())
    .await
    .expect("put v1")
    .expect("inserted");

  // Strict inequality bounds pass when uploaded_ms falls strictly inside (after, before).
  let pass = adapter
    .get(
      "ts/item.txt",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          etag_matches: Some(m1.etag),
          etag_does_not_match: None,
          uploaded_before_ms: Some(1_001),
          uploaded_after_ms: Some(999),
        }),
      },
    )
    .await
    .expect("get inside window");
  assert!(matches!(pass, ObjGetRes::Body(body) if body.data == b"v1-data"));

  // Exact equality on either bound and out-of-window bounds reject with PreconditionFailed.
  for bad_cond in [
    ObjOnlyIf {
      uploaded_before_ms: Some(1_000),
      ..ObjOnlyIf::default()
    },
    ObjOnlyIf {
      uploaded_before_ms: Some(999),
      ..ObjOnlyIf::default()
    },
    ObjOnlyIf {
      uploaded_after_ms: Some(1_000),
      ..ObjOnlyIf::default()
    },
    ObjOnlyIf {
      uploaded_after_ms: Some(1_001),
      ..ObjOnlyIf::default()
    },
    ObjOnlyIf {
      etag_matches: Some(m1.etag.wrapping_add(1)),
      uploaded_before_ms: Some(1_001),
      ..ObjOnlyIf::default()
    },
  ] {
    let res = adapter
      .get(
        "ts/item.txt",
        ObjGetOpt {
          range: None,
          only_if: Some(bad_cond),
        },
      )
      .await
      .expect("full precondition check");
    assert!(
      matches!(res, ObjGetRes::PreconditionFailed(_)),
      "{bad_cond:?}"
    );
    let ranged = adapter
      .get(
        "ts/item.txt",
        ObjGetOpt {
          range: Some(RangeSpec { off: 0, len: 2 }),
          only_if: Some(bad_cond),
        },
      )
      .await
      .expect("ranged precondition check");
    assert!(
      matches!(ranged, ObjGetRes::PreconditionFailed(_)),
      "{bad_cond:?}"
    );
  }

  // Ranged get also succeeds when timestamp bounds hold strictly.
  let ranged_ok = adapter
    .get(
      "ts/item.txt",
      ObjGetOpt {
        range: Some(RangeSpec { off: 3, len: 4 }),
        only_if: Some(ObjOnlyIf {
          uploaded_before_ms: Some(1_001),
          uploaded_after_ms: Some(999),
          ..ObjOnlyIf::default()
        }),
      },
    )
    .await
    .expect("ranged ok");
  assert!(matches!(ranged_ok, ObjGetRes::Body(body) if body.data == b"data"));

  // Failed IfAbsent preserves original timestamp; overwrite advances it.
  clock_ms.set(2_000);
  assert!(
    adapter
      .put(
        "ts/item.txt",
        b"conflict",
        ObjPutOpt {
          cond: PutCond::if_absent(),
          ..ObjPutOpt::default()
        },
      )
      .await
      .expect("if_absent")
      .is_none()
  );
  let still_v1 = adapter
    .get(
      "ts/item.txt",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          uploaded_before_ms: Some(1_500),
          ..ObjOnlyIf::default()
        }),
      },
    )
    .await
    .expect("still v1 timestamp");
  assert!(matches!(still_v1, ObjGetRes::Body(_)));

  adapter
    .put("ts/item.txt", b"v2-data", ObjPutOpt::default())
    .await
    .expect("overwrite")
    .expect("updated");
  let v2_after = adapter
    .get(
      "ts/item.txt",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          uploaded_after_ms: Some(1_500),
          uploaded_before_ms: Some(2_001),
          ..ObjOnlyIf::default()
        }),
      },
    )
    .await
    .expect("v2 window");
  assert!(matches!(v2_after, ObjGetRes::Body(body) if body.data == b"v2-data"));

  // Objects stored without an R2 sidecar fail closed when timestamp bounds are requested.
  let raw_key = ObjKey::parse("tenant/7/ts/raw.bin").expect("raw key");
  mem
    .put(&raw_key, b"raw-bytes", PutCond::overwrite())
    .await
    .expect("direct store put");
  assert!(matches!(
    adapter.get("ts/raw.bin", ObjGetOpt::default()).await.expect("unconditional"),
    ObjGetRes::Body(body) if body.data == b"raw-bytes"
  ));
  assert!(matches!(
    adapter
      .get(
        "ts/raw.bin",
        ObjGetOpt {
          range: None,
          only_if: Some(ObjOnlyIf {
            uploaded_before_ms: Some(u64::MAX),
            ..ObjOnlyIf::default()
          }),
        },
      )
      .await
      .expect("missing sidecar before"),
    ObjGetRes::PreconditionFailed(_)
  ));
  assert!(matches!(
    adapter
      .get(
        "ts/raw.bin",
        ObjGetOpt {
          range: None,
          only_if: Some(ObjOnlyIf {
            uploaded_after_ms: Some(0),
            ..ObjOnlyIf::default()
          }),
        },
      )
      .await
      .expect("missing sidecar after"),
    ObjGetRes::PreconditionFailed(_)
  ));
}
