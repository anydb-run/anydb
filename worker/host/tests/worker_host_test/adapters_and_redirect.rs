use std::{net::Ipv4Addr, time::Duration};

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord, TriggerErrorRecordKey};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{PutCond, RangeSpec};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_spi_worker::{
  ErrorRecord, ErrorSink, FetchHost, HeaderItem, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt,
  ObjOnlyIf, ObjPutOpt, WorkerErr, WorkerMethod, WorkerReq,
};
use anydb_store::KvRelEngine;
use anydb_worker_host::{EgressPolicy, HioFetchHost, KvErrorSink, ObjHostAdapter};
use hio::tcp;
use hio_buf::WriteRentExt;
use hio_trait::{AsyncReadRent, AsyncWriteRent};
use hlc_clock::HlcTs;

#[hio::test]
async fn obj_db_and_error_sink_adapters() {
  let mem_obj = MemObjStore::new();
  let obj = ObjHostAdapter::scoped(mem_obj.clone(), "tenant/7", false).unwrap();
  // Cross-tenant traversal must be rejected.
  assert!(matches!(
    obj.head("../tenant/8/secret.txt").await,
    Err(WorkerErr::EgressDenied(_))
  ));
  let m1 = obj
    .put(
      "ops/cert/index.js",
      b"export default {}",
      ObjPutOpt::default(),
    )
    .await
    .unwrap()
    .unwrap();
  assert_eq!(m1.key.as_str(), "ops/cert/index.js");
  // IfAbsent returns Ok(None) when object already exists.
  assert!(
    obj
      .put(
        "ops/cert/index.js",
        b"overwrite",
        ObjPutOpt {
          cond: PutCond::if_absent(),
          ..ObjPutOpt::default()
        },
      )
      .await
      .unwrap()
      .is_none()
  );
  // head + conditional get + exact byte range read.
  assert_eq!(obj.head("missing.js").await.unwrap(), None);
  let head = obj.head("ops/cert/index.js").await.unwrap().unwrap();
  assert_eq!(head.etag, m1.etag);
  let failed = obj
    .get(
      "ops/cert/index.js",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          etag_matches: Some(m1.etag.wrapping_add(1)),
          etag_does_not_match: None,
          uploaded_before_ms: None,
          uploaded_after_ms: None,
        }),
      },
    )
    .await
    .unwrap();
  assert!(matches!(failed, ObjGetRes::PreconditionFailed(_)));
  let sliced = obj
    .get(
      "ops/cert/index.js",
      ObjGetOpt {
        range: Some(RangeSpec { off: 7, len: 7 }),
        only_if: Some(ObjOnlyIf {
          etag_matches: Some(m1.etag),
          etag_does_not_match: None,
          uploaded_before_ms: None,
          uploaded_after_ms: None,
        }),
      },
    )
    .await
    .unwrap();
  match sliced {
    ObjGetRes::Body(body) => assert_eq!(body.data, b"default"),
    other => panic!("unexpected get outcome: {other:?}"),
  }
  // R2-style list with delimiter folding & cursor pagination.
  obj
    .put("assets/a.txt", b"a", ObjPutOpt::default())
    .await
    .unwrap();
  obj
    .put("assets/b.txt", b"b", ObjPutOpt::default())
    .await
    .unwrap();
  obj
    .put("assets/sub/c.txt", b"c", ObjPutOpt::default())
    .await
    .unwrap();
  let page1 = obj
    .list(ObjListOpt {
      prefix: Some(Box::from("assets/")),
      limit: 2,
      cursor: None,
      delimiter: Some(Box::from("/")),
    })
    .await
    .unwrap();
  assert_eq!(page1.object_li.len(), 2);
  assert!(page1.truncated);
  assert!(page1.cursor.as_deref().is_some_and(|c| !c.is_empty()));
  let page2 = obj
    .list(ObjListOpt {
      prefix: Some(Box::from("assets/")),
      limit: 2,
      cursor: page1.cursor,
      delimiter: Some(Box::from("/")),
    })
    .await
    .unwrap();
  assert_eq!(page2.delimited_prefix_li, vec![Box::from("assets/sub/")]);
  assert!(!page2.truncated);

  // Read-only binding rejects put and delete_batch.
  let ro = ObjHostAdapter::scoped(mem_obj, "tenant/7", true).unwrap();
  assert!(matches!(
    ro.put("assets/d.txt", b"d", ObjPutOpt::default()).await,
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    ro.delete_batch(&["assets/a.txt"]).await,
    Err(WorkerErr::EgressDenied(_))
  ));
  assert_eq!(
    obj
      .delete_batch(&["ops/cert/index.js", "missing.js"])
      .await
      .unwrap(),
    1
  );
  obj
    .put("assets/dup.txt", b"dup", ObjPutOpt::default())
    .await
    .unwrap();
  assert_eq!(
    obj
      .delete_batch_idx(&["assets/dup.txt", "missing.js", "assets/dup.txt"])
      .await
      .unwrap(),
    vec![0]
  );

  let kv = MemKvStore::new();
  let sink = KvErrorSink::new(kv.clone());
  let t7 = TenantId::new(7).unwrap();
  let rec = ErrorRecord {
    event_id: 99,
    tenant_id: t7,
    target_path: Box::from("/ops/cert/dispatch"),
    err_code: Box::from("TIMEOUT"),
    err_msg: Box::from("upstream timed out"),
    ts: HlcTs::new(1234, 0),
    attempt: 3,
  };
  let expected_error_id = anydb_worker_trigger::derive_error_id(&rec, 0, 0);
  sink.record_error(rec).await.unwrap();
  let raw_err_rows = kv
    .scan(&KeyRange::forward(b"sys/err/", b"sys/erz", 10), None, None)
    .await
    .unwrap();
  assert!(
    raw_err_rows.is_empty(),
    "bare sys/err/ keys must remain empty"
  );

  let rel = KvRelEngine::new(kv.clone());
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());
  let rtxn = rel
    .begin(
      t7,
      DatabaseId::new(0),
      SchemaId::new(0),
      sys_table_id::TRIGGER_ERROR,
    )
    .await
    .unwrap();
  let row = TriggerErrorRecord::get(
    &rtxn,
    &TriggerErrorRecordKey {
      tenant_id: t7.get(),
      error_id: expected_error_id,
    },
  )
  .await
  .unwrap()
  .expect("unified R03 trigger_error record present");
  rtxn.rollback().await.unwrap();
  assert_eq!(row.code, 1002);
  assert_eq!(row.hop_depth, 0);
  assert_eq!(row.occurred_ms, 1234);
  assert!(row.message.contains("TIMEOUT"));
  assert!(row.message.contains("attempt=3"));

  // Unmapped error labels converge deterministically to ERR_CODE_UNKNOWN (1999) without hashing.
  for (eid, label) in [
    (100_u64, "CUSTOM_UNMAPPED_A"),
    (101_u64, "CUSTOM_UNMAPPED_B"),
  ] {
    let rec = ErrorRecord {
      event_id: eid,
      tenant_id: t7,
      target_path: Box::from("/ops/cert/unknown"),
      err_code: Box::from(label),
      err_msg: Box::from("unmapped"),
      ts: HlcTs::new(2000 + eid, 0),
      attempt: 1,
    };
    let expected_id = anydb_worker_trigger::derive_error_id(&rec, 0, 0);
    sink.record_error(rec).await.unwrap();
    let rtxn = rel
      .begin(
        t7,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::TRIGGER_ERROR,
      )
      .await
      .unwrap();
    let unknown_row = TriggerErrorRecord::get(
      &rtxn,
      &TriggerErrorRecordKey {
        tenant_id: t7.get(),
        error_id: expected_id,
      },
    )
    .await
    .unwrap();
    rtxn.rollback().await.unwrap();
    assert!(matches!(unknown_row, Some(ref r) if r.code == 1999));
  }
}

#[hio::test]
async fn rv18_05_redirect_query_relative_path_cross_origin_and_bad_scheme() {
  let listener_same = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port_same = listener_same.local_addr().unwrap().port();
  let listener_cross = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port_cross = listener_cross.local_addr().unwrap().port();

  let same_srv = hio::spawn_local(async move {
    for _ in 0..8 {
      let Ok((mut sock, _)) = listener_same.accept().await else {
        break;
      };
      hio::spawn_local(async move {
        let (res, buf) = sock.read(vec![0_u8; 4096]).await;
        if res.is_err() {
          return;
        }
        let text = String::from_utf8_lossy(&buf);
        let first_line = text.lines().next().unwrap_or("");
        if first_line.starts_with("GET / ") {
          let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{port_same}?q=1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else if first_line.starts_with("GET /?q=1 ") {
          let has_auth = text
            .to_ascii_lowercase()
            .contains("authorization: bearer sec");
          let has_cookie = text.to_ascii_lowercase().contains("cookie: sid=1");
          let body = format!("q1:{has_auth}:{has_cookie}");
          let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else if first_line.starts_with("GET /a/b ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: c\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if first_line.starts_with("GET /a/c ") {
          let has_auth = text
            .to_ascii_lowercase()
            .contains("authorization: bearer sec");
          let body = format!("ac:{has_auth}");
          let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else if first_line.starts_with("GET /to_cross ") {
          let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{port_cross}/landed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else if first_line.starts_with("GET /bad_file ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: file:///etc/passwd\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if first_line.starts_with("GET /bad_js ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: javascript:alert(1)\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if first_line.starts_with("GET /bad_userinfo ") {
          let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://user:pass@127.0.0.1:{port_same}/a/c\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else {
          let _ = sock
            .write_all(
              b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
            )
            .await;
        }
        let _ = sock.flush().await;
      });
    }
  });

  let cross_srv = hio::spawn_local(async move {
    if let Ok((mut sock, _)) = listener_cross.accept().await {
      let (_, buf) = sock.read(vec![0_u8; 4096]).await;
      let text = String::from_utf8_lossy(&buf).to_ascii_lowercase();
      let leaked = text.contains("authorization:") || text.contains("cookie:");
      let body = format!("cross_leaked:{leaked}");
      let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
      );
      let _ = sock.write_all(resp.into_bytes()).await;
      let _ = sock.flush().await;
    }
  });

  let fetch = HioFetchHost::new(EgressPolicy::loopback_only(), 3).unwrap();
  let creds = || {
    vec![
      HeaderItem::new("Authorization", "Bearer sec"),
      HeaderItem::new("Cookie", "sid=1"),
    ]
  };

  // 1. Same-origin `?q=1` redirect keeps Authorization and Cookie headers.
  let same_query = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port_same}")),
        header_li: creds(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(same_query.body, b"q1:true:true");

  // 2. Relative `c` from `/a/b` resolves to `/a/c` and keeps Authorization.
  let rel_dir = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port_same}/a/b")),
        header_li: creds(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(rel_dir.body, b"ac:true");

  // 3. Cross-origin (distinct port) strips Authorization & Cookie.
  let cross = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port_same}/to_cross")),
        header_li: creds(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(cross.body, b"cross_leaked:false");

  // 4. Non-http(s) schemes and userinfo spoofing are rejected immediately.
  for bad_path in ["/bad_file", "/bad_js", "/bad_userinfo"] {
    let err = fetch
      .fetch(
        WorkerReq {
          method: WorkerMethod::Get,
          url: Box::from(format!("http://127.0.0.1:{port_same}{bad_path}")),
          header_li: Vec::new(),
          body: Vec::new(),
        },
        Duration::from_secs(2),
        1024,
      )
      .await
      .expect_err("forbidden redirect target rejected");
    assert!(matches!(err, WorkerErr::Io(_)));
  }

  let _ = same_srv.await;
  let _ = cross_srv.await;
}

#[hio::test]
async fn scheme_relative_redirect_preserves_host_for_egress_and_follow() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port = listener.local_addr().unwrap().port();
  let srv = hio::spawn_local(async move {
    for _ in 0..3 {
      let Ok((mut sock, _)) = listener.accept().await else {
        break;
      };
      hio::spawn_local(async move {
        let (res, buf) = sock.read(vec![0_u8; 4096]).await;
        if res.is_err() {
          return;
        }
        let text = String::from_utf8_lossy(&buf);
        if text.starts_with("GET /deny_rel ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: //10.0.0.1/secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if text.starts_with("GET /follow_rel ") {
          let resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: //127.0.0.1:{port}/ok\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
          );
          let _ = sock.write_all(resp.into_bytes()).await;
        } else {
          let _ = sock
            .write_all(
              b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok".to_vec(),
            )
            .await;
        }
        let _ = sock.flush().await;
      });
    }
  });
  let fetch = HioFetchHost::new(EgressPolicy::loopback_only(), 3).unwrap();
  let denied = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/deny_rel")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(1),
      1024,
    )
    .await;
  assert!(matches!(denied, Err(WorkerErr::EgressDenied(_))));

  let ok = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/follow_rel")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(1),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(ok.status, 200);
  assert_eq!(ok.body, b"ok");
  let _ = srv.await;
}
