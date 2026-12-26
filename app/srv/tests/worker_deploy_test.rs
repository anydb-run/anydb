#![cfg(feature = "role-worker")]

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_srv::worker_deploy::WorkerDeployService;
use anydb_worker_deploy::chunk_crc32;

#[test]
fn deploy_request_persists_manifest_and_chunks() {
  let runtime = hio::Runtime::new().expect("runtime");
  runtime.block_on(async {
    let service = WorkerDeployService::new(MemKvStore::new(), MemObjStore::new());
    let expected_crc = chunk_crc32(b"ok");
    let body = format!(
      r#"{{
      "manifest": {{
        "tenant_id": 7,
        "name": "ops",
        "entry": "index.js",
        "chunk_li": [{{"path":"index.js","kind":"esm","size":2,"crc32c":{expected_crc},"encoding":"identity"}}],
        "binding_li": [{{"binding":"OPS","db_name":"ops-pg","read_only":false}}],
        "bucket_li": [{{"binding":"CERTS","prefix":"tenant/7","read_only":false}}],
        "cron_li": ["* * * * *"],
        "compat_date": "2026-01-01"
      }},
      "chunk_li": [{{"path":"index.js","data_b64":"b2s="}}]
    }}"#
    );
    let manifest = service
      .deploy_json(body.as_bytes(), 100)
      .await
      .expect("deploy");
    assert_eq!(manifest.name, "ops");
    assert_ne!(manifest.etag, [0_u8; 32]);
    assert_eq!(manifest.chunk_li[0].crc32, expected_crc);
    let loaded = service
      .load_current(7, "ops")
      .await
      .expect("load")
      .expect("manifest");
    assert_eq!(loaded.etag, manifest.etag);

    // Line-wrapped standard Base64 with explicit `\r`/`\n` decodes identically to `b"ok"`.
    let wrapped_body = format!(
      r#"{{
      "manifest": {{
        "tenant_id": 8,
        "name": "ops-wrapped",
        "entry": "index.js",
        "chunk_li": [{{"path":"index.js","kind":"esm","size":2,"crc32c":{expected_crc},"encoding":"identity"}}],
        "binding_li": [],
        "bucket_li": [],
        "cron_li": [],
        "compat_date": "2026-01-01"
      }},
      "chunk_li": [{{"path":"index.js","data_b64":"b2\r\ns="}}]
    }}"#
    );
    let wrapped = service
      .deploy_json(wrapped_body.as_bytes(), 101)
      .await
      .expect("wrapped base64 deploy");
    assert_eq!(wrapped.chunk_li[0].crc32, expected_crc);

    // Mid-payload padding, unpadded truncation, and bad length must be rejected strictly.
    for bad_b64 in ["YW=Jj", "YQ", "YWI", "YWJ="] {
      let bad_body = format!(
        r#"{{
        "manifest": {{
          "tenant_id": 9,
          "name": "ops-bad",
          "entry": "index.js",
          "chunk_li": [{{"path":"index.js","kind":"esm","size":2,"crc32c":0,"encoding":"identity"}}],
          "binding_li": [],
          "bucket_li": [],
          "cron_li": []
        }},
        "chunk_li": [{{"path":"index.js","data_b64":"{bad_b64}"}}]
      }}"#
      );
      let res = service.deploy_json(bad_body.as_bytes(), 102).await;
      assert!(res.is_err(), "malformed base64 `{bad_b64}` must fail");
    }
  });
}
