//! Regression tests for FD1_01: isolated cursor/prefix bound intersection,
//! single-item pagination, same-key multi-version/upload markers, and 3-round replay.

use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway, provision_s3_credential, uri_encode};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use hio::{spawn_local, time::set_wall_clock_us};

use super::{
  count_kv::CountKv,
  fd1_support::{
    ListToken, VersionRow, parse_common_prefix, parse_content_key, parse_version_list,
    tag_block_slice,
  },
};
use crate::common::{HttpResp, send_signed, xml_tag};

const BASE_MS: u64 = 1_700_001_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct UploadRow {
  key: String,
  upload_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MpToken {
  Upload(String, String),
  Common(String),
}

fn parse_upload_list(xml: &str) -> Vec<UploadRow> {
  tag_block_slice(xml, "<Upload>", "</Upload>")
    .into_iter()
    .map(|block| UploadRow {
      key: xml_tag(block, "Key").expect("Upload Key"),
      upload_id: xml_tag(block, "UploadId").expect("UploadId"),
    })
    .collect()
}

async fn setup_owner<S: KvStore + Clone + 'static>(
  plane: &TenantPlane<S>,
  name: &str,
  slug: &str,
  secret: &[u8],
) -> (String, Vec<u8>) {
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(slug))
    .await
    .expect("create tenant");
  let tid = TenantId::new(meta.tenant_id).expect("tid");
  let admin = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p1"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let principal = plane
    .create_principal(&admin, &format!("{name}-owner"), CapMask::ALL)
    .await
    .expect("create principal");
  let (ak, _) = provision_s3_credential(plane, &admin, principal.principal_id, secret)
    .await
    .expect("provision cred");
  (ak, secret.to_vec())
}

async fn req_ok(
  addr: SocketAddr,
  host: &str,
  method: &str,
  target: &str,
  creds: (&str, &[u8]),
  body: &[u8],
  expected_status: u16,
) -> HttpResp {
  let resp = send_signed(addr, host, method, target, creds, &[], body).await;
  assert_eq!(
    resp.status,
    expected_status,
    "{method} {target}: {}",
    resp.body_str()
  );
  resp
}

async fn page_v2_from_start_after(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  prefix: &str,
  start_after: &str,
  delimiter: Option<&str>,
  creds: (&str, &[u8]),
) -> Vec<ListToken> {
  let mut token: Option<String> = None;
  let mut out = Vec::new();
  for _ in 0..16_usize {
    let mut query = format!("list-type=2&max-keys=1&prefix={}", uri_encode(prefix, true));
    if let Some(d) = delimiter {
      query.push_str("&delimiter=");
      query.push_str(&uri_encode(d, true));
    }
    match &token {
      None => {
        query.push_str("&start-after=");
        query.push_str(&uri_encode(start_after, true));
      }
      Some(tok) => {
        query.push_str("&continuation-token=");
        query.push_str(&uri_encode(tok, true));
      }
    }
    let page = req_ok(
      addr,
      host,
      "GET",
      &format!("/{bucket}?{query}"),
      creds,
      b"",
      200,
    )
    .await;
    let body = page.body_str();
    out.extend(parse_content_key(body).into_iter().map(ListToken::Key));
    out.extend(parse_common_prefix(body).into_iter().map(ListToken::Common));
    if xml_tag(body, "IsTruncated").as_deref() != Some("true") {
      return out;
    }
    token = xml_tag(body, "NextContinuationToken");
    assert!(
      token.is_some(),
      "truncated v2 page missing NextContinuationToken"
    );
  }
  panic!("v2 pagination did not terminate");
}

#[hio::test]
async fn fd1_01_isolated_bounds_start_after_paging_and_three_round_replay() {
  let kv = CountKv::new(MemKvStore::new());
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (ak, sk) = setup_owner(&plane, "fd1-bounds", "fd1bounds", b"secret-fd1-bounds").await;

  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    cleanup_sweep_interval: None,
    ..S3GatewayCfg::default()
  };
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj,
    cfg,
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local_addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());

  // 1. Minimal isolated counterexample: {b, z, z1}, baseline without cursor, then add `a`.
  let bkt = "fd1-sa";
  req_ok(addr, &host, "PUT", &format!("/{bkt}"), creds, b"", 200).await;
  for k in ["b", "z", "z1"] {
    req_ok(
      addr,
      &host,
      "PUT",
      &format!("/{bkt}/{}", uri_encode(k, false)),
      creds,
      b"x",
      200,
    )
    .await;
  }
  let base = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{bkt}?list-type=2&prefix=z"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(parse_content_key(base.body_str()), vec!["z", "z1"]);
  assert_eq!(
    xml_tag(base.body_str(), "IsTruncated").as_deref(),
    Some("false")
  );

  for k in ["a", "z/sub/c", "zz"] {
    req_ok(
      addr,
      &host,
      "PUT",
      &format!("/{bkt}/{}", uri_encode(k, false)),
      creds,
      b"x",
      200,
    )
    .await;
  }
  let with_a = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{bkt}?list-type=2&prefix=z&start-after=a"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(
    parse_content_key(with_a.body_str()),
    vec!["z", "z/sub/c", "z1", "zz"]
  );
  assert_eq!(
    xml_tag(with_a.body_str(), "IsTruncated").as_deref(),
    Some("false")
  );

  // start-after = z / z1 / zz with max-keys = 1 full pagination.
  assert_eq!(
    page_v2_from_start_after(addr, &host, bkt, "z", "z", None, creds).await,
    vec![
      ListToken::Key("z/sub/c".into()),
      ListToken::Key("z1".into()),
      ListToken::Key("zz".into()),
    ]
  );
  assert_eq!(
    page_v2_from_start_after(addr, &host, bkt, "z", "z1", None, creds).await,
    vec![ListToken::Key("zz".into())]
  );
  assert!(
    page_v2_from_start_after(addr, &host, bkt, "z", "zz", None, creds)
      .await
      .is_empty()
  );

  let scans_before = kv.scan_call_cnt();
  let out_of_range = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{bkt}?list-type=2&prefix=z&start-after=%7B"),
    creds,
    b"",
    200,
  )
  .await;
  assert!(parse_content_key(out_of_range.body_str()).is_empty());
  assert_eq!(kv.scan_call_cnt() - scans_before, 0);

  // 2. Same-key multiple versions with key-marker, version-id-marker, and delimiter=/ skip-scan.
  let vbkt = "fd1-vers-multi";
  req_ok(addr, &host, "PUT", &format!("/{vbkt}"), creds, b"", 200).await;
  req_ok(
    addr,
    &host,
    "PUT",
    &format!("/{vbkt}?versioning"),
    creds,
    b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
    200,
  )
  .await;
  let mut cleanup_vers: Vec<(String, String)> = Vec::new();
  let put_ver = |offset_ms: u64, key: &'static str| {
    let target = format!("/{vbkt}/{}", uri_encode(key, false));
    let host_ref = host.as_str();
    async move {
      set_wall_clock_us((BASE_MS + offset_ms) * 1_000);
      let resp = req_ok(addr, host_ref, "PUT", &target, creds, b"v", 200).await;
      let vid = resp
        .header("x-amz-version-id")
        .expect("version id")
        .to_owned();
      (key.to_owned(), vid)
    }
  };
  cleanup_vers.push(put_ver(1, "a").await);
  cleanup_vers.push(put_ver(2, "b").await);
  let (_, v_z_old) = put_ver(3, "z").await;
  cleanup_vers.push(("z".into(), v_z_old.clone()));
  let (_, v_z_new) = put_ver(4, "z").await;
  cleanup_vers.push(("z".into(), v_z_new.clone()));
  let (_, v_z_sub) = put_ver(5, "z/sub/c").await;
  cleanup_vers.push(("z/sub/c".into(), v_z_sub.clone()));
  let (_, v_z1) = put_ver(6, "z1").await;
  cleanup_vers.push(("z1".into(), v_z1.clone()));
  let (_, v_zz) = put_ver(7, "zz").await;
  cleanup_vers.push(("zz".into(), v_zz.clone()));

  let expected_ver_rows = vec![
    VersionRow {
      key: "z".into(),
      version_id: v_z_new.clone(),
      is_latest: true,
      is_delete_marker: false,
    },
    VersionRow {
      key: "z".into(),
      version_id: v_z_old.clone(),
      is_latest: false,
      is_delete_marker: false,
    },
    VersionRow {
      key: "z/sub/c".into(),
      version_id: v_z_sub.clone(),
      is_latest: true,
      is_delete_marker: false,
    },
    VersionRow {
      key: "z1".into(),
      version_id: v_z1.clone(),
      is_latest: true,
      is_delete_marker: false,
    },
    VersionRow {
      key: "zz".into(),
      version_id: v_zz.clone(),
      is_latest: true,
      is_delete_marker: false,
    },
  ];
  let vers_a = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{vbkt}?versions&prefix=z&key-marker=a"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(parse_version_list(vers_a.body_str()), expected_ver_rows);

  let vers_mid = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{vbkt}?versions&prefix=z&key-marker=z&version-id-marker={v_z_new}"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(
    parse_version_list(vers_mid.body_str()),
    expected_ver_rows[1..]
  );

  let vers_skip_z = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{vbkt}?versions&prefix=z&key-marker=z"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(
    parse_version_list(vers_skip_z.body_str()),
    expected_ver_rows[2..]
  );

  let vers_delim = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{vbkt}?versions&prefix=z&delimiter=%2F&key-marker=a"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(
    parse_version_list(vers_delim.body_str())
      .into_iter()
      .map(|r| (r.key, r.version_id))
      .collect::<Vec<_>>(),
    vec![
      ("z".into(), v_z_new.clone()),
      ("z".into(), v_z_old.clone()),
      ("z1".into(), v_z1.clone()),
      ("zz".into(), v_zz.clone()),
    ]
  );
  assert_eq!(parse_common_prefix(vers_delim.body_str()), vec!["z/"]);

  // 3. Same-key multiple multipart uploads + delimiter skip-scan + 3-round interrupted replay.
  let mbkt = "fd1-mp-multi";
  req_ok(addr, &host, "PUT", &format!("/{mbkt}"), creds, b"", 200).await;
  let mut cleanup_mp: Vec<(String, String)> = Vec::new();
  let init_mp = |key: &'static str| {
    let target = format!("/{mbkt}/{}?uploads", uri_encode(key, false));
    let host_ref = host.as_str();
    async move {
      let resp = req_ok(addr, host_ref, "POST", &target, creds, b"", 200).await;
      let uid = xml_tag(resp.body_str(), "UploadId").expect("UploadId");
      (key.to_owned(), uid)
    }
  };
  cleanup_mp.push(init_mp("a").await);
  cleanup_mp.push(init_mp("b").await);
  let (_, u_z_1) = init_mp("z").await;
  cleanup_mp.push(("z".into(), u_z_1.clone()));
  let (_, u_z_2) = init_mp("z").await;
  cleanup_mp.push(("z".into(), u_z_2.clone()));
  let (_, u_z_sub) = init_mp("z/sub/c").await;
  cleanup_mp.push(("z/sub/c".into(), u_z_sub.clone()));
  let (_, u_z1) = init_mp("z1").await;
  cleanup_mp.push(("z1".into(), u_z1.clone()));
  let (_, u_zz) = init_mp("zz").await;
  cleanup_mp.push(("zz".into(), u_zz.clone()));

  let mp_all = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{mbkt}?uploads&prefix=z&key-marker=a"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(
    parse_upload_list(mp_all.body_str()),
    vec![
      UploadRow {
        key: "z".into(),
        upload_id: u_z_1.clone(),
      },
      UploadRow {
        key: "z".into(),
        upload_id: u_z_2.clone(),
      },
      UploadRow {
        key: "z/sub/c".into(),
        upload_id: u_z_sub.clone(),
      },
      UploadRow {
        key: "z1".into(),
        upload_id: u_z1.clone(),
      },
      UploadRow {
        key: "zz".into(),
        upload_id: u_zz.clone(),
      },
    ]
  );
  let mp_mid = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{mbkt}?uploads&prefix=z&key-marker=z&upload-id-marker={u_z_1}"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(
    parse_upload_list(mp_mid.body_str()),
    vec![
      UploadRow {
        key: "z".into(),
        upload_id: u_z_2.clone(),
      },
      UploadRow {
        key: "z/sub/c".into(),
        upload_id: u_z_sub.clone(),
      },
      UploadRow {
        key: "z1".into(),
        upload_id: u_z1.clone(),
      },
      UploadRow {
        key: "zz".into(),
        upload_id: u_zz.clone(),
      },
    ]
  );
  let mp_skip_z = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{mbkt}?uploads&prefix=z&key-marker=z"),
    creds,
    b"",
    200,
  )
  .await;
  assert_eq!(
    parse_upload_list(mp_skip_z.body_str()),
    vec![
      UploadRow {
        key: "z/sub/c".into(),
        upload_id: u_z_sub,
      },
      UploadRow {
        key: "z1".into(),
        upload_id: u_z1.clone(),
      },
      UploadRow {
        key: "zz".into(),
        upload_id: u_zz.clone(),
      },
    ]
  );
  let mp_scans_before = kv.scan_call_cnt();
  let mp_empty = req_ok(
    addr,
    &host,
    "GET",
    &format!("/{mbkt}?uploads&prefix=z&key-marker=%7B"),
    creds,
    b"",
    200,
  )
  .await;
  assert!(parse_upload_list(mp_empty.body_str()).is_empty());
  assert_eq!(kv.scan_call_cnt() - mp_scans_before, 0);

  // 4. Interrupting page 2 and resending page 1's cursor across 3 consecutive rounds
  // yields complete, deterministic results with zero missed entries across all 3 list types.
  for _round in 0..3_usize {
    // (a) ListObjectsV2 interrupted replay with delimiter.
    let p1 = req_ok(
      addr,
      &host,
      "GET",
      &format!("/{bkt}?list-type=2&prefix=z&delimiter=%2F&max-keys=1&start-after=a"),
      creds,
      b"",
      200,
    )
    .await;
    assert_eq!(parse_content_key(p1.body_str()), vec!["z"]);
    let tok1 = xml_tag(p1.body_str(), "NextContinuationToken").expect("tok1");
    let _aborted_p2 = req_ok(
      addr,
      &host,
      "GET",
      &format!(
        "/{bkt}?list-type=2&prefix=z&delimiter=%2F&max-keys=1&continuation-token={}",
        uri_encode(&tok1, true)
      ),
      creds,
      b"",
      200,
    )
    .await;
    let mut v2_collected = vec![ListToken::Key("z".into())];
    let mut cur_tok = Some(tok1);
    while let Some(tok) = cur_tok {
      let page = req_ok(
        addr,
        &host,
        "GET",
        &format!(
          "/{bkt}?list-type=2&prefix=z&delimiter=%2F&max-keys=1&continuation-token={}",
          uri_encode(&tok, true)
        ),
        creds,
        b"",
        200,
      )
      .await;
      let body = page.body_str();
      v2_collected.extend(parse_content_key(body).into_iter().map(ListToken::Key));
      v2_collected.extend(parse_common_prefix(body).into_iter().map(ListToken::Common));
      cur_tok = (xml_tag(body, "IsTruncated").as_deref() == Some("true"))
        .then(|| xml_tag(body, "NextContinuationToken").expect("next tok"));
    }
    assert_eq!(
      v2_collected,
      vec![
        ListToken::Key("z".into()),
        ListToken::Common("z/".into()),
        ListToken::Key("z1".into()),
        ListToken::Key("zz".into()),
      ]
    );

    // (b) ListObjectVersions interrupted replay across same-key versions.
    let vp1 = req_ok(
      addr,
      &host,
      "GET",
      &format!("/{vbkt}?versions&prefix=z&max-keys=1&key-marker=a"),
      creds,
      b"",
      200,
    )
    .await;
    let mut ver_collected = parse_version_list(vp1.body_str());
    let vkm1 = xml_tag(vp1.body_str(), "NextKeyMarker").expect("vkm1");
    let vvm1 = xml_tag(vp1.body_str(), "NextVersionIdMarker").expect("vvm1");
    let _aborted_vp2 = req_ok(
      addr,
      &host,
      "GET",
      &format!(
        "/{vbkt}?versions&prefix=z&max-keys=1&key-marker={}&version-id-marker={}",
        uri_encode(&vkm1, true),
        uri_encode(&vvm1, true)
      ),
      creds,
      b"",
      200,
    )
    .await;
    let mut cur_v = Some((vkm1, vvm1));
    while let Some((km, vm)) = cur_v {
      let page = req_ok(
        addr,
        &host,
        "GET",
        &format!(
          "/{vbkt}?versions&prefix=z&max-keys=1&key-marker={}&version-id-marker={}",
          uri_encode(&km, true),
          uri_encode(&vm, true)
        ),
        creds,
        b"",
        200,
      )
      .await;
      let body = page.body_str();
      ver_collected.extend(parse_version_list(body));
      cur_v = (xml_tag(body, "IsTruncated").as_deref() == Some("true")).then(|| {
        (
          xml_tag(body, "NextKeyMarker").expect("next vkm"),
          xml_tag(body, "NextVersionIdMarker").expect("next vvm"),
        )
      });
    }
    assert_eq!(ver_collected, expected_ver_rows);

    // (c) ListMultipartUploads interrupted replay with delimiter and same-key uploads.
    let mp1 = req_ok(
      addr,
      &host,
      "GET",
      &format!("/{mbkt}?uploads&prefix=z&delimiter=%2F&max-uploads=1&key-marker=a"),
      creds,
      b"",
      200,
    )
    .await;
    let mp1_rows = parse_upload_list(mp1.body_str());
    assert_eq!(
      mp1_rows,
      vec![UploadRow {
        key: "z".into(),
        upload_id: u_z_1.clone()
      }]
    );
    let mkm1 = xml_tag(mp1.body_str(), "NextKeyMarker").expect("mkm1");
    let mum1 = xml_tag(mp1.body_str(), "NextUploadIdMarker").expect("mum1");
    let _aborted_mp2 = req_ok(
      addr,
      &host,
      "GET",
      &format!(
        "/{mbkt}?uploads&prefix=z&delimiter=%2F&max-uploads=1&key-marker={}&upload-id-marker={}",
        uri_encode(&mkm1, true),
        uri_encode(&mum1, true)
      ),
      creds,
      b"",
      200,
    )
    .await;
    let mut mp_collected = vec![MpToken::Upload("z".into(), u_z_1.clone())];
    let mut cur_mp = Some((mkm1, Some(mum1)));
    while let Some((km, um)) = cur_mp {
      let mut q = format!(
        "/{mbkt}?uploads&prefix=z&delimiter=%2F&max-uploads=1&key-marker={}",
        uri_encode(&km, true)
      );
      if let Some(u) = um {
        q.push_str("&upload-id-marker=");
        q.push_str(&uri_encode(&u, true));
      }
      let page = req_ok(addr, &host, "GET", &q, creds, b"", 200).await;
      let body = page.body_str();
      mp_collected.extend(
        parse_upload_list(body)
          .into_iter()
          .map(|r| MpToken::Upload(r.key, r.upload_id)),
      );
      mp_collected.extend(parse_common_prefix(body).into_iter().map(MpToken::Common));
      cur_mp = (xml_tag(body, "IsTruncated").as_deref() == Some("true")).then(|| {
        (
          xml_tag(body, "NextKeyMarker").expect("next mkm"),
          xml_tag(body, "NextUploadIdMarker"),
        )
      });
    }
    assert_eq!(
      mp_collected,
      vec![
        MpToken::Upload("z".into(), u_z_1.clone()),
        MpToken::Upload("z".into(), u_z_2.clone()),
        MpToken::Common("z/".into()),
        MpToken::Upload("z1".into(), u_z1.clone()),
        MpToken::Upload("zz".into(), u_zz.clone()),
      ]
    );
  }

  for (k, uid) in cleanup_mp {
    req_ok(
      addr,
      &host,
      "DELETE",
      &format!(
        "/{mbkt}/{}?uploadId={}",
        uri_encode(&k, false),
        uri_encode(&uid, true)
      ),
      creds,
      b"",
      204,
    )
    .await;
  }
  for (k, vid) in cleanup_vers {
    req_ok(
      addr,
      &host,
      "DELETE",
      &format!(
        "/{vbkt}/{}?versionId={}",
        uri_encode(&k, false),
        uri_encode(&vid, true)
      ),
      creds,
      b"",
      204,
    )
    .await;
  }

  stop.trigger();
  let _ = srv.await;
}
