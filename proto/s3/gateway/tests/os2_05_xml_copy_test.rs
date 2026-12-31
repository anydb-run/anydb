//! Targeted regression tests for OS2_05: XML security/nesting/CDATA/URL-encoding and unified `x-amz-copy-source` parsing.

mod common;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{
  S3ErrCode, S3GatewayCfg, bind_s3_gateway,
  xml::{
    DeleteTarget, ListUploadsXml, UploadXmlEntry, parse_complete_multipart_xml, parse_delete_xml,
    render_list_uploads,
  },
  xml_version::{
    ListVersionsXml, VersionXmlEntry, parse_notification_xml, render_list_object_versions,
  },
};
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::spawn_local;

#[test]
fn os2_05_xml_rejects_doctype_entity_and_handles_comments_cdata_nested_tags() {
  for bad_xml in [
    b"<?xml version=\"1.0\"?><!DoCtYpE foo><Delete><Object><Key>a</Key></Object></Delete>"
      .as_slice(),
    b"<?xml version=\"1.0\"?><!EnTiTy xxe \"v\"><Delete><Object><Key>a</Key></Object></Delete>"
      .as_slice(),
  ] {
    let err = parse_delete_xml(bad_xml).expect_err("DeleteObjects must reject DOCTYPE/ENTITY");
    assert_eq!(err.code(), S3ErrCode::MalformedXml);
  }

  for bad_complete in [
    b"<!DOCTYPE x><CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"a\"</ETag></Part></CompleteMultipartUpload>".as_slice(),
    b"<!ENTITY x \"1\"><CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"a\"</ETag></Part></CompleteMultipartUpload>".as_slice(),
  ] {
    let err = parse_complete_multipart_xml(bad_complete)
      .expect_err("CompleteMultipartUpload must reject DOCTYPE/ENTITY");
    assert_eq!(err.code(), S3ErrCode::MalformedXml);
  }

  let bad_notify = b"<!DOCTYPE x><NotificationConfiguration><CloudFunctionConfiguration><Id>r1</Id><CloudFunction>/fn</CloudFunction><Event>s3:ObjectCreated:Put</Event></CloudFunctionConfiguration></NotificationConfiguration>";
  assert_eq!(
    parse_notification_xml("bkt", bad_notify)
      .expect_err("Notification XML must reject DOCTYPE")
      .code(),
    S3ErrCode::MalformedXml
  );

  // Comments, CDATA decoy close tags, and nested same-name `<Object>` tags stay well-formed.
  let tricky_del = br#"<Delete>
    <!-- <Object><Key>commented</Key></Object> -->
    <Object>
      <Key>outer.txt</Key>
      <Note><![CDATA[</Object><Object><Key>cdata</Key></Object>]]></Note>
      <Object><Key>nested.txt</Key></Object>
    </Object>
  </Delete>"#;
  let parsed_del = parse_delete_xml(tricky_del).expect("valid comment/CDATA/nested delete");
  assert_eq!(
    parsed_del.target_li,
    vec![DeleteTarget {
      key: String::from("outer.txt"),
      version_id: None,
    }]
  );

  let tricky_complete = br#"<CompleteMultipartUpload>
    <!-- <Part><PartNumber>99</PartNumber><ETag>"bad"</ETag></Part> -->
    <Part>
      <PartNumber>1</PartNumber>
      <Extra><![CDATA[</Part><Part><PartNumber>88</PartNumber><ETag>"fake"</ETag></Part>]]></Extra>
      <ETag>"abc"</ETag>
    </Part>
  </CompleteMultipartUpload>"#;
  let parts = parse_complete_multipart_xml(tricky_complete).expect("valid complete xml");
  assert_eq!(parts.len(), 1);
  assert_eq!(parts[0].part_number, 1);
  assert_eq!(parts[0].etag, "abc");

  // Unified fmt_xml_val encodes both ListObjectVersions and ListMultipartUploads identically.
  let ver_xml = render_list_object_versions(&ListVersionsXml {
    bucket: "bkt",
    prefix: "a b/",
    delimiter: Some("&"),
    key_marker: Some("m 1"),
    version_id_marker: None,
    next_key_marker: Some("m 2"),
    next_version_id_marker: None,
    max_keys: 10,
    is_truncated: true,
    url_encode: true,
    item_li: &[VersionXmlEntry {
      key: String::from("a b/c&d"),
      version_id: String::from("v1"),
      is_latest: true,
      updated_ms: 0,
      etag: String::from("e1"),
      size_byte: 4,
      is_delete_marker: false,
    }],
    common_prefix_li: &[String::from("a b/cp&")],
  });
  assert!(ver_xml.contains("<Prefix>a%20b/</Prefix>"));
  assert!(ver_xml.contains("<Delimiter>%26</Delimiter>"));
  assert!(ver_xml.contains("<Key>a%20b/c%26d</Key>"));

  let up_xml = render_list_uploads(&ListUploadsXml {
    bucket: "bkt",
    prefix: "a b/",
    delimiter: Some("&"),
    key_marker: Some("m 1"),
    upload_id_marker: None,
    next_key_marker: Some("m 2"),
    next_upload_id_marker: None,
    max_uploads: 10,
    is_truncated: true,
    url_encode: true,
    upload_li: &[UploadXmlEntry {
      key: String::from("a b/c&d"),
      upload_id: String::from("u1"),
      created_ms: 0,
    }],
    common_prefix_li: &[String::from("a b/cp&")],
  });
  assert!(up_xml.contains("<Prefix>a%20b/</Prefix>"));
  assert!(up_xml.contains("<Delimiter>%26</Delimiter>"));
  assert!(up_xml.contains("<Key>a%20b/c%26d</Key>"));
}

#[hio::test]
async fn os2_05_gateway_copy_source_and_upload_part_copy_unified_parser() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "os2-cp", "os2cp", b"secret-os2-cp").await;

  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    plane.store().clone(),
    obj,
    S3GatewayCfg::default(),
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local_addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/cp-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/cp-bkt/dir/hello%20world.txt",
      creds,
      &[],
      b"copy-v1"
    )
    .await
    .status,
    200
  );

  // CopyObject and UploadPartCopy share object_copy::parse_copy_source (percent-decoding & validation).
  let copy_res = send_signed(
    (addr, &host),
    "PUT",
    "/cp-bkt/dst-copy.txt",
    creds,
    &[("x-amz-copy-source", "/cp-bkt/dir/hello%20world.txt")],
    b"",
  )
  .await;
  assert_eq!(copy_res.status, 200);
  let dst_get = send_signed(
    (addr, &host),
    "GET",
    "/cp-bkt/dst-copy.txt",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(dst_get.status, 200);
  assert_eq!(dst_get.body, b"copy-v1");

  let init = send_signed(
    (addr, &host),
    "POST",
    "/cp-bkt/mp-copy.txt?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let upload_id = xml_tag(init.body_str(), "UploadId").expect("uploadId");

  let part_path = format!("/cp-bkt/mp-copy.txt?partNumber=1&uploadId={upload_id}");
  let bad_part = send_signed(
    (addr, &host),
    "PUT",
    &part_path,
    creds,
    &[("x-amz-copy-source", "/cp-bkt/")],
    b"",
  )
  .await;
  assert_eq!(bad_part.status, 400);
  assert!(bad_part.body_str().contains("<Code>InvalidArgument</Code>"));

  let up_copy = send_signed(
    (addr, &host),
    "PUT",
    &part_path,
    creds,
    &[("x-amz-copy-source", "/cp-bkt/dir/hello%20world.txt")],
    b"",
  )
  .await;
  assert_eq!(up_copy.status, 200);
  let part_etag = xml_tag(up_copy.body_str(), "ETag").expect("part etag");

  let complete_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{part_etag}</ETag></Part></CompleteMultipartUpload>"
  );
  let comp = send_signed(
    (addr, &host),
    "POST",
    &format!("/cp-bkt/mp-copy.txt?uploadId={upload_id}"),
    creds,
    &[],
    complete_xml.as_bytes(),
  )
  .await;
  assert_eq!(comp.status, 200);
  let mp_get = send_signed((addr, &host), "GET", "/cp-bkt/mp-copy.txt", creds, &[], b"").await;
  assert_eq!(mp_get.status, 200);
  assert_eq!(mp_get.body, b"copy-v1");

  let bad_copy = send_signed(
    (addr, &host),
    "PUT",
    "/cp-bkt/bad.txt",
    creds,
    &[("x-amz-copy-source", "noslash")],
    b"",
  )
  .await;
  assert_eq!(bad_copy.status, 400);
  assert!(bad_copy.body_str().contains("<Code>InvalidArgument</Code>"));

  // HTTP DeleteObjects and CompleteMultipartUpload also reject DOCTYPE/ENTITY with 400 MalformedXML.
  let bad_xml_init = send_signed(
    (addr, &host),
    "POST",
    "/cp-bkt/mp-badxml.txt?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(bad_xml_init.status, 200);
  let bad_xml_upload_id = xml_tag(bad_xml_init.body_str(), "UploadId").expect("uploadId");
  for (target, xml_payload) in [
    (
      "/cp-bkt?delete",
      b"<!DOCTYPE x><Delete><Object><Key>dst-copy.txt</Key></Object></Delete>".as_slice(),
    ),
    (
      &format!("/cp-bkt/mp-badxml.txt?uploadId={bad_xml_upload_id}"),
      b"<!ENTITY xxe \"v\"><CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"a\"</ETag></Part></CompleteMultipartUpload>".as_slice(),
    ),
  ] {
    let bad_xml_resp = send_signed((addr, &host), "POST", target, creds, &[], xml_payload).await;
    assert_eq!(bad_xml_resp.status, 400);
    assert!(bad_xml_resp.body_str().contains("<Code>MalformedXML</Code>"));
  }
  let abort_bad_xml = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/cp-bkt/mp-badxml.txt?uploadId={bad_xml_upload_id}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(abort_bad_xml.status, 204);

  stop.trigger();
  let _ = srv.await;
}

#[test]
fn gv1_24_xml_root_and_large_batch_single_pass_correctness() {
  // Decoy root inside XML comment must fail root validation cleanly.
  let decoy_root = b"<!-- <Delete> --><NotDelete><Object><Key>a</Key></Object></NotDelete>";
  assert_eq!(
    parse_delete_xml(decoy_root)
      .expect_err("comment decoy must not match root")
      .code(),
    S3ErrCode::MalformedXml
  );

  // 1,000 <Object> entries parse cleanly in linear single pass without re-scanning full doc.
  let mut big_del =
    String::from(r#"<?xml version="1.0" encoding="UTF-8"?><Delete><Quiet>true</Quiet>"#);
  for idx in 0..1_000_usize {
    big_del.push_str(&format!(
      "<Object><Key>obj-{idx:04}</Key><VersionId>v{idx}</VersionId></Object>"
    ));
  }
  big_del.push_str("</Delete>");
  let parsed = parse_delete_xml(big_del.as_bytes()).expect("1000 delete targets");
  assert!(parsed.quiet);
  assert_eq!(parsed.target_li.len(), 1_000);
  assert_eq!(parsed.target_li[0].key, "obj-0000");
  assert_eq!(parsed.target_li[999].version_id.as_deref(), Some("v999"));

  // Large NotificationConfiguration parses valid entries and rejects trailing TopicConfiguration.
  let mut big_notify = String::from("<NotificationConfiguration>");
  for idx in 0..128_usize {
    big_notify.push_str(&format!(
      "<CloudFunctionConfiguration><Id>r{idx}</Id><CloudFunction>/ops/fn_{idx}</CloudFunction><Event>s3:ObjectCreated:Put</Event></CloudFunctionConfiguration>"
    ));
  }
  let mut bad_notify = big_notify.clone();
  big_notify.push_str("</NotificationConfiguration>");
  bad_notify
    .push_str("<TopicConfiguration><Id>t1</Id></TopicConfiguration></NotificationConfiguration>");

  let ok_notify = parse_notification_xml("bkt", big_notify.as_bytes()).expect("128 notify rules");
  assert_eq!(ok_notify.rule_li.len(), 128);
  assert_eq!(
    parse_notification_xml("bkt", bad_notify.as_bytes())
      .expect_err("TopicConfiguration must reject")
      .code(),
    S3ErrCode::InvalidArgument
  );
}
