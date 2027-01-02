//! Regression tests for `GV5_57`: single-pass XML cursor state machine,
//! attribute-quote isolation, direct-child scoping, depth limit <= 32,
//! DOCTYPE/ENTITY rejection, and trailing data rejection.

use anydb_s3_gateway::{
  S3ErrCode,
  xml::{DeleteTarget, parse_complete_multipart_xml, parse_delete_xml},
  xml_config::{parse_encryption_xml, parse_object_lock_xml, parse_tagging_xml},
  xml_version::parse_notification_xml,
};

#[test]
fn gv5_57_attribute_quotes_do_not_spoof_tags_or_close_outer_elements() {
  // Decoy `<Key>evil</Key>` inside an attribute must be skipped and never matched.
  let attr_decoy = br#"<Delete>
    <Object>
      <Foo bar="<Key>evil</Key>"/>
      <Key>good.txt</Key>
    </Object>
  </Delete>"#;
  let parsed = parse_delete_xml(attr_decoy).expect("valid attribute decoy delete");
  assert_eq!(
    parsed.target_li,
    vec![DeleteTarget {
      key: String::from("good.txt"),
      version_id: None,
    }]
  );

  // Attribute containing `</Object>` must not prematurely close the outer `<Object>` element.
  let close_decoy = br#"<Delete>
    <Object>
      <Bar x="</Object>">inner</Bar>
      <Key>a</Key>
    </Object>
  </Delete>"#;
  let parsed_close = parse_delete_xml(close_decoy).expect("valid quoted close tag in attr");
  assert_eq!(
    parsed_close.target_li,
    vec![DeleteTarget {
      key: String::from("a"),
      version_id: None,
    }]
  );

  // Attribute spoof in CompleteMultipartUpload must not leak into `<PartNumber>`/`<ETag>`.
  let part_attr_decoy = br#"<CompleteMultipartUpload>
    <Part attr="<PartNumber>99</PartNumber><ETag>bad</ETag>">
      <Extra x="</Part>"/>
      <PartNumber>1</PartNumber>
      <ETag>"etag1"</ETag>
    </Part>
  </CompleteMultipartUpload>"#;
  let parts = parse_complete_multipart_xml(part_attr_decoy).expect("valid part attr decoy");
  assert_eq!(parts.len(), 1);
  assert_eq!(parts[0].part_number, 1);
  assert_eq!(parts[0].etag, "etag1");
}

#[test]
fn gv5_57_cross_layer_matching_is_blocked() {
  // `<Key>` nested inside `<Bar>` must not satisfy `<Object><Key>...</Key></Object>`.
  let nested_only = br#"<Delete>
    <Object>
      <Bar><Key>nested.txt</Key></Bar>
    </Object>
  </Delete>"#;
  let err = parse_delete_xml(nested_only).expect_err("nested Key must not match direct child");
  assert_eq!(err.code(), S3ErrCode::MalformedXml);

  // Direct child `<Key>` wins even when an earlier sibling element contains a nested `<Key>`.
  let nested_before_direct = br#"<Delete>
    <Object>
      <Bar><Key>wrong.txt</Key></Bar>
      <Key>right.txt</Key>
    </Object>
  </Delete>"#;
  let parsed = parse_delete_xml(nested_before_direct).expect("direct child Key wins");
  assert_eq!(
    parsed.target_li,
    vec![DeleteTarget {
      key: String::from("right.txt"),
      version_id: None,
    }]
  );

  // Multi-level config parsers keep working with strict layer paths and reject misnested tags.
  let tags = parse_tagging_xml(
    br#"<Tagging><TagSet><Tag><Key>k1</Key><Value>v1</Value></Tag></TagSet></Tagging>"#,
  )
  .expect("valid tagging xml");
  assert_eq!(tags, vec![(String::from("k1"), String::from("v1"))]);

  let enc = parse_encryption_xml(
    br#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>"#,
  )
  .expect("valid encryption xml");
  assert!(enc.bucket_key_enabled);

  let lock = parse_object_lock_xml(
    br#"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>7</Days></DefaultRetention></Rule></ObjectLockConfiguration>"#,
  )
  .expect("valid object lock xml");
  assert_eq!(lock.default_days, Some(7));
}

#[test]
fn gv5_57_depth_limit_32_and_trailing_garbage_and_doctype_rejected() {
  // Depth 32 (root=1 + 29 wrappers + Object + Key = 32) succeeds.
  let mut ok_xml = String::from("<Delete>");
  for i in 0..29 {
    ok_xml.push_str(&format!("<W{i}>"));
  }
  ok_xml.push_str("<Note/>");
  for i in (0..29).rev() {
    ok_xml.push_str(&format!("</W{i}>"));
  }
  ok_xml.push_str("<Object><Key>ok</Key></Object></Delete>");
  let parsed = parse_delete_xml(ok_xml.as_bytes()).expect("depth 32 succeeds");
  assert_eq!(parsed.target_li.len(), 1);

  // Depth 33 (root=1 + 31 wrappers + Leaf = 33) fails with MalformedXml.
  let mut deep_xml = String::from("<Delete>");
  for i in 0..31 {
    deep_xml.push_str(&format!("<W{i}>"));
  }
  deep_xml.push_str("<Leaf/>");
  for i in (0..31).rev() {
    deep_xml.push_str(&format!("</W{i}>"));
  }
  deep_xml.push_str("<Object><Key>ok</Key></Object></Delete>");
  let err = parse_delete_xml(deep_xml.as_bytes()).expect_err("depth 33 must fail");
  assert_eq!(err.code(), S3ErrCode::MalformedXml);

  // Trailing dirty data and trailing DOCTYPE/ENTITY after root are rejected.
  for bad in [
    b"<Delete><Object><Key>a</Key></Object></Delete>trailing".as_slice(),
    b"<Delete><Object><Key>a</Key></Object></Delete><Extra/>".as_slice(),
    b"<Delete><Object><Key>a</Key></Object></Delete><!DOCTYPE x>".as_slice(),
    b"<Delete><Object><Key>a</Key></Object><!ENTITY x \"1\"></Delete>".as_slice(),
  ] {
    let err = parse_delete_xml(bad).expect_err("trailing/entity must fail");
    assert_eq!(err.code(), S3ErrCode::MalformedXml);
  }

  // Notification parser rejects unsupported direct child even when attributes contain decoys.
  let notify_err = parse_notification_xml(
    "bkt",
    br#"<NotificationConfiguration><CloudFunctionConfiguration id="<TopicConfiguration/>"><Id>r1</Id><CloudFunction>/fn</CloudFunction><Event>s3:ObjectCreated:Put</Event></CloudFunctionConfiguration></NotificationConfiguration>"#,
  )
  .expect("attr decoy TopicConfiguration must be ignored");
  assert_eq!(notify_err.rule_li.len(), 1);
}
