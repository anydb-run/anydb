//! Regression tests for `GV11_27` (fail-closed NUL/control-byte rejection in worker binding
//! validation) and `CG1_12` (canonical `valkey_wire` binary RPC frame codec & limits).

use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, EmailBindingSpec, ValkeyBindingSpec, ValkeyCmd, ValkeyValue,
  WorkerBindingSpec, WorkerErr, validate_binding_specs, validate_valkey_binding_spec,
  valkey_wire::{
    MAX_VALKEY_OUTPUT_BYTES, VALKEY_MAX_DEPTH, VALKEY_TAG_ARRAY, VALKEY_TAG_BOOL_FALSE,
    VALKEY_TAG_BOOL_TRUE, VALKEY_TAG_BULK, VALKEY_TAG_DOUBLE, VALKEY_TAG_ERROR, VALKEY_TAG_INT,
    VALKEY_TAG_MAP, VALKEY_TAG_NULL, VALKEY_TAG_NULL_ARRAY, VALKEY_TAG_SIMPLE, ValkeyReqCmdIter,
    decode_valkey_raw_cmds, encode_valkey_raw_replies, validate_valkey_req_frame,
  },
};

fn encode_req(cmds: &[&[&[u8]]]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(cmds.len() as u32).to_le_bytes());
  for argv in cmds {
    out.extend_from_slice(&(argv.len() as u32).to_le_bytes());
    for arg in *argv {
      out.extend_from_slice(&(arg.len() as u32).to_le_bytes());
      out.extend_from_slice(arg);
    }
  }
  out
}

#[test]
fn gv11_27_valkey_and_binding_specs_reject_nul_and_control_bytes() {
  let tid = TenantId::new(7).expect("tenant");

  let good_vk = ValkeyBindingSpec {
    binding: Box::from("CACHE"),
    tenant_id: tid,
    db: 0,
    prefix: Box::from("app:"),
    read_only: false,
    allow_script: false,
  };
  assert!(validate_valkey_binding_spec(&good_vk).is_ok());

  let bad_prefix_nul = ValkeyBindingSpec {
    prefix: Box::from("app:\0"),
    ..good_vk.clone()
  };
  assert!(matches!(
    validate_valkey_binding_spec(&bad_prefix_nul),
    Err(WorkerErr::Bundle(_))
  ));
  assert!(matches!(
    validate_binding_specs(tid, &[WorkerBindingSpec::Valkey(bad_prefix_nul)]),
    Err(WorkerErr::Bundle(_))
  ));

  let bad_prefix_ctrl = ValkeyBindingSpec {
    prefix: Box::from("app:\n"),
    ..good_vk.clone()
  };
  assert!(matches!(
    validate_valkey_binding_spec(&bad_prefix_ctrl),
    Err(WorkerErr::Bundle(_))
  ));

  let bad_binding_nul = ValkeyBindingSpec {
    binding: Box::from("CACHE\0X"),
    ..good_vk
  };
  assert!(matches!(
    validate_valkey_binding_spec(&bad_binding_nul),
    Err(WorkerErr::Bundle(_))
  ));

  let bad_sql_db = WorkerBindingSpec::Sql(DbBindingSpec {
    binding: Box::from("DB"),
    tenant_id: tid,
    db_name: Box::from("prod\0db"),
    read_only: false,
  });
  assert!(matches!(
    validate_binding_specs(tid, &[bad_sql_db]),
    Err(WorkerErr::Bundle(_))
  ));

  let bad_bucket = WorkerBindingSpec::Bucket(BucketBindingSpec {
    binding: Box::from("ASSETS"),
    tenant_id: tid,
    prefix: Box::from("dir\0"),
    read_only: false,
    jurisdiction: Default::default(),
    location_hint: Default::default(),
    default_consistency: Default::default(),
  });
  assert!(matches!(
    validate_binding_specs(tid, &[bad_bucket]),
    Err(WorkerErr::Bundle(_))
  ));

  let bad_email_domain = WorkerBindingSpec::Email {
    tenant_id: tid,
    spec: EmailBindingSpec {
      binding: Box::from("MAIL"),
      allow_domain_li: vec![Box::from("example.com\0")],
      max_send_per_call: 5,
    },
  };
  assert!(matches!(
    validate_binding_specs(tid, &[bad_email_domain]),
    Err(WorkerErr::Bundle(_))
  ));
}

#[test]
fn cg1_12_valkey_wire_validates_bounds_and_roundtrips_zero_copy() {
  let req = encode_req(&[&[b"SET", b"app:k", b"v"], &[b"GET", b"app:k"]]);
  let cnt = validate_valkey_req_frame(&req).expect("valid req");
  assert_eq!(cnt, 2);

  let borrowed: Vec<Vec<&[u8]>> = ValkeyReqCmdIter::new(&req, cnt)
    .map(Iterator::collect)
    .collect();
  assert_eq!(
    borrowed,
    vec![
      vec![&b"SET"[..], &b"app:k"[..], &b"v"[..]],
      vec![&b"GET"[..], &b"app:k"[..]]
    ]
  );
  assert_eq!(
    decode_valkey_raw_cmds(&req).expect("owned cmds"),
    vec![
      ValkeyCmd::from_strs(&["SET", "app:k", "v"]),
      ValkeyCmd::from_strs(&["GET", "app:k"]),
    ]
  );

  // Empty command name, trailing garbage bytes, and zero command count fail closed.
  let empty_cmd = encode_req(&[&[b""]]);
  assert!(validate_valkey_req_frame(&empty_cmd).is_err());

  let mut trailing = req.clone();
  trailing.push(0xAA);
  assert!(validate_valkey_req_frame(&trailing).is_err());

  assert!(validate_valkey_req_frame(&0_u32.to_le_bytes()).is_err());
  assert!(validate_valkey_req_frame(&4097_u32.to_le_bytes()).is_err());

  // Depth = VALKEY_MAX_DEPTH succeeds; depth = VALKEY_MAX_DEPTH + 1 fails.
  let mut ok_nested = ValkeyValue::Integer(7);
  for _ in 0..VALKEY_MAX_DEPTH {
    ok_nested = ValkeyValue::Array(vec![ok_nested]);
  }
  let mut out = Vec::new();
  encode_valkey_raw_replies(&mut out, &[ok_nested]).expect("max depth allowed");
  assert_eq!(out[4], VALKEY_TAG_ARRAY);

  let mut too_deep = ValkeyValue::Integer(7);
  for _ in 0..=VALKEY_MAX_DEPTH {
    too_deep = ValkeyValue::Array(vec![too_deep]);
  }
  assert!(encode_valkey_raw_replies(&mut out, &[too_deep]).is_err());
  assert!(out.is_empty());

  // Output exceeding 16 MiB fails with BodyTooLarge and clears partial output.
  let big_bulk = ValkeyValue::Bulk(vec![b'x'; MAX_VALKEY_OUTPUT_BYTES]);
  let err = encode_valkey_raw_replies(&mut out, &[big_bulk]).expect_err("oversize must fail");
  assert!(matches!(
    err,
    WorkerErr::BodyTooLarge {
      limit: MAX_VALKEY_OUTPUT_BYTES
    }
  ));
  assert!(out.is_empty());

  // All reply tag constants encode cleanly.
  let all_tags = [
    ValkeyValue::Null,
    ValkeyValue::Bool(false),
    ValkeyValue::Bool(true),
    ValkeyValue::Integer(-42),
    ValkeyValue::Double(2.5),
    ValkeyValue::Simple(b"OK".to_vec()),
    ValkeyValue::Bulk(b"data".to_vec()),
    ValkeyValue::Error(b"ERR".to_vec()),
    ValkeyValue::Array(vec![ValkeyValue::NullArray]),
    ValkeyValue::Map(vec![(
      ValkeyValue::Simple(b"k".to_vec()),
      ValkeyValue::Integer(1),
    )]),
  ];
  encode_valkey_raw_replies(&mut out, &all_tags).expect("encode all tags");
  assert_eq!(&out[..4], &10_u32.to_le_bytes());
  assert_eq!(out[4], VALKEY_TAG_NULL);
  assert_eq!(out[5], VALKEY_TAG_BOOL_FALSE);
  assert_eq!(out[6], VALKEY_TAG_BOOL_TRUE);
  assert_eq!(out[7], VALKEY_TAG_INT);
  // Check remaining tag constants are distinct and in expected order.
  assert_eq!(
    [
      VALKEY_TAG_DOUBLE,
      VALKEY_TAG_SIMPLE,
      VALKEY_TAG_BULK,
      VALKEY_TAG_ERROR,
      VALKEY_TAG_ARRAY,
      VALKEY_TAG_MAP,
      VALKEY_TAG_NULL_ARRAY,
    ],
    [4, 5, 6, 7, 8, 9, 10]
  );
}
