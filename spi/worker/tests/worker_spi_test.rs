use anydb_spi_type::TenantId;
use std::mem::size_of;

use anydb_spi_obj::{PutCond, RangeSpec};

use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, EmailBindingSpec, EmailBlobRef, ErrorRecord, FnPath,
  HeaderItem, InboundEmailAction, InboundEmailEvent, ObjGetOpt, ObjOnlyIf, ObjPutOpt,
  WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerErr, WorkerQuota,
};
use hlc_clock::HlcTs;

#[test]
fn worker_err_size_and_fn_path_parsing() {
  assert!(size_of::<WorkerErr>() <= 24);

  let tid = TenantId::new(7).unwrap();
  let single = FnPath::parse_single(tid, "/ops/cert/", Some("etag-1")).unwrap();
  assert_eq!(single.tenant_id, tid);
  assert_eq!(&*single.module, "ops/cert");
  assert_eq!(&*single.sub_path, "/");
  assert_eq!(single.obj_key(), "worker/7/ops/cert/@etag-1");

  let root = FnPath::parse_bundle(tid, "ops/cert", "/ops/cert", None).unwrap();
  assert_eq!(&*root.sub_path, "/");
  assert_eq!(root.obj_key(), "worker/7/ops/cert");

  let sub = FnPath::parse_bundle(tid, "/ops/cert/", "/ops/cert/dispatch", None).unwrap();
  assert_eq!(&*sub.module, "ops/cert");
  assert_eq!(&*sub.sub_path, "/dispatch");

  assert!(FnPath::parse_bundle(tid, "ops/cert", "/ops/cert2/x", None).is_err());
  assert!(FnPath::parse_single(tid, "../escape", None).is_err());
  assert!(FnPath::parse_single(tid, "   ", None).is_err());
}

#[test]
fn bundle_bindings_and_types_exercise_spi_obj_reuse() {
  let tid = TenantId::new(7).unwrap();
  let range = RangeSpec { off: 4, len: 12 };
  let get_opt = ObjGetOpt {
    range: Some(range),
    only_if: Some(ObjOnlyIf {
      etag_matches: Some(9),
      etag_does_not_match: None,
    }),
  };
  assert_eq!(get_opt.range.unwrap().len, 12);

  let put_opt = ObjPutOpt {
    cond: PutCond::if_absent(),
    content_type: Some(Box::from("application/wasm")),
    custom_meta: vec![(Box::from("k"), Box::from("v"))],
  };
  assert_eq!(put_opt.cond, PutCond::if_absent());

  let bundle = WorkerBundle {
    path: FnPath::parse_single(tid, "ops/cert", Some("v1")).unwrap(),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: vec![WorkerChunk {
      path: Box::from("index.js"),
      kind: WorkerChunkKind::Esm,
      data: vec![b'a'; 2048],
    }],
    db_binding_li: vec![DbBindingSpec {
      binding: Box::from("OPS"),
      tenant_id: tid,
      db_name: Box::from("ops"),
      read_only: false,
    }],
    bucket_binding_li: vec![BucketBindingSpec {
      binding: Box::from("CERTS"),
      tenant_id: tid,
      prefix: Box::from("cert/"),
      read_only: false,
    }],
    email_binding_li: vec![EmailBindingSpec {
      binding: Box::from("MAIL"),
      allow_domain_li: vec![Box::from("example.com")],
      max_send_per_call: 2,
    }],
    env_var_li: vec![(Box::from("ENV"), Box::from("prod"))],
    quota: WorkerQuota::default(),
  };
  assert_eq!(bundle.estimated_weight_byte(), 4096);

  let event = InboundEmailEvent {
    tenant_id: tid,
    message_id: 1,
    from: Box::from("a@example.com"),
    to: Box::from("b@example.com"),
    header_li: vec![HeaderItem::new("x-test", "1")],
    raw_size_byte: 4,
    blob: EmailBlobRef {
      tenant_id: tid,
      account_id: 2,
      message_id: 1,
      object_key: Box::from("mail/raw"),
      len: 4,
    },
    trace_id: 9,
    hop_depth: 0,
  };
  assert_eq!(event.tenant_id, event.blob.tenant_id);

  let err_rec = ErrorRecord {
    event_id: 1,
    tenant_id: tid,
    target_path: Box::from("ops/cert"),
    err_code: Box::from("ERR"),
    err_msg: Box::from("boom"),
    ts: HlcTs::new(10, 0),
    attempt: 1,
  };
  assert_eq!(err_rec.tenant_id, tid);
  let _ = InboundEmailAction::Accept;
}
