use std::mem::size_of;

use anydb_worker_spi::{
  BucketBindingSpec, DbBindingSpec, FnPath, HeaderItem, ObjGetOpt, ObjListOpt, ObjOnlyIf,
  ObjPutMode, ObjPutOpt, ObjRange, SqlStmt, SqlVal, TriggerOutcome, WorkerErr, WorkerMethod,
  WorkerQuota, WorkerReq,
};

#[test]
fn worker_err_size_and_fn_path_parsing() {
  assert!(size_of::<WorkerErr>() <= 96);

  let single = FnPath::parse_single(7, "/ops/cert/", Some("etag-1")).unwrap();
  assert_eq!(single.tenant_id, 7);
  assert_eq!(&*single.module, "ops/cert");
  assert_eq!(&*single.sub_path, "/");
  assert_eq!(single.obj_key(), "worker/7/ops/cert/@etag-1");

  let root = FnPath::parse_bundle(7, "ops/cert", "/ops/cert", None).unwrap();
  assert_eq!(&*root.sub_path, "/");
  assert_eq!(root.obj_key(), "worker/7/ops/cert");

  let sub = FnPath::parse_bundle(7, "/ops/cert/", "/ops/cert/dispatch", None).unwrap();
  assert_eq!(&*sub.module, "ops/cert");
  assert_eq!(&*sub.sub_path, "/dispatch");

  assert!(FnPath::parse_bundle(7, "ops/cert", "/ops/cert2/x", None).is_err());
  assert!(FnPath::parse_single(7, "../escape", None).is_err());
  assert!(FnPath::parse_single(7, "   ", None).is_err());
}

#[test]
fn request_quota_and_sql_binding_types() {
  let quota = WorkerQuota::default();
  assert!(quota.max_res_byte > 0);
  assert!(quota.max_redirect > 0);

  let req = WorkerReq {
    method: WorkerMethod::Post,
    url: Box::from("https://example.com/hook"),
    header_li: vec![HeaderItem::new("content-type", "application/json")],
    body: b"{}".to_vec(),
  };
  assert_eq!(req.method.as_str(), "POST");

  let spec = DbBindingSpec {
    binding: Box::from("OPS"),
    tenant_id: 1,
    db_name: Box::from("ops"),
    read_only: false,
  };
  let stmt = SqlStmt::new("SELECT * FROM cert.job WHERE domain_id = $1")
    .with_param_li(vec![SqlVal::I64(42)]);
  assert_eq!(&*spec.binding, "OPS");
  assert_eq!(stmt.param_li.len(), 1);

  let bucket = BucketBindingSpec {
    binding: Box::from("CERTS"),
    tenant_id: 7,
    prefix: Box::from("certs/prod"),
    read_only: false,
  };
  let get_opt = ObjGetOpt {
    range: Some(ObjRange {
      offset: 4,
      length: 12,
    }),
    only_if: Some(ObjOnlyIf {
      etag_matches: Some(99),
      etag_does_not_match: None,
    }),
  };
  let put_opt = ObjPutOpt {
    mode: ObjPutMode::IfAbsent,
    content_type: Some(Box::from("application/pem-certificate-chain")),
    custom_meta: vec![(Box::from("env"), Box::from("prod"))],
  };
  let list_opt = ObjListOpt::default();
  assert_eq!(&*bucket.binding, "CERTS");
  assert!(get_opt.range.is_some());
  assert_eq!(put_opt.mode, ObjPutMode::IfAbsent);
  assert_eq!(list_opt.limit, 1000);
  assert_eq!(TriggerOutcome::Ack, TriggerOutcome::Ack);
}
