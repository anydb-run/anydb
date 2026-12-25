use anydb_spi_type::TenantId;
use anydb_spi_worker::{FnPath, WorkerErr};

#[test]
fn fn_path_parsing_accepts_valid_and_rejects_escape() {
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

  assert!(matches!(
    FnPath::parse_bundle(tid, "ops/cert", "/ops/cert2/x", None),
    Err(WorkerErr::InvalidPath(_))
  ));
  assert!(matches!(
    FnPath::parse_single(tid, "../escape", None),
    Err(WorkerErr::InvalidPath(_))
  ));
  assert!(matches!(
    FnPath::parse_single(tid, "   ", None),
    Err(WorkerErr::InvalidPath(_))
  ));
}
