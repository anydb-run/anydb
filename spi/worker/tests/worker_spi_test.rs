use anydb_spi_type::{Jurisdiction, LocationHint, ReadConsistency, TenantId};
use anydb_spi_worker::{BucketBindingSpec, FnPath, ObjOnlyIf, WorkerErr};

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

#[test]
fn bucket_binding_and_only_if_carry_locality_and_time_bounds() {
  let tid = TenantId::new(9).unwrap();
  let binding = BucketBindingSpec {
    binding: Box::from("ASSETS"),
    tenant_id: tid,
    prefix: Box::from("eu-assets"),
    read_only: false,
    jurisdiction: Jurisdiction::Eu,
    location_hint: LocationHint::Weur,
    default_consistency: ReadConsistency::BoundedStaleness { max_stale_ms: 250 },
  };
  assert_eq!(binding.jurisdiction, Jurisdiction::Eu);
  assert_eq!(binding.location_hint, LocationHint::Weur);
  assert_eq!(
    binding.default_consistency,
    ReadConsistency::BoundedStaleness { max_stale_ms: 250 }
  );

  let default_cond = ObjOnlyIf::default();
  assert_eq!(default_cond.etag_matches, None);
  assert_eq!(default_cond.etag_does_not_match, None);
  assert_eq!(default_cond.uploaded_before_ms, None);
  assert_eq!(default_cond.uploaded_after_ms, None);

  let bounded_cond = ObjOnlyIf {
    etag_matches: Some(42),
    uploaded_before_ms: Some(2_000),
    uploaded_after_ms: Some(1_000),
    ..ObjOnlyIf::default()
  };
  assert_eq!(bounded_cond.etag_matches, Some(42));
  assert_eq!(bounded_cond.etag_does_not_match, None);
  assert_eq!(bounded_cond.uploaded_before_ms, Some(2_000));
  assert_eq!(bounded_cond.uploaded_after_ms, Some(1_000));
}
