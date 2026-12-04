//! Classification of coprocessor work into OLTP and background groups.

use anydb_grpc::sched::SchedClass;
use anydb_kv::{REQ_TYPE_ANALYZE, REQ_TYPE_DAG, copr_class};

#[test]
fn point_and_bulk_coprocessor_work_split_by_class() {
  assert_eq!(
    copr_class(REQ_TYPE_DAG, false, "external"),
    SchedClass::Oltp
  );
  assert_eq!(
    copr_class(REQ_TYPE_ANALYZE, false, "external"),
    SchedClass::Background
  );
  assert_eq!(
    copr_class(REQ_TYPE_DAG, true, "external"),
    SchedClass::Background
  );
  assert_eq!(
    copr_class(REQ_TYPE_DAG, false, "internal_stats"),
    SchedClass::Background
  );
}
