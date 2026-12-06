//! Scheduling classification of storage work.
//!
//! Point reads, lock resolution and commits are foreground OLTP and run in the
//! OLTP scheduling group, while statistics collection and any request that
//! skips the block cache belong to background bulk work. Keeping the two apart
//! stops a long scan from delaying a statement that waits on a point lookup.

use anydb_grpc::sched::SchedClass;
use anydb_kv_proto::coprocessor::REQ_TYPE_ANALYZE;

use crate::usage::is_internal;

/// Classifies one coprocessor dispatch by request type, cache hint and source.
#[inline]
pub(crate) fn copr_class(req_type: i64, not_fill_cache: bool, request_source: &str) -> SchedClass {
  if req_type == REQ_TYPE_ANALYZE || not_fill_cache || is_internal(Some(request_source)) {
    SchedClass::Background
  } else {
    SchedClass::Oltp
  }
}

#[cfg(test)]
mod tests {
  use anydb_grpc::sched::SchedClass;

  use super::*;
  use crate::copr::{REQ_TYPE_ANALYZE, REQ_TYPE_DAG};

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
}
