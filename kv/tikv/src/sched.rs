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
