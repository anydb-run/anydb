//! Admission budget that bounds the jobs one loop keeps on the offload worker.

pub(super) use hio_queue::{PermitQuota, PermitWaiter};

/// Jobs one loop keeps in flight on the offload worker.
pub(crate) const INFLIGHT_MAX: usize = 256;

/// Part of [`INFLIGHT_MAX`] reserved for file closes.
pub(super) const CLOSE_INFLIGHT_MAX: usize = 16;

/// Part of [`INFLIGHT_MAX`] the ordinary submit path may use.
pub(super) const JOB_INFLIGHT_MAX: usize = INFLIGHT_MAX - CLOSE_INFLIGHT_MAX;

/// Admission budget one offload job draws on.
#[derive(Clone, Copy)]
pub(super) enum Quota {
  /// Ordinary submission sharing [`JOB_INFLIGHT_MAX`].
  Job,
  /// File close drawing on the reserve of [`CLOSE_INFLIGHT_MAX`].
  #[cfg(feature = "fs")]
  Close,
}
