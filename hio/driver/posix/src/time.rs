//! Nanosecond constants shared by every backend.

pub(crate) use hio_trait::NS_PER_SEC;

/// Nanoseconds in one millisecond.
pub const NS_PER_MS: u128 = 1_000_000;

/// Largest second count the kernel can widen into an s64 nanosecond ktime.
///
/// Kernel timers compute `tv_sec * 10^9 + tv_nsec` as an s64, so the bound
/// leaves room for the largest nanosecond remainder: clamping `tv_sec` alone
/// would still let `Duration::MAX` overflow by its `999_999_999` nanoseconds.
/// A second count past this bound would wrap into a negative timeout that
/// expires immediately and turns the caller's wait into a busy loop.
pub const MAX_KTIME_SEC: u64 = (i64::MAX as u64 - (NS_PER_SEC - 1)) / NS_PER_SEC;

// The worst case `MAX_KTIME_SEC * 10^9 + 999_999_999` must stay inside an s64.
const _: () = assert!(MAX_KTIME_SEC * NS_PER_SEC + (NS_PER_SEC - 1) <= i64::MAX as u64);
