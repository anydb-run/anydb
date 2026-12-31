//! Volume record every `mac` backend reads its geometry from.
//!
//! Both the mount watcher and the bulk directory layer answer `VolumeInfo` from
//! one `statfs` result, so the field mapping lives here instead of being spelled
//! out twice. Every field is the kernel's own answer: a file system that reports
//! no preferred block size reports zero, exactly as Linux passes it through, and
//! no consumer divides by the value.

use core::ffi::CStr;

use hio_trait::VolumeInfo;
use libc::{_PC_CASE_SENSITIVE, pathconf, statfs};

/// Builds the volume record from one `statfs` answer.
///
/// `cpath` is the path the geometry belongs to: the queried path for
/// `FsExtDriver::fs_volume_info`, the mount point for a snapshot entry, whose
/// case sensitivity is the one a caller will observe.
pub(crate) fn volume_info_of(st: &statfs, cpath: &CStr) -> VolumeInfo {
  // SAFETY: `cpath` is NUL-terminated and only read by the call.
  let pc = unsafe { pathconf(cpath.as_ptr(), _PC_CASE_SENSITIVE) };
  let block_size = u64::from(st.f_bsize);
  VolumeInfo {
    case_insensitive: pc == 0,
    block_size,
    total_byte: st.f_blocks.saturating_mul(block_size),
    avail_byte: st.f_bavail.saturating_mul(block_size),
  }
}
