//! Ring memory mappings.

use hio_posix::err::last_os_err;

use super::*;

/// One owned memory mapping.
///
/// A zero length marks an interior region of another mapping, which its owner
/// releases instead, so no range is ever unmapped twice.
pub(super) struct MapRegion {
  /// First byte of the mapping.
  pub(super) base: *mut c_void,
  /// Bytes mapped, or zero for an interior region.
  pub(super) len: usize,
}

impl Drop for MapRegion {
  fn drop(&mut self) {
    if self.len != 0 {
      // SAFETY: `base` and `len` are exactly the arguments of one successful
      // `mmap`, and no other live region unmaps that range because interior
      // regions carry a zero length.
      unsafe { libc::munmap(self.base, self.len) };
    }
  }
}

/// Maps one anonymous shared region the kernel uses as ring memory.
pub(super) fn map_anon(len: usize) -> IoResult<MapRegion> {
  // SAFETY: an anonymous shared mapping of `len` bytes has no address
  // precondition and returns either a fresh mapping or `MAP_FAILED`.
  let base = unsafe {
    libc::mmap(
      null_mut(),
      len,
      libc::PROT_READ | libc::PROT_WRITE,
      libc::MAP_SHARED | libc::MAP_ANONYMOUS,
      -1,
      0,
    )
  };
  if base == libc::MAP_FAILED {
    return Err(last_os_err());
  }
  Ok(MapRegion { base, len })
}

/// Allocates the SQE and ring regions for `IORING_SETUP_NO_MMAP`.
///
/// Each region is page rounded on its own and every allocation is at least one
/// page, so a combined footprint never fits a single page; the two regions are
/// always mapped separately, exactly as liburing does.
pub(super) fn map_anon_pair(
  sq_entry_cnt: u32,
  cq_entry_cnt: u32,
  no_sqarray: bool,
) -> IoResult<(MapRegion, MapRegion)> {
  let page = page_size();
  let sqe_len = round_up_page(sq_entry_cnt as usize * size_of::<Sqe>(), page);
  let ring_len = round_up_page(
    KRING_SIZE
      + cq_entry_cnt as usize * size_of::<Cqe>()
      + if no_sqarray {
        0
      } else {
        sq_entry_cnt as usize * size_of::<u32>()
      },
    page,
  );
  let sqe_map = map_anon(sqe_len)?;
  let ring_map = map_anon(ring_len)?;
  Ok((sqe_map, ring_map))
}

/// Maps one ring file region.
pub(super) fn map_file(fd: &OwnedFd, len: usize, offset: off_t) -> IoResult<MapRegion> {
  // SAFETY: `fd` is a live ring descriptor and `len`/`offset` describe a region
  // the kernel exposes through this descriptor; the call returns a fresh
  // mapping or `MAP_FAILED`.
  let base = unsafe {
    libc::mmap(
      null_mut(),
      len,
      libc::PROT_READ | libc::PROT_WRITE,
      libc::MAP_SHARED | libc::MAP_POPULATE,
      fd.as_raw_fd(),
      offset,
    )
  };
  if base == libc::MAP_FAILED {
    return Err(last_os_err());
  }
  Ok(MapRegion { base, len })
}

/// Keeps ring memory out of a forked child, best effort.
pub(super) fn dont_fork(region: &MapRegion) {
  if region.len == 0 {
    return;
  }
  // SAFETY: `region` describes a live mapping owned by this ring for the
  // duration of the call.
  unsafe { libc::madvise(region.base, region.len, libc::MADV_DONTFORK) };
}
