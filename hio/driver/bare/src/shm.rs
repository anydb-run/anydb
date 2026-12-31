//! Shared memory over the board's reserved physical page pool.
//!
//! The board reserves contiguous pages, maps them directly and returns both the
//! mapped base and the physical address or transfer handle. A
//! [`BareShmRegion`] owns that reservation and returns it through
//! [`BareShmHook::shm_free`] when the handle is dropped, so a region that no
//! task references cannot pin the pool forever.
//!
//! The driver validates the reservation before handing it out: the base must be
//! aligned to at least the requested power-of-two boundary, the region must
//! cover the requested length, and the physical address or transfer handle must
//! be non-zero. A board that returns a shorter, misaligned or unaddressable
//! region is refused with [`BareError::InvalidInput`] and its page is released.

use core::fmt;

use hio_trait::{IoResult, ShmDriver, ShmRegion};

use crate::{
  driver::BareDriver,
  error::BareError,
  hook::{BareShmHook, BareShmPage},
};

/// Default alignment of a reserved shared-memory region.
pub const BARE_SHM_ALIGN: usize = 4096;

/// Largest alignment a caller may request for a reserved region.
pub const BARE_SHM_ALIGN_MAX: usize = 16 * 1024;

/// One mapped shared-memory region owned by a driver.
pub struct BareShmRegion {
  page: BareShmPage,
  len: usize,
  hook: &'static dyn BareShmHook,
}

impl BareShmRegion {
  /// Alignment the board guaranteed for this region.
  #[inline]
  pub fn align(&self) -> usize {
    self.page.align
  }
}

impl ShmRegion for BareShmRegion {
  #[inline]
  fn as_ptr(&self) -> *const u8 {
    self.page.addr.as_ptr().cast_const()
  }

  #[inline]
  fn as_mut_ptr(&self) -> *mut u8 {
    self.page.addr.as_ptr()
  }

  #[inline]
  fn len(&self) -> usize {
    self.len
  }
}

impl fmt::Debug for BareShmRegion {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BareShmRegion")
      .field("phys", &self.page.phys)
      .field("len", &self.len)
      .field("align", &self.page.align)
      .finish()
  }
}

impl Drop for BareShmRegion {
  fn drop(&mut self) {
    self.hook.shm_free(self.page);
  }
}

impl BareDriver {
  /// Reserves a shared region of `len` bytes aligned to `align`.
  ///
  /// `align` must be a power of two between [`BARE_SHM_ALIGN`] and
  /// [`BARE_SHM_ALIGN_MAX`]; the driver enforces it instead of trusting the
  /// board, because a misaligned base cannot back an aligned atomic slot.
  pub fn shm_create_aligned(&self, len: usize, align: usize) -> IoResult<BareShmRegion> {
    let Some(hook) = self.ext_hook().shm else {
      return Err(BareError::Unsupported.into());
    };
    if len == 0
      || !align.is_power_of_two()
      || !(BARE_SHM_ALIGN..=BARE_SHM_ALIGN_MAX).contains(&align)
    {
      return Err(BareError::InvalidInput.into());
    }
    let page = hook.shm_alloc(len, align)?;
    Self::accept_shm_page(hook, page, len, align)
  }

  /// Accepts a reservation only when it honours the requested geometry.
  ///
  /// A refused page is released at once, so a misbehaving board cannot leak
  /// its pool through the driver. A zero `phys` is refused because that value is
  /// the "no handle" sentinel of [`ShmDriver::shm_raw_handle`] and of
  /// [`ShmDriver::shm_from_raw`], so another space could not name the region.
  fn accept_shm_page(
    hook: &'static dyn BareShmHook,
    page: BareShmPage,
    len: usize,
    align: usize,
  ) -> IoResult<BareShmRegion> {
    if page.phys == 0
      || page.align < align
      || !page.align.is_power_of_two()
      || page.len < len
      || !page.addr.as_ptr().addr().is_multiple_of(page.align)
    {
      hook.shm_free(page);
      return Err(BareError::InvalidInput.into());
    }
    Ok(BareShmRegion { page, len, hook })
  }
}

impl ShmDriver for BareDriver {
  type Shm = BareShmRegion;
  type RawHandle = u64;

  fn shm_create(&self, len: usize) -> IoResult<Self::Shm> {
    self.shm_create_aligned(len, BARE_SHM_ALIGN)
  }

  unsafe fn shm_from_raw(&self, raw: Self::RawHandle, len: usize) -> IoResult<Self::Shm> {
    let Some(hook) = self.ext_hook().shm else {
      return Err(BareError::Unsupported.into());
    };
    if raw == 0 || len == 0 {
      return Err(BareError::InvalidInput.into());
    }
    let page = hook.shm_adopt(raw, len, BARE_SHM_ALIGN)?;
    Self::accept_shm_page(hook, page, len, BARE_SHM_ALIGN)
  }

  #[inline]
  fn shm_raw_handle(&self, shm: &Self::Shm) -> Self::RawHandle {
    shm.page.phys
  }
}
