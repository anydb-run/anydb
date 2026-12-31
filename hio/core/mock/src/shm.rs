//! In-memory shared memory region allocator and importer ([`ShmDriver`]).
//!
//! Backed by page-aligned raw heap storage accessed strictly via raw pointers,
//! so multiple [`MockShm`] mappings over the same `raw` handle coexist without
//! mutable slice aliasing under Miri Tree Borrows.

use std::{
  alloc::{Layout, alloc_zeroed, dealloc},
  cell::RefCell,
  io,
  mem::ManuallyDrop,
  ptr::NonNull,
  rc::{Rc, Weak},
};

use hio_trait::{IoResult, ShmDriver, ShmRegion};
use ihash::{Entry, HashMap, HashMapExt};

use crate::{
  driver::{MockDriver, MockInner},
  error::err,
};

/// Page alignment enforced for simulated shared memory regions.
const MOCK_SHM_ALIGN: usize = 4096;

struct SharedBuf {
  ptr: NonNull<u8>,
  layout: Layout,
  len: usize,
}

impl SharedBuf {
  fn new(len: usize) -> IoResult<Self> {
    if len == 0 || len > isize::MAX as usize {
      return Err(err(
        io::ErrorKind::InvalidInput,
        "shared memory region length out of range",
      ));
    }
    let layout = Layout::from_size_align(len, MOCK_SHM_ALIGN).map_err(|_| {
      err(
        io::ErrorKind::InvalidInput,
        "shared memory layout overflowed address space",
      )
    })?;
    // SAFETY: `layout.size() > 0` and alignment is a valid power of two.
    let raw = unsafe { alloc_zeroed(layout) };
    let ptr =
      NonNull::new(raw).ok_or_else(|| err(io::ErrorKind::OutOfMemory, "mock shm alloc failed"))?;
    Ok(Self { ptr, layout, len })
  }
}

impl Drop for SharedBuf {
  fn drop(&mut self) {
    // SAFETY: `self.ptr` was allocated with `self.layout` by `alloc_zeroed`.
    unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
  }
}

/// Owned handle to a simulated shared memory region.
pub struct MockShm {
  id: u64,
  len: usize,
  buf: ManuallyDrop<Rc<SharedBuf>>,
  inner: Weak<RefCell<MockInner>>,
}

impl MockShm {
  /// Returns the transferable mock raw handle identifying this region.
  #[inline]
  pub fn raw_handle(&self) -> u64 {
    self.id
  }
}

impl ShmRegion for MockShm {
  #[inline]
  fn as_ptr(&self) -> *const u8 {
    self.buf.ptr.as_ptr().cast_const()
  }

  #[inline]
  fn as_mut_ptr(&self) -> *mut u8 {
    self.buf.ptr.as_ptr()
  }

  #[inline]
  fn len(&self) -> usize {
    self.len
  }
}

impl Drop for MockShm {
  fn drop(&mut self) {
    // SAFETY: `self.buf` is taken once here in `Drop` and never accessed again.
    let buf = unsafe { ManuallyDrop::take(&mut self.buf) };
    drop(buf);
    if let Some(inner_rc) = self.inner.upgrade() {
      inner_rc.borrow_mut().shm.remove_if_dead(self.id);
    }
  }
}

pub(crate) struct ShmState {
  next_id: u64,
  raw_map: HashMap<u64, Weak<SharedBuf>>,
}

impl ShmState {
  pub(crate) fn new() -> Self {
    Self {
      next_id: 1,
      raw_map: HashMap::new(),
    }
  }

  fn create(&mut self, len: usize, inner: Weak<RefCell<MockInner>>) -> IoResult<MockShm> {
    let buf = Rc::new(SharedBuf::new(len)?);
    let id = loop {
      let cand = self.next_id;
      self.next_id = self.next_id.wrapping_add(1).max(1);
      if let Entry::Vacant(vacant) = self.raw_map.entry(cand) {
        vacant.insert(Rc::downgrade(&buf));
        break cand;
      }
    };
    Ok(MockShm {
      id,
      len,
      buf: ManuallyDrop::new(buf),
      inner,
    })
  }

  fn adopt(&mut self, raw: u64, len: usize, inner: Weak<RefCell<MockInner>>) -> IoResult<MockShm> {
    if len == 0 {
      return Err(err(
        io::ErrorKind::InvalidInput,
        "shared memory adoption length must be non-zero",
      ));
    }
    let Some(weak) = self.raw_map.get(&raw) else {
      return Err(err(
        io::ErrorKind::NotFound,
        "unknown simulated shared memory handle",
      ));
    };
    let Some(buf) = weak.upgrade() else {
      self.raw_map.remove(&raw);
      return Err(err(
        io::ErrorKind::NotFound,
        "simulated shared memory region was already released",
      ));
    };
    if len > buf.len {
      return Err(err(
        io::ErrorKind::InvalidInput,
        "adopted length exceeds underlying shared region size",
      ));
    }
    Ok(MockShm {
      id: raw,
      len,
      buf: ManuallyDrop::new(buf),
      inner,
    })
  }

  fn remove_if_dead(&mut self, id: u64) {
    if let Some(weak) = self.raw_map.get(&id)
      && weak.strong_count() == 0
    {
      self.raw_map.remove(&id);
    }
  }
}

impl ShmDriver for MockDriver {
  type Shm = MockShm;
  type RawHandle = u64;

  fn shm_create(&self, len: usize) -> IoResult<Self::Shm> {
    self
      .inner()
      .borrow_mut()
      .shm
      .create(len, Rc::downgrade(self.inner()))
  }

  unsafe fn shm_from_raw(&self, raw: Self::RawHandle, len: usize) -> IoResult<Self::Shm> {
    self
      .inner()
      .borrow_mut()
      .shm
      .adopt(raw, len, Rc::downgrade(self.inner()))
  }

  fn shm_raw_handle(&self, shm: &Self::Shm) -> Self::RawHandle {
    shm.id
  }
}
