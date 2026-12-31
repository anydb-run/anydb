//! 4KB page allocation and slot addressing for the paged slab.

use alloc::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use core::{mem::offset_of, ptr::NonNull};

use hio_trait::{assert_align, assert_size};

use super::SLOT_PER_PAGE;
use crate::slot::InFlightSlot;

/// One 4KB page of in-flight slots.
///
/// The page starts with its slot array, so the page address is also the address
/// of slot zero and the whole allocation is exactly 4KB.
#[repr(C, align(4096))]
pub struct Page {
  slot_li: [InFlightSlot; SLOT_PER_PAGE],
}

assert_size!(Page, 4096);
assert_align!(Page, 4096);
const _: () = assert!(offset_of!(Page, slot_li) == 0);

/// Allocates one page and initializes every slot with `init_gen`.
///
/// Slots are written through a raw pointer one by one, so no 4KB temporary is
/// ever built on the stack.
pub(super) fn alloc_page(init_gen: u32) -> *mut Page {
  let layout = Layout::new::<Page>();
  // SAFETY: a `Page` is 4KB, so `layout` has a non-zero size, which is the only
  // precondition of `alloc`.
  let raw_ptr = unsafe { alloc(layout) };
  let Some(page_nn) = NonNull::new(raw_ptr) else {
    handle_alloc_error(layout);
  };
  // `NonNull::cast` retypes the aligned allocation without the alignment-raising
  // pointer cast that the allocator's `*mut u8` would otherwise need.
  let page_ptr = page_nn.cast::<Page>().as_ptr();
  let slot_base = page_ptr.cast::<InFlightSlot>();
  for slot_idx in 0..SLOT_PER_PAGE {
    // SAFETY: the fresh allocation owns `SLOT_PER_PAGE` slot-sized places and
    // `slot_idx` stays in range, so this writes one still uninitialized slot.
    unsafe { slot_base.add(slot_idx).write(InFlightSlot::new(init_gen)) };
  }
  page_ptr
}

/// Drops every slot of a page and releases the 4KB allocation.
///
/// # Safety
///
/// `page_ptr` must come from [`alloc_page`] and must not be used afterwards.
pub(super) unsafe fn dealloc_page(page_ptr: *mut Page) {
  let slot_base = page_ptr.cast::<InFlightSlot>();
  for slot_idx in 0..SLOT_PER_PAGE {
    // SAFETY: every slot of a page from `alloc_page` is live, and each one is
    // dropped exactly once by the caller.
    unsafe { slot_base.add(slot_idx).drop_in_place() };
  }
  // SAFETY: `page_ptr` was allocated with the layout of `Page` and is released
  // here once.
  unsafe { dealloc(page_ptr.cast::<u8>(), Layout::new::<Page>()) };
}

/// Returns the address of slot `local_idx` inside `page_ptr`.
///
/// # Safety
///
/// `page_ptr` must address a live page and `local_idx` must stay below
/// [`SLOT_PER_PAGE`].
#[inline]
pub(super) unsafe fn slot_ptr(page_ptr: *mut Page, local_idx: usize) -> *mut InFlightSlot {
  debug_assert!(local_idx < SLOT_PER_PAGE);
  // SAFETY: the page owns `SLOT_PER_PAGE` slots and `local_idx` is in range, so
  // the offset stays inside the allocation. Only a slot pointer is formed here,
  // never a `&Page`, so sibling slots keep independent borrow stacks.
  unsafe { page_ptr.cast::<InFlightSlot>().add(local_idx) }
}
