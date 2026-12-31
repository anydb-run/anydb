//! Page-granular reclaim and reuse tests against a live `PageArena`.

use hio_buf::{PageArena, page_byte};

/// Whether this build's kernel can accept a page-reclaim hint; Miri models no
/// hint, so it must report a rejection.
const CAN_DISCARD: bool =
  !cfg!(miri) && cfg!(any(target_os = "linux", target_os = "macos", windows));

/// Whether this build's kernel expects an explicit reuse hint after discard.
const CAN_REUSE: bool = !cfg!(miri) && cfg!(target_os = "macos");

/// `discard_range` only drops whole base pages inside the span and keeps
/// every sub-page edge intact.
#[test]
fn discard_range_trims_sub_page_edges_inward() {
  let page = page_byte();
  let mut arena = PageArena::try_new(3 * page).expect("map three base pages");
  arena.as_mut_slice().fill(0x5A);

  // Ranges that do not enclose any whole page must leave every byte untouched.
  for (off, len) in [(0, page - 1), (1, page - 1), (1, page), (page - 1, page)] {
    assert!(!arena.discard_range(off, len).expect("in bounds"));
  }
  assert!(arena.as_slice().iter().all(|&byte| byte == 0x5A));

  // Spanning `1..2 * page` covers only the middle page `page..2 * page`.
  assert_eq!(
    arena.discard_range(1, 2 * page - 1).expect("in bounds"),
    CAN_DISCARD
  );
  assert!(arena.as_slice()[..page].iter().all(|&byte| byte == 0x5A));
  assert!(
    arena.as_slice()[2 * page..]
      .iter()
      .all(|&byte| byte == 0x5A),
    "trailing sub-page edge must stay intact"
  );
}

/// `reuse_range` rounds outward to whole pages and stays a no-op on zero-length
/// spans.
#[test]
fn reuse_range_rounds_outward_to_whole_base_page() {
  let page = page_byte();
  let mut arena = PageArena::try_new(4 * page).expect("map four base pages");
  arena.as_mut_slice().fill(0x3C);
  let _ = arena.discard_range(0, 4 * page).expect("in bounds");

  assert!(!arena.reuse_range(0, 0).expect("empty span is a no-op"));
  for (off, len) in [(0, 1), (1, page - 1), (1, page), (page - 1, 2 * page)] {
    assert_eq!(arena.reuse_range(off, len).expect("in bounds"), CAN_REUSE);
  }
  arena.as_mut_slice().fill(0xC3);
  assert!(arena.as_slice().iter().all(|&byte| byte == 0xC3));
}
