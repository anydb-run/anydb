//! Page-size and alignment tests via the public host helpers.

use hio_buf::{ALIGN_4K, io_align, page_byte, page_round_down, page_round_up};

/// Live host helpers stay consistent with the probed base page size.
#[test]
fn live_page_helpers_match_host_page() {
  let page = page_byte();
  assert!(page.is_power_of_two());
  assert!(page >= ALIGN_4K);
  assert_eq!(io_align(), page.max(ALIGN_4K));

  assert_eq!(page_round_up(0), 0);
  assert_eq!(page_round_up(1), page);
  assert_eq!(page_round_up(page - 1), page);
  assert_eq!(page_round_up(page), page);
  assert_eq!(page_round_up(page + 1), 2 * page);
  assert_eq!(page_round_up(3 * page - 1), 3 * page);

  assert_eq!(page_round_down(0), 0);
  assert_eq!(page_round_down(1), 0);
  assert_eq!(page_round_down(page - 1), 0);
  assert_eq!(page_round_down(page), page);
  assert_eq!(page_round_down(page + 1), page);
  assert_eq!(page_round_down(3 * page - 1), 2 * page);
}

/// Rounding an unrepresentable length saturates instead of wrapping.
#[test]
fn page_round_up_saturates() {
  assert_eq!(page_round_up(usize::MAX), usize::MAX);
}
