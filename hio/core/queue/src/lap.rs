//! Ticket arithmetic of a bounded ring whose tickets skip unused tail positions.
//!
//! A ring of exact capacity `cap` owns a power-of-two slot array `buf_cap >= cap`,
//! so a ticket masks straight to its slot. Tickets advance by one, except that
//! the last live position jumps to position zero of the next lap. One lap then
//! spans `buf_cap` tickets while holding exactly `cap` items, and a slot stamp
//! alone tells whether the ring is full or empty: a producer's fast path never
//! reads the consumer's counter, which keeps every counter on its writer's
//! cache line; only a full-ring slow path re-reads it.

/// Ticket arithmetic shared by the bounded rings.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LapSkip {
  /// Exact logical capacity.
  cap: u64,
  /// `buf_cap - 1`: index bitmask into the power-of-two slot array.
  mask: u64,
  /// `buf_cap - cap`: tickets skipped whenever a lap ends.
  skip: u64,
}

impl LapSkip {
  /// Two slots at least: with a single slot the "full" stamp `pos + 1` would
  /// equal the released stamp `pos + buf_cap`.
  const MIN_BUF_CAP: u64 = 2;

  /// Builds the arithmetic of a ring with exact capacity `cap.max(1)`.
  pub(crate) fn new(cap: usize) -> Self {
    let cap = cap.max(1) as u64;
    let buf_cap = cap.max(Self::MIN_BUF_CAP).next_power_of_two();
    Self {
      cap,
      mask: buf_cap - 1,
      skip: buf_cap - cap,
    }
  }

  /// Exact logical capacity.
  #[inline]
  pub(crate) fn cap(&self) -> u64 {
    self.cap
  }

  /// Tickets one lap spans: the stamp gap between two uses of one slot.
  #[inline]
  pub(crate) fn lap_span(&self) -> u64 {
    self.mask + 1
  }

  /// Physical slot index of `ticket`.
  #[inline]
  pub(crate) fn idx(&self, ticket: u64) -> usize {
    (ticket & self.mask) as usize
  }

  /// The ticket following `ticket`.
  #[inline]
  pub(crate) fn next(&self, ticket: u64) -> u64 {
    // Power-of-two rings leave zero tail gap, so advancing is one increment.
    if self.skip == 0 {
      return ticket.wrapping_add(1);
    }
    // Positions `cap..buf_cap` own no slot, so the last live position wraps
    // straight to position 0 of the next lap.
    let at_lap_end = (ticket & self.mask) + 1 == self.cap;
    ticket.wrapping_add(1 + if at_lap_end { self.skip } else { 0 })
  }

  /// Items queued between the `head` and `tail` tickets.
  ///
  /// Only live positions are ever published as tickets, and a reachable gap
  /// holds at most `cap` items, so comparing slot indices decides the lap
  /// without touching the ticket width. This makes the count identical for the
  /// 32-bit SPSC tickets and the 64-bit turn tickets, and correct across their
  /// wraparound.
  #[inline]
  pub(crate) fn len(&self, head: u64, tail: u64) -> usize {
    let hix = head & self.mask;
    let tix = tail & self.mask;
    let len = if hix < tix {
      tix - hix
    } else if hix > tix {
      self.cap - (hix - tix)
    } else if tail == head {
      0
    } else {
      self.cap
    };
    len as usize
  }
}
