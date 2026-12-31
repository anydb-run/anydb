use std::time::Duration;

use super::*;

impl WinDriver {
  /// Whether a file open runs on the loop thread.
  #[inline]
  pub(super) fn open_inline_now(&self) -> bool {
    let inner = self.inner().borrow();
    inner.cfg.inline_open && inner.open_inline_armed.get() && !inner.open_inline_off.get()
  }

  /// Whether offload opens still need timing samples to arm or monitor inline open.
  #[inline]
  pub(super) fn open_time_needed(&self) -> bool {
    let inner = self.inner().borrow();
    inner.cfg.inline_open && !inner.open_inline_off.get()
  }

  /// Records how long one file open took.
  ///
  /// A fast open through the worker arms the inline path, because a lookup that
  /// answered that quickly is a local one. Once armed, [`SLOW_OPEN_STREAK`]
  /// consecutive slow opens retire it for the rest of the loop's life, which is
  /// what a share that starts answering late looks like. The loop therefore
  /// never runs an open inline before one open has already come back fast, so a
  /// path that blocks for a whole redirector timeout cannot stall it.
  pub(super) fn note_open_time(&self, elapsed: Duration) {
    let inner = self.inner().borrow();
    let fast = elapsed <= INLINE_OPEN_SLOW;
    if !inner.open_inline_armed.get() {
      inner.open_inline_armed.set(fast);
      return;
    }
    if fast {
      inner.open_slow_streak.set(0);
      return;
    }
    let streak = inner.open_slow_streak.get().saturating_add(1);
    inner.open_slow_streak.set(streak);
    if streak >= SLOW_OPEN_STREAK {
      inner.open_inline_off.set(true);
    }
  }
}
