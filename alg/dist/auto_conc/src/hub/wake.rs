//! Waker flush helper.

use std::task::Waker;

#[inline]
pub(in crate::hub) fn wake_all(wake_li: Vec<Waker>) {
  for w in wake_li {
    w.wake();
  }
}
