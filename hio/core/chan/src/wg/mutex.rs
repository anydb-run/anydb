//! Lock wrapper shared by the wait-group waker lists.

use hio_queue::SpinMutex;

/// Spin mutex used by the wait-group waker lists for short non-blocking critical sections.
pub(super) type WgMutex<T> = SpinMutex<T>;
