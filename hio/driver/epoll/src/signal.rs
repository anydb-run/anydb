#![cfg(all(target_os = "linux", feature = "signal"))]

//! Linux signal watches for the `epoll` driver.
//!
//! The `sigaction` handler, wake-descriptor slots and process-wide registration
//! lock live in [`hio_linux_sys::signal`], so the `io_uring` and `epoll` loops
//! share one disposition per signal. This module only connects that engine to
//! [`EpollDriver`], whose turns latch deliveries around every `epoll_wait`.

use std::rc::Rc;

use hio_linux_sys::signal_driver_impl;

use crate::epoll::EpollDriver;

signal_driver_impl!(EpollDriver, |this| Rc::clone(&this.signal), |this, val| {
  this.signal_armed.set(val)
});
