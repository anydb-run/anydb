#![cfg(all(target_os = "linux", feature = "signal"))]

//! Linux signal watches for the `io_uring` driver.
//!
//! The `sigaction` handler, wake-descriptor slots and process-wide registration
//! lock live in [`hio_linux_sys::signal`], so the `io_uring` and `epoll` loops
//! share one disposition per signal. This module only connects that engine to
//! [`UringDriver`].

use std::rc::Rc;

use hio_linux_sys::signal_driver_impl;

use crate::uring::UringDriver;

signal_driver_impl!(
  UringDriver,
  |this| Rc::clone(&this.inner.borrow().signal),
  |this, val| this.inner.borrow_mut().signal_armed = val
);
