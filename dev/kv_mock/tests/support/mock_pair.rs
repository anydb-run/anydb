//! Mock socket pair shared by every transport integration test.

use std::rc::Rc;

use hio::MockRuntime;
use hio_trait::IoResult;

#[path = "mock_io.rs"]
mod io;
pub use io::MockIo;

/// Builds one in-memory socket pair wrapped as mock I/O endpoints.
///
/// # Errors
///
/// Returns the driver pair failure.
pub fn mock_pair(rt: &MockRuntime) -> IoResult<(MockIo, MockIo)> {
  let (a, b) = rt.driver().tcp_pair()?;
  let drv = Rc::clone(rt.driver());
  Ok((
    MockIo {
      drv: Rc::clone(&drv),
      sock: Rc::new(a),
    },
    MockIo {
      drv,
      sock: Rc::new(b),
    },
  ))
}
