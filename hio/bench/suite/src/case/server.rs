//! Shutdown of the helper threads that host the loopback servers.
//!
//! A case owns its server thread, so the thread must be gone before the next
//! row starts timing; a thread still closing its sockets while another scene
//! measures would blur both numbers. The wait is bounded because a server can
//! be parked in a blocking accept or receive when its client panicked.

use std::{
  sync::mpsc::channel,
  thread::{self, JoinHandle},
  time::Duration,
};

/// Upper bound of one server thread shutdown.
const JOIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Waits up to [`JOIN_TIMEOUT`] for `join` to finish, then detaches it.
///
/// The join itself runs on a helper thread, because a `JoinHandle` has no
/// timeout of its own. Detaching on timeout keeps a server that never returns
/// from blocking the report; the process exit is what ends it.
pub(crate) fn join_timeout(join: JoinHandle<()>) {
  let (tx, rx) = channel();
  thread::spawn(move || {
    let _ = join.join();
    let _ = tx.send(());
  });
  let _ = rx.recv_timeout(JOIN_TIMEOUT);
}
