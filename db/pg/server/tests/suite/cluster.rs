//! Node-level cluster listener construction hooks.

use anydb_pg_server::{
  Result, Server,
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
};
use support::{auth::MockAuth, harness::cfg, repl::MockRepl, session::MockSession};

use crate::support;

/// Listener used by the custom hook of this test.
struct TestListener;

impl NotifyListenerSpi for TestListener {
  async fn poll(&mut self) -> Result<()> {
    Ok(())
  }
}

impl CancelListenerSpi for TestListener {
  async fn poll(&mut self) -> Result<()> {
    Ok(())
  }
}

/// Hook that wires one listener of each kind.
struct TestHook;

impl ClusterHookSpi for TestHook {
  type Notify = TestListener;
  type Cancel = TestListener;

  fn notify_listener(&mut self) -> Option<Self::Notify> {
    Some(TestListener)
  }

  fn cancel_listener(&mut self) -> Option<Self::Cancel> {
    Some(TestListener)
  }
}

#[test]
fn standalone_server_builds_no_cluster_listener() {
  let mut server =
    Server::<MockSession, MockRepl, MockAuth>::new(cfg(false), MockAuth::new(), None)
      .expect("server");
  assert!(server.build_notify_listener().is_none());
  assert!(server.build_cancel_listener().is_none());
}

#[test]
fn custom_hook_builds_both_listeners() {
  let mut server =
    Server::<MockSession, MockRepl, MockAuth>::new(cfg(false), MockAuth::new(), None)
      .expect("server")
      .with_cluster_hook(TestHook);
  assert!(server.build_notify_listener().is_some());
  assert!(server.build_cancel_listener().is_some());
}
