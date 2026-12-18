//! Parent-to-child graceful shutdown cascade.

use std::{io, time::Duration};

use anydb_net::Shutdown;
use hio::time::timeout;

#[hio::test]
async fn parent_trigger_fires_the_child() -> io::Result<()> {
  let parent = Shutdown::new();
  let child = parent.child();
  assert!(!child.hit());
  parent.trigger();
  timeout(Duration::from_secs(2), child.wait())
    .await
    .map_err(|_| io::Error::other("child did not observe the parent"))?;
  assert!(child.hit());
  Ok(())
}

#[hio::test]
async fn child_trigger_does_not_reach_the_parent() -> io::Result<()> {
  let parent = Shutdown::new();
  let child = parent.child();
  child.trigger();
  assert!(child.hit());
  assert!(!parent.hit());
  Ok(())
}
