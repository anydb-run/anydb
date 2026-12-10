//! Cross-core mesh delivery through the thread-safe producer handle.

use std::{rc::Rc, thread};

use anydb_base::TenantId;
use anydb_valkey_server::{MeshPub, PubSubInbox};
use hio::IoResult;
use hio_sync::Notify;

fn wake() -> IoResult<()> {
  Ok(())
}

fn message() -> MeshPub {
  MeshPub {
    tenant_id: TenantId::new(7),
    is_shard: false,
    channel: b"news".to_vec(),
    payload: b"hi".to_vec(),
  }
}

#[test]
fn mesh_handle_delivers_from_another_thread() {
  let inbox: &'static PubSubInbox = Box::leak(Box::new(
    PubSubInbox::new(Rc::new(Notify::new())).with_remote(wake),
  ));
  let handle = inbox.handle();
  let sent = message();
  thread::scope(|scope| {
    scope.spawn(move || handle.push(sent));
  });
  assert_eq!(inbox.try_pop(), Some(message()));
  assert_eq!(inbox.try_pop(), None);
}

#[test]
fn idle_inbox_reports_an_empty_queue() {
  let inbox = PubSubInbox::new(Rc::new(Notify::new()));
  assert_eq!(inbox.try_pop(), None);
}
