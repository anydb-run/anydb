//! Per-core wake inbox over the shared mesh queue.

use std::{io, time::Duration};

use anydb_net::CoreInbox;
use hio::{
  spawn_local,
  time::{sleep, timeout},
};

#[hio::test]
async fn sender_wakes_the_owner() -> io::Result<()> {
  let mut inbox = CoreInbox::<u32>::new();
  let tx = inbox.sender();
  spawn_local(async move {
    sleep(Duration::from_millis(5)).await;
    let _ = tx.send(7);
  });
  let val = timeout(Duration::from_secs(2), inbox.recv())
    .await
    .map_err(|_| io::Error::other("inbox did not wake"))?;
  assert_eq!(val, Some(7));
  Ok(())
}

#[hio::test]
async fn drain_batch_reports_every_queued_value() -> io::Result<()> {
  let mut inbox = CoreInbox::<u8>::new();
  let tx = inbox.sender();
  for value in 0..4 {
    assert!(tx.send(value).is_ok());
  }
  let mut got = Vec::new();
  let cnt = inbox.drain_async(8, |value| got.push(value)).await;
  assert_eq!(cnt, 4);
  assert_eq!(got, vec![0, 1, 2, 3]);
  assert!(inbox.try_pop().is_none());
  Ok(())
}
