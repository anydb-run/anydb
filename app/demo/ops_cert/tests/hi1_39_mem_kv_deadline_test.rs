use core::time::Duration;

use anydb_demo_ops_cert::mem_kv::MemKvStore;
use anydb_spi_kv::{KvErr, KvStore, deadline_ms_to_ns};
use anydb_spi_type::DeadlineMs;
use hio::{Runtime, ctrl::ExecClock};
use hio_exec::{sleep, try_now_ms};

#[test]
fn expired_positive_deadline_is_rejected() -> Result<(), String> {
  let io = Runtime::new().map_err(|e| e.to_string())?;
  io.block_on(Box::pin(async {
    sleep(Duration::from_millis(2)).await;
    let now_ms = try_now_ms().map_err(|e| format!("{e:?}"))?;
    let expired = DeadlineMs::new(now_ms.max(2) - 1);
    let store = MemKvStore::new(1);
    assert_eq!(
      KvStore::begin(&store, Some(expired)).await.err(),
      Some(KvErr::LockTimeout)
    );
    assert_eq!(
      deadline_ms_to_ns(Some(expired), &ExecClock),
      Err(KvErr::LockTimeout)
    );
    Ok::<(), String>(())
  }))
}
