use std::error::Error;

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use anydb_usage_worker::UsageBuffer;
use hio_chan::spsc;
use hio_mock::MockRuntime;

fn main() -> Result<(), Box<dyn Error>> {
  let usage = UsageBuffer::default();
  let (tx, rx) = spsc::bounded_async(8);
  usage.set_tx(tx);
  let key = (OrgId::new(1), DatabaseId::new(2), UserId::new(3), 500_000);
  for size in [128, 256] {
    let delta = RawUsageDelta::default().with_io_byte(size, 16);
    let (accepted, due) = usage.record(key, delta);
    assert!(accepted);
    if due {
      usage.flush(None);
    }
  }

  MockRuntime::new()?.block_on(usage.shutdown(None))?;
  let batch = rx.try_recv().expect("pending usage");
  assert_eq!(batch[&key], RawUsageDelta::default().with_io_byte(384, 32));
  Ok(())
}
