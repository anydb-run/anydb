use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_type::EngineId;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

fn main() -> Result<(), Box<dyn Error>> {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let (tx, rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut collector = rx.into_collector_with_id(1, 1, EngineId::VALKEY);
    let mut session = Session {
      org: OrgId::new(1),
      resource: DatabaseId::new(101),
      user: UserId::new(42),
      generation: 101,
      db: 0,
      access: Access {
        prefix: b"team:".to_vec(),
        read: true,
        write: true,
        script: true,
        replica: false,
      },
      scripts: Default::default(),
      version: Default::default(),
    };
    let raw =
      b"SET team:x 41\r\nEVAL \"return redis.call('INCR', KEYS[1])\" 1 team:x\r\nGET team:x\r\n";
    let mut out = LocalBufMut::new();
    let stop = AbortSource::new();
    let used = session
      .pipeline(&store, &meter, raw, &mut out, &stop.token())
      .await?;
    assert_eq!(used, raw.len());
    assert_eq!(out.as_slice(), b"+OK\r\n:42\r\n$2\r\n42\r\n");
    meter.flush();
    collector.drain();
    let rows = collector.batch().try_snapshot_dirty_li()?;
    let (_, delta) = rows.first().ok_or("missing usage")?;
    assert_eq!(delta.read_byte, used as u64);
    assert_eq!(delta.write_byte, out.len() as u64);
    Ok(())
  })
}
