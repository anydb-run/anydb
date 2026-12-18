//! Two independent writers sharing one storage row in a disposable TiKV cluster.
use std::{env, error, process, rc::Rc};

use anydb_base::{
  DatabaseId, EngineKind, KeyspaceLayout, KeyspaceSlot, OrgId, RoleId, TimeoutBudget, UsageSlice,
  UserId,
};
use anydb_kv::{PdClient, TiKvTransport};
use anydb_usage::{
  Error, HOUR_MS, STORAGE_THRESHOLD, StorageObject, StoragePeriod, StorageTransition,
  TiKvUsageStore, UsageOwner, UsagePeriod, UsageStore, channel_with_id,
};
use hio::{Runtime, join};
use hio_sync::AbortSource;

#[test]
#[ignore = "requires a disposable PD and TiKV cluster via ANYDB_TEST_PD"]
fn independent_writer_retry() -> Result<(), String> {
  run().map_err(|err| err.to_string())
}

fn run() -> Result<(), Box<dyn error::Error>> {
  let addr = env::var("ANYDB_TEST_PD")?;
  Runtime::new()?.block_on(async {
    let pd = Rc::new(PdClient::connect(&addr, Default::default()).await?);
    let transport = TiKvTransport::connect_pd(pd, Default::default()).await?;
    let slot = KeyspaceSlot::Engine(EngineKind::Pg);
    let layout = KeyspaceLayout::new(&format!("usage{}", process::id()))?;
    transport.resolve_layout(&layout, &[slot], true).await?;
    let pg = transport.client_for_slot(slot)?;
    let store = TiKvUsageStore::new(pg.clone()).with_engine(EngineKind::Pg, pg);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let owner = UsageOwner {
      engine: EngineKind::Pg,
      org_id: OrgId::new(12),
      db_id: DatabaseId::new(13),
      user_id: None,
    };
    let first = store.writer_epoch().await?;
    let writer = |id, epoch| {
      let (_tx, mut c) = channel_with_id(8, id, epoch);
      let mut slice = UsageSlice::new(owner.engine, id, owner.org_id, owner.db_id, RoleId::new(id));
      slice.user_id = 71;
      slice.cpu_ns = 5_000_123;
      c.ingest(slice);
      c.storage.record(StorageTransition {
        at_ms: 0,
        before: None,
        after: Some(StorageObject {
          owner,
          byte: STORAGE_THRESHOLD,
        }),
      })?;
      c.storage.advance(60_000)?;
      Ok::<_, Error>(c)
    };
    let mut a = writer(1, first)?;
    let mut b = writer(2, first)?;
    let (left, right) = join(
      a.flush(&store, budget, &abort),
      b.flush(&store, budget, &abort),
    )
    .await;
    assert_eq!((left?, right?), (2, 2));
    writer(1, first)?.flush(&store, budget, &abort).await?;
    let cpu = UsagePeriod {
      org_id: owner.org_id,
      engine: owner.engine,
      db_id: owner.db_id,
      begin_hour: 0,
      end_hour: 1,
      confirmed_until_hour: 1,
    };
    let user = Some(UserId::new(71));
    assert_eq!(
      store.cpu_usage(cpu, budget, &abort).await?[&user],
      10_000_246
    );
    let period = StoragePeriod {
      begin_hour: 0,
      end_hour: 25,
      confirmed_until_hour: 25,
      opening_byte: 0,
    };
    let result = store.storage_usage(owner, period, budget, &abort).await?;
    assert_eq!(result.closing_byte, STORAGE_THRESHOLD * 2);
    assert_eq!(
      result.byte_ms,
      u128::from(2 * STORAGE_THRESHOLD * HOUR_MS * 25)
    );
    let share = store.database_usage(cpu, budget, &abort).await?;
    assert_eq!(share.len(), 2);
    assert_eq!(share[&user].cpu_ns, 10_000_246);
    assert_eq!(share[&None].storage.closing_byte, 2 * STORAGE_THRESHOLD);
    assert_eq!(
      share[&None].storage.byte_ms,
      u128::from(2 * STORAGE_THRESHOLD * HOUR_MS)
    );
    let second = store.writer_epoch().await?;
    writer(1, second)?.flush(&store, budget, &abort).await?;
    assert!(matches!(
      writer(1, first)?.flush(&store, budget, &abort).await,
      Err(Error::StaleWriter)
    ));
    writer(1, second)?.flush(&store, budget, &abort).await?;
    let result = store.storage_usage(owner, period, budget, &abort).await?;
    assert_eq!(result.closing_byte, STORAGE_THRESHOLD * 3);
    assert_eq!(
      store.cpu_usage(cpu, budget, &abort).await?[&user],
      15_000_369
    );
    Ok(())
  })
}
