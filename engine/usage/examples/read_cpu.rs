//! Read a closed CPU period from an existing deployment as a trusted service.
//! Supply the confirmed boundary from the source, never from the local clock.
use std::{
  env, error,
  io::{Write, stdout},
  rc::Rc,
};

use anydb_base::{DatabaseId, EngineKind, KeyspaceLayout, KeyspaceSlot, OrgId, TimeoutBudget};
use anydb_kv::{PdClient, TiKvTransport};
use anydb_usage::{TiKvUsageStore, UsagePeriod};
use hio::Runtime;
use hio_sync::AbortSource;

fn main() -> Result<(), Box<dyn error::Error>> {
  let pd = env::var("ANYDB_TEST_PD")?;
  let layout = KeyspaceLayout::new(&env::var("ANYDB_TEST_PREFIX")?)?;
  let engine = match env::var("ENGINE")?.as_str() {
    "pg" => EngineKind::Pg,
    "valkey" => EngineKind::Valkey,
    _ => return Err("expected pg or valkey".into()),
  };
  let period = UsagePeriod {
    org_id: OrgId::new(env::var("ORG_ID")?.parse()?),
    engine,
    db_id: DatabaseId::new(env::var("DB_ID")?.parse()?),
    begin_hour: env::var("BEGIN_HOUR")?.parse()?,
    end_hour: env::var("END_HOUR")?.parse()?,
    confirmed_until_hour: env::var("CONFIRMED_UNTIL_HOUR")?.parse()?,
  };
  Runtime::new()?.block_on(async {
    let pd = Rc::new(PdClient::connect(&pd, Default::default()).await?);
    let transport = TiKvTransport::connect_pd(pd, Default::default()).await?;
    let slot = KeyspaceSlot::Engine(engine);
    transport
      .resolve_layout(&layout, &[KeyspaceSlot::Sys, slot], false)
      .await?;
    let store = TiKvUsageStore::new(transport.client_for_slot(KeyspaceSlot::Sys)?)
      .with_engine(engine, transport.client_for_slot(slot)?);
    let abort = AbortSource::new();
    let mut source_li = store
      .source_progress(engine, TimeoutBudget::empty(), &abort.token())
      .await?;
    let usage = store
      .cpu_usage(period, TimeoutBudget::empty(), &abort.token())
      .await?;
    source_li.sort_unstable_by_key(|source| source.node_id);
    let mut out = stdout().lock();
    for source in source_li {
      writeln!(
        out,
        "source {} {:?} epoch={} seq={} chunks={}/{}",
        source.node_id,
        source.progress,
        source.boot_epoch,
        source.seq,
        source.committed_chunk_cnt(),
        source.chunk_cnt,
      )?;
    }
    for (user, ns) in usage {
      writeln!(out, "{} {ns}", user.map_or(0, |id| id.get()))?;
    }
    Ok(())
  })
}
