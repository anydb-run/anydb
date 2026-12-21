//! Live TiKV 9 `EventFeedV2` ordering and anti-loop check.
//!
//! The test is declared `#[ignore]` so the default `cargo test` run stays
//! hermetic; an explicit run without `ANYDB_TIKV_PD` fails immediately instead
//! of skipping.

#![recursion_limit = "256"]

use std::{
  env, error, io, process,
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{EngineKind, KeyspaceLayout, KeyspaceSlot, TimeoutBudget, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_grpc::H2Cfg;
use anydb_kv::{PdClient, TiKvClient, TiKvTransport, TxnCfg};
use hio::{Runtime, time::timeout};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Deletes the keys written by one live run so the cluster keeps no test rows.
async fn delete_keys(client: &TiKvClient, key_li: &[&[u8]]) -> TestResult {
  let mut txn = client
    .begin_txn(TxnCfg::new(), TimeoutBudget::empty())
    .await?;
  for key in key_li {
    txn.delete(key)?;
  }
  txn.commit().await?;
  Ok(())
}

#[test]
#[ignore = "requires a live TiKV 9 + PD 9 cluster via ANYDB_TIKV_PD"]
fn live_tikv_order_and_suppress_replica() -> TestResult {
  let pd_addr = env::var("ANYDB_TIKV_PD").map_err(|_| {
    io::Error::new(
      io::ErrorKind::NotFound,
      "ANYDB_TIKV_PD must point at a reachable PD endpoint, for example ANYDB_TIKV_PD=http://127.0.0.1:2379",
    )
  })?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let pd = Rc::new(PdClient::connect(&pd_addr, H2Cfg::default()).await?);
    let transport = TiKvTransport::connect_pd(Rc::clone(&pd), H2Cfg::default()).await?;
    let slot = KeyspaceSlot::Engine(EngineKind::Pg);
    // Use a per-process keyspace so a concurrently running service or another
    // test run can never inject rows into this feed's historical scan.
    let layout = KeyspaceLayout::new(&format!("cdc{:x}", process::id()))?;
    transport.resolve_layout(&layout, &[slot], true).await?;
    let client = transport.client_for_slot(slot)?;

    // A per-run key suffix keeps a rerun inside a reused keyspace from matching
    // an older row of the same key.
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let local_key = format!("live/cdc/{nonce}/local").into_bytes();
    let other_key = format!("live/cdc/{nonce}/other").into_bytes();
    let replica_key = format!("live/cdc/{nonce}/replica").into_bytes();
    let observed = async {
      let mut insert = client
        .begin_txn(TxnCfg::new(), TimeoutBudget::empty())
        .await?;
      insert.put(&local_key, b"v1")?;
      insert.put(&other_key, b"v2")?;
      let insert_ts = insert.commit().await?.commit_ts;

      let mut update = client
        .begin_txn(TxnCfg::new(), TimeoutBudget::empty())
        .await?;
      update.put(&local_key, b"v1b")?;
      let update_ts = update.commit().await?.commit_ts;

      let mut replica = client
        .begin_txn(
          TxnCfg {
            txn_source: 7,
            ..TxnCfg::new()
          },
          TimeoutBudget::empty(),
        )
        .await?;
      replica.put(&replica_key, b"ignored")?;
      let replica_ts = replica.commit().await?.commit_ts;

      let mut pipeline =
        CdcPipeline::from_client(&client, PipelineCfg::new(EngineKind::Pg, Tso::ZERO));
      let target = Tso::new(update_ts.max(replica_ts));
      let deadline = Instant::now() + Duration::from_secs(15);
      let mut local_seen = false;
      let mut old_value_seen = false;
      let mut replica_seen = false;
      let mut last_order = None;
      while pipeline.resolved_ts() < target || pipeline.has_spill() {
        let now = Instant::now();
        if now >= deadline {
          return Err(io::Error::new(io::ErrorKind::TimedOut, "live cdc poll exceeded 15s").into());
        }
        let batch = timeout(deadline.saturating_duration_since(now), pipeline.poll())
          .await
          .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "live cdc poll timed out"))??;
        for change in &batch.change_li {
          let order = (change.commit_ts, change.start_ts);
          if let Some(prev) = last_order {
            assert!(prev <= order, "live cdc batch order regressed");
          }
          last_order = Some(order);
          if change.key == local_key {
            local_seen = true;
            assert!(change.commit_ts >= Tso::new(insert_ts));
            if change.value.as_deref() == Some(b"v1b".as_slice()) {
              old_value_seen = change.old_value.as_deref() == Some(b"v1".as_slice());
            }
          }
          if change.key == replica_key {
            replica_seen = true;
          }
        }
      }
      Ok::<_, Box<dyn error::Error>>((local_seen, old_value_seen, replica_seen))
    }
    .await;
    let cleanup = delete_keys(
      &client,
      &[
        local_key.as_slice(),
        other_key.as_slice(),
        replica_key.as_slice(),
      ],
    )
    .await;
    let (local_seen, old_value_seen, replica_seen) = observed?;
    cleanup?;
    assert!(local_seen, "local change must be delivered");
    assert!(old_value_seen, "update must carry its previous value");
    assert!(!replica_seen, "replica-tagged change must be suppressed");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
