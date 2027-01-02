//! Regression tests for `GV9_17` (atomic `seq` storage inside `EarlyOutcomeRing`).

#[path = "common/lease_fixture.rs"]
mod fixture;
#[path = "common/noop_sink.rs"]
mod noop_sink;

use core::cell::RefCell;
use std::rc::Rc;

use anydb_cluster_consensus::lease_sm::{
  host::{WitnessLeaseHost, WitnessLeaseOp},
  rpc::LeaseRpcResp,
};
use anydb_mock_cluster::CrashableMemLog;
use fixture::{new_mock_runtime, start_single_witness};
use hio::spawn_local;
use hio_net::NetCore;
use hio_sync::AbortSource;
use noop_sink::NoopTopoSink;

#[test]
fn gv9_17_high_volume_early_grants_never_drop_seq_or_report_missing_lease_grant() {
  let rt = new_mock_runtime();
  rt.block_on(Box::pin(async {
    let mock_core = NetCore::new(Rc::clone(rt.driver()));
    let log = CrashableMemLog::new();
    let witness = start_single_witness(log.clone(), mock_core).await;
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&witness),
      NoopTopoSink,
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    // BeginHandoff on target shard first.
    let ho = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff {
        shard: 777,
        owner: 5,
      },
      &tok,
    )
    .await;
    assert!(matches!(
      ho,
      LeaseRpcResp::Grant {
        owner: 5,
        epoch: 1,
        ..
      }
    ));

    // Pause persistence to coalesce > 2 * (1 + MAX_EARLY_OUTCOMES) = 514 BeginHandoff/Publish
    // proposals simultaneously while holding in_flight_propose > 0 across early outcomes.
    log.pause_persist();
    let mut churn_handles = Vec::with_capacity(600);
    for shard in 1000..1600_u64 {
      let h = Rc::clone(&host);
      let t = tok.clone();
      churn_handles.push(spawn_local(async move {
        WitnessLeaseHost::execute_op(&h, WitnessLeaseOp::BeginHandoff { shard, owner: 6 }, &t).await
      }));
    }
    let h_pub = Rc::clone(&host);
    let t_pub = tok.clone();
    let target_pub = spawn_local(async move {
      WitnessLeaseHost::execute_op(
        &h_pub,
        WitnessLeaseOp::Publish {
          shard: 777,
          owner: 5,
          epoch: 1,
          ttl_ms: 5_000,
        },
        &t_pub,
      )
      .await
    });
    log.wait_persist_paused().await;
    log.resume_persist();

    let target_resp = target_pub.await.unwrap();
    assert!(
      matches!(
        target_resp,
        LeaseRpcResp::Grant {
          owner: 5,
          epoch: 1,
          seq: 1,
          ..
        }
      ),
      "expected Grant with seq=1, got {target_resp:?}"
    );
    for (idx, handle) in churn_handles.into_iter().enumerate() {
      let resp = handle.await.unwrap();
      assert!(
        matches!(
          resp,
          LeaseRpcResp::Grant {
            owner: 6,
            epoch: 1,
            ..
          }
        ),
        "churn shard {idx} failed: {resp:?}"
      );
    }

    witness.shutdown().await;
  }));
}
