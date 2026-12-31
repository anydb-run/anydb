//! KV commit usage reporter to admin `/metrics` wiring coverage (`R2L7_05`).

use std::cell::RefCell;

use anydb_kv_txn::{CommitUsageMeter, NamespaceUsageDelta};
use anydb_net::Shutdown;
use anydb_srv::{
  admin::{KvCommitUsageSnapshot, MetricsSnapshot, http::AdminState, route_with_metrics_state},
  server::stat::{
    KvCoreUsageReport, publish_kv_usage_report, spawn_kv_commit_reporter, subscribe_kv_usage,
    sync_local_kv_usage,
  },
};

use super::*;

fn admin_state(node_id: u32, worker_core_cnt: usize) -> AdminState {
  AdminState::new(
    Rc::new(RefCell::new(MetricsSnapshot {
      node_id,
      infra_core_cnt: 1,
      worker_core_cnt,
      ..MetricsSnapshot::default()
    })),
    None,
    None,
    None,
  )
}

#[test]
fn recorded_commits_flow_into_admin_metrics_output() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let node_id = 70_001;
    let stop = Shutdown::new();
    let meter = Rc::new(CommitUsageMeter::new());
    let handle = spawn_kv_commit_reporter(node_id, 0, Rc::clone(&meter), &stop)?;
    let state = admin_state(node_id, 1);
    assert!(meter.record_commit(
      1,
      NamespaceUsageDelta {
        data_bytes: 120,
        catalog_meta_bytes: 30,
        obj_meta_bytes: 45,
        write_rows: 2,
      },
    ));
    assert!(meter.record_shard_commit(
      1,
      2,
      NamespaceUsageDelta {
        data_bytes: -20,
        catalog_meta_bytes: 5,
        obj_meta_bytes: 0,
        write_rows: -1,
      },
    ));
    let response = state.render_metrics_response();
    assert_eq!(response.status, 200);
    assert_eq!(
      response.content_type,
      "text/plain; version=0.0.4; charset=utf-8"
    );
    for needle in [
      "anydb_kv_commit_total 2",
      "anydb_kv_namespace_data_bytes 100",
      "anydb_kv_namespace_catalog_meta_bytes 35",
      "anydb_kv_namespace_obj_meta_bytes 45",
      "anydb_kv_namespace_write_rows 1",
    ] {
      assert!(
        response.body.contains(needle),
        "missing `{needle}` in:\n{}",
        response.body
      );
    }
    let routed = route_with_metrics_state(
      "/metrics",
      &MetricsSnapshot {
        node_id,
        worker_core_cnt: 1,
        ..MetricsSnapshot::default()
      },
      true,
      true,
      Some(KvCommitUsageSnapshot {
        data_bytes: 100,
        catalog_meta_bytes: 35,
        obj_meta_bytes: 45,
        write_rows: 1,
        commit_cnt: 2,
      }),
    );
    assert!(routed.body.contains("anydb_kv_commit_total 2"));
    stop.trigger();
    assert!(matches!(handle.await, Ok(Ok(()))));
    Ok(())
  }))
}

#[test]
fn multi_core_usage_reports_aggregate_and_ignore_foreign_nodes() -> TestResult {
  let node_id = 70_002;
  let state = admin_state(node_id, 2);
  publish_kv_usage_report(KvCoreUsageReport {
    node_id,
    core_idx: 0,
    usage: KvCommitUsageSnapshot {
      data_bytes: 10,
      catalog_meta_bytes: 1,
      obj_meta_bytes: 2,
      write_rows: 3,
      commit_cnt: 4,
    },
  });
  publish_kv_usage_report(KvCoreUsageReport {
    node_id,
    core_idx: 1,
    usage: KvCommitUsageSnapshot {
      data_bytes: 20,
      catalog_meta_bytes: 2,
      obj_meta_bytes: 3,
      write_rows: 4,
      commit_cnt: 5,
    },
  });
  publish_kv_usage_report(KvCoreUsageReport {
    node_id: 70_099,
    core_idx: 0,
    usage: KvCommitUsageSnapshot {
      data_bytes: 9_999,
      catalog_meta_bytes: 9_999,
      obj_meta_bytes: 9_999,
      write_rows: 9_999,
      commit_cnt: 9_999,
    },
  });
  let body = state.render_metrics_response().body;
  for needle in [
    "anydb_kv_commit_total 9",
    "anydb_kv_namespace_data_bytes 30",
    "anydb_kv_namespace_catalog_meta_bytes 3",
    "anydb_kv_namespace_obj_meta_bytes 5",
    "anydb_kv_namespace_write_rows 7",
  ] {
    assert!(body.contains(needle), "missing `{needle}` in:\n{body}");
  }
  assert!(!body.contains("anydb_kv_commit_total 9999"), "{body}");
  Ok(())
}

#[test]
fn reporter_publishes_final_usage_and_unregisters_on_stop() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let node_id = 70_003;
    let core_idx = 1;
    let stop = Shutdown::new();
    let meter = Rc::new(CommitUsageMeter::new());
    let rx = subscribe_kv_usage();
    let handle = spawn_kv_commit_reporter(node_id, core_idx, Rc::clone(&meter), &stop)?;
    let delta = NamespaceUsageDelta {
      data_bytes: 64,
      catalog_meta_bytes: 8,
      obj_meta_bytes: 16,
      write_rows: 2,
    };
    assert!(meter.record_commit(7, delta));
    let expected = KvCommitUsageSnapshot {
      data_bytes: 64,
      catalog_meta_bytes: 8,
      obj_meta_bytes: 16,
      write_rows: 2,
      commit_cnt: 1,
    };
    let mut slots = vec![None; core_idx + 1];
    sync_local_kv_usage(node_id, &mut slots);
    assert_eq!(slots[core_idx], Some(expected));
    stop.trigger();
    assert!(matches!(handle.await, Ok(Ok(()))));
    let mut last = None;
    while let Ok(report) = rx.try_recv() {
      if report.node_id == node_id && report.core_idx == core_idx {
        last = Some(report);
      }
    }
    assert_eq!(
      last,
      Some(KvCoreUsageReport {
        node_id,
        core_idx,
        usage: expected,
      })
    );
    let mut cleared = vec![None; core_idx + 1];
    sync_local_kv_usage(node_id, &mut cleared);
    assert!(cleared.iter().all(Option::is_none));
    Ok(())
  }))
}
