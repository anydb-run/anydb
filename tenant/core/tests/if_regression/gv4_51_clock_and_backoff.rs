//! GV4_51 regression tests for monotonic gate staleness and bounded quota conflict backoff.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{thread::sleep, time::Duration};

use anydb_base::hio_ctrl::ExpBackoff;
use anydb_spi_kv::KvErr;
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{Error, ResourceArgs, TenantPlane};
use hio_exec::CoreContext;

use crate::helpers::{HookEngineAdapter, HookKvStore, block_on, hook_hub, session};

/// Polls `fut` until completion, advancing the deterministic core clock to each armed timer.
fn drive_timers<F: Future>(ctx: &CoreContext, fut: F) -> F::Output {
  let _guard = ctx.enter();
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => {
        let deadline = ctx
          .next_deadline_ns()
          .expect("pending quota retry must arm a backoff timer");
        ctx.advance_time(deadline);
      }
    }
  }
}

#[test]
fn gv4_51_quota_conflict_retries_back_off_within_ceiling() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "gv4-51-retry", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(meta.tenant_id).expect("tenant id");
    plane.prepare_tenant(tid).await.expect("prepare");
    let hub = hook_hub(HookEngineAdapter::default());
    let sess = session(tid, 1, EngineId::S3);
    let args = ResourceArgs {
      caller: &sess,
      namespace: "ns",
      engine_id: EngineId::S3,
      name: "res",
      config: b"cfg",
      password: None,
    };

    // Two injected conflicts consume attempts 0 and 1, then the third attempt commits.
    kv.state
      .conflict_commit_remaining_on_table
      .set(Some((sys_table_id::RESOURCE.get(), 2)));
    let ctx = CoreContext::with_now_ns(0);
    let record = drive_timers(&ctx, plane.provision_resource(&hub, &args))
      .expect("provision succeeds after bounded conflicts");
    assert_eq!(record.incarnation, 1);
    assert!(kv.state.conflict_commit_remaining_on_table.get().is_none());
    let policy = ExpBackoff::cas();
    let ceiling_ns = (policy.ceiling_us(0) + policy.ceiling_us(1)) * 1_000;
    let waited_ns = ctx.now_ns();
    assert!(
      waited_ns > 0,
      "conflict retries must not spin with a zero backoff"
    );
    assert!(
      waited_ns <= ceiling_ns,
      "conflict backoff exceeded its ceiling: waited={waited_ns}ns ceiling={ceiling_ns}ns"
    );
  }));
}

#[test]
fn gv4_51_quota_conflict_exhaustion_is_bounded() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "gv4-51-exhaust", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(meta.tenant_id).expect("tenant id");
    plane.prepare_tenant(tid).await.expect("prepare");
    let hub = hook_hub(HookEngineAdapter::default());
    let sess = session(tid, 1, EngineId::S3);
    let args = ResourceArgs {
      caller: &sess,
      namespace: "ns",
      engine_id: EngineId::S3,
      name: "res",
      config: b"cfg",
      password: None,
    };

    // Four conflicts exhaust the four-attempt quota budget after three backoffs.
    kv.state
      .conflict_commit_remaining_on_table
      .set(Some((sys_table_id::RESOURCE.get(), 4)));
    let ctx = CoreContext::with_now_ns(0);
    let err = drive_timers(&ctx, plane.provision_resource(&hub, &args))
      .expect_err("conflict exhaustion must fail");
    assert_eq!(err, Error::Kv(KvErr::Conflict));
    assert!(kv.state.conflict_commit_remaining_on_table.get().is_none());
    let policy = ExpBackoff::cas();
    let ceiling_ns = (policy.ceiling_us(0) + policy.ceiling_us(1) + policy.ceiling_us(2)) * 1_000;
    let waited_ns = ctx.now_ns();
    assert!(waited_ns > 0);
    assert!(
      waited_ns <= ceiling_ns,
      "exhausted conflict backoff exceeded its ceiling: waited={waited_ns}ns ceiling={ceiling_ns}ns"
    );
  }));
}

#[test]
fn gv4_51_gate_staleness_tracks_monotonic_elapsed_time() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(HookKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    plane.set_stale_limit(Duration::from_millis(20));
    plane.confirm_cdc_sync();
    assert!(!plane.gate_is_stale());
    sleep(Duration::from_millis(30));
    assert!(
      plane.gate_is_stale(),
      "gate must become stale after monotonic elapsed time reaches the limit"
    );
    plane.confirm_cdc_sync();
    assert!(
      !plane.gate_is_stale(),
      "confirming a fresh CDC sync must clear staleness"
    );
  }));
}
