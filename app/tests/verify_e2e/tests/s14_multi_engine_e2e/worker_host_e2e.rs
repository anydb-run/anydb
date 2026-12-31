//! Control-plane subtree create staging, real quota gate write-back and
//! `sys/tenant#quota_exceeded` outbox staging, and the PG trigger hop-depth breaker.
//!
//! In-process `ServerWorkerHost` bucket bindings and cross-engine
//! `PutBucketNotification` chain dispatch require the `worker_workerd` feature,
//! which `verify_e2e` does not enable. Real coverage for those paths lives in
//! `app/srv/tests/worker_runtime_test/loop_and_host.rs`
//! (`if178_host_dynamic_rules_exact_path_batch_delete_and_atomic_bindings`,
//! `cross_engine_pg_to_s3_notification_loop_breaker`) and
//! `app/srv/tests/worker_runtime_test/s14_pg_invoke_loop.rs`.

use anydb_base::{OrgId, RawUsageDelta, RoleId, TimeoutBudget};
use anydb_spi_tenant::{DEFAULT_MAX_DEPTH, EventScope, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, TenantId};
use anydb_srv::server::s3_usage::{build_s3_usage_store, fold_s3_sealed_hours_with_plane};
use anydb_tenant::{ERR_LOOP_DEPTH_EXCEEDED, RULE_SCOPE_SUBTREE, RuleArgs};
use anydb_usage::{
  HOUR_MS, SETTLE_GRACE_MS, SUBJECT_DB, TenantQuotaPolicy, UsageRow, UsageStore, UsageTarget,
  delta_to_usage_row, encode_usage_delta_row, usage_delta_key,
};
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime};
use hio_exec::cold_pin;
use hio_sync::AbortSource;

use super::worker_host_support::{
  auth_session, exec_sql, outbox_rows, run_with_stack, setup_worker_env, sql_ok,
};

#[test]
fn s14_control_plane_subtree_create_and_real_quota_gate() -> TestResult {
  run_with_stack("s14_subtree_quota_gate", || {
    let rt = mock_runtime().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
      let env = setup_worker_env().await?;
      let (parent, parent_id) = env
        .add_tenant("s14_sub_parent", "sub_parent_db", "sub_parent_adm")
        .await?;
      let caller = auth_session(parent, &parent_id);
      let create_rule = env
        .plane
        .register_rule(&RuleArgs {
          caller: &caller,
          scope: EventScope::Subtree,
          engine_id: EngineId::SYS,
          source_pattern: "sys/tenant#create",
          target_fn_path: "worker/on-tenant-create",
          max_attempts: 2,
          base_backoff_ms: 50,
          max_depth: 0,
          is_alert_rule: false,
        })
        .await
        .map_err(|err| message(format!("register create rule: {err}")))?;
      let quota_rule = env
        .plane
        .register_rule(&RuleArgs {
          caller: &caller,
          scope: EventScope::Subtree,
          engine_id: EngineId::SYS,
          source_pattern: "sys/tenant#quota_exceeded",
          target_fn_path: "worker/on-quota-exceeded",
          max_attempts: 2,
          base_backoff_ms: 50,
          max_depth: 0,
          is_alert_rule: false,
        })
        .await
        .map_err(|err| message(format!("register quota rule: {err}")))?;
      assert_ne!(create_rule.rule_id, quota_rule.rule_id);
      let cached_rules = env
        .plane
        .load_rules(parent)
        .await
        .map_err(|err| message(format!("load parent rules: {err}")))?;
      let cached_quota = cached_rules
        .iter()
        .find(|rule| rule.rule_id == quota_rule.rule_id)
        .ok_or_else(|| message("quota rule missing from parent rule cache"))?;
      let sys_mask = EngineMask::one(EngineId::SYS)
        .ok_or_else(|| message("missing SYS engine mask"))?
        .raw();
      assert_eq!(cached_quota.scope, RULE_SCOPE_SUBTREE);
      assert_eq!(cached_quota.engine_mask, sys_mask);
      assert_eq!(cached_quota.source_prefix, "sys/tenant#quota_exceeded");
      assert_eq!(cached_quota.target_path, "worker/on-quota-exceeded");

      let child_meta = env
        .plane
        .create_tenant(TenantId::ROOT, parent, "s14_sub_child", None)
        .await
        .map_err(|err| message(format!("create child: {err}")))?;
      let child = TenantId::new(child_meta.tenant_id).ok_or_else(|| message("child tid"))?;
      env
        .plane
        .prepare_tenant(child)
        .await
        .map_err(|err| message(format!("prepare child: {err}")))?;
      let mut child_identity = parent_id.clone();
      let child_db = env
        .engine
        .ensure_database(
          OrgId::new(child.get()),
          "sub_child_db",
          RoleId::new(child_identity.principal_id.get()),
        )
        .await
        .map_err(|err| message(format!("ensure child db: {err}")))?;
      child_identity.tenant_id = child;
      child_identity.tenant_name = String::from("s14_sub_child").into_boxed_str();
      child_identity.db_id = DatabaseId::new(child_db.db_id.get());
      child_identity.db_name = String::from("sub_child_db").into_boxed_str();
      child_identity.is_superuser = true;
      child_identity.is_system = true;
      let mut child_sess = env.session(&child_identity);

      let rows = outbox_rows(&mut child_sess).await?;
      assert_eq!(rows.len(), 1, "tenant create must stage exactly one event");
      let create_row = rows.first().ok_or_else(|| message("missing create row"))?;
      assert_eq!(create_row.rule_id, create_rule.rule_id);
      assert_eq!(create_row.hop_depth, 1);
      assert!(!create_row.truncated);
      assert_eq!(create_row.envelope.runner_tenant_id, parent.get());
      assert_eq!(create_row.envelope.source_path, "sys/tenant");
      assert_eq!(create_row.envelope.event_kind, "create");
      assert_eq!(create_row.envelope.target_module, "worker/on-tenant-create");

      // Write a real sealed S3 usage row exceeding the child's hard byte limit,
      // then fold through the production plane-wired path so the gate row, CDC
      // projection, and `sys/tenant#quota_exceeded` outbox event all run end-to-end.
      let hour = 100_u64;
      let bucket_id = 400_u64;
      let s3_target = UsageTarget::Engine(EngineId::S3);
      let delta_row = delta_to_usage_row(
        child.get(),
        SUBJECT_DB,
        bucket_id,
        EngineId::S3,
        hour,
        RawUsageDelta::new(0, 0, 1_500),
      );
      let usage_row = UsageRow {
        target: s3_target,
        key: usage_delta_key(child.get(), SUBJECT_DB, bucket_id, EngineId::S3.get(), hour),
        value: encode_usage_delta_row(&delta_row)
          .map_err(|err| message(format!("encode s3 usage row: {err}")))?,
      };
      let abort_src = AbortSource::new();
      let abort = abort_src.token();
      let budget = TimeoutBudget::empty();
      let usage = build_s3_usage_store(env.store.clone());
      usage
        .write_target(s3_target, &[usage_row], budget, &abort)
        .await
        .map_err(|err| message(format!("write s3 usage row: {err}")))?;

      let policy_li = [TenantQuotaPolicy {
        tenant_id: OrgId::new(child.get()),
        hard_byte_limit: 1_000,
      }];
      let sealed_now_ms = (hour + 1) * HOUR_MS + SETTLE_GRACE_MS;
      let (removed, status_li) = fold_s3_sealed_hours_with_plane(
        &env.store,
        &env.plane,
        sealed_now_ms,
        &policy_li,
        budget,
        &abort,
      )
      .await
      .map_err(|err| message(format!("fold sealed hours with plane: {err}")))?;
      assert_eq!(removed, 1, "sealed S3 usage row must fold once");
      assert_eq!(status_li.len(), 1, "one quota policy must be evaluated");
      let status = status_li[0];
      assert_eq!(status.tenant_id, OrgId::new(child.get()));
      assert_eq!(status.total_bytes, 1_500);
      assert_eq!(status.hard_byte_limit, 1_000);
      assert!(status.exceeded, "1500 bytes must exceed 1000 byte limit");
      assert!(status.gate_updated, "quota gate must flip on first breach");

      let gate = env.plane.cached_gate(child);
      assert!(
        gate.quota_exceeded,
        "child gate must reflect quota_exceeded"
      );
      assert!(
        gate.blocks_engine(EngineId::PG),
        "quota_exceeded must block PG engine access"
      );

      let rows_after_trip = outbox_rows(&mut child_sess).await?;
      assert_eq!(
        rows_after_trip.len(),
        2,
        "outbox must contain both create and quota_exceeded events"
      );
      let quota_row = rows_after_trip
        .iter()
        .find(|row| row.rule_id == quota_rule.rule_id)
        .ok_or_else(|| message("missing quota_exceeded outbox row"))?;
      assert_eq!(quota_row.hop_depth, 1);
      assert!(!quota_row.truncated);
      assert_eq!(quota_row.envelope.engine_id, EngineId::SYS.get());
      assert_eq!(quota_row.envelope.runner_tenant_id, parent.get());
      assert_eq!(quota_row.envelope.source_path, "sys/tenant");
      assert_eq!(quota_row.envelope.event_kind, "quota_exceeded");
      assert_eq!(quota_row.envelope.target_module, "worker/on-quota-exceeded");

      let (repeat_removed, repeat_status_li) = fold_s3_sealed_hours_with_plane(
        &env.store,
        &env.plane,
        sealed_now_ms,
        &policy_li,
        budget,
        &abort,
      )
      .await
      .map_err(|err| message(format!("re-fold sealed hours with plane: {err}")))?;
      assert_eq!(repeat_removed, 0, "re-fold must not find more sealed rows");
      assert_eq!(repeat_status_li.len(), 1);
      assert!(repeat_status_li[0].exceeded);
      assert!(
        !repeat_status_li[0].gate_updated,
        "unchanged quota gate must not re-trip on re-fold"
      );
      let rows_after_refold = outbox_rows(&mut child_sess).await?;
      assert_eq!(
        rows_after_refold.len(),
        2,
        "re-folding must not emit duplicate quota_exceeded outbox events"
      );
      Ok::<(), VerifyError>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn s14_pg_trigger_hop_depth_breaker_records_trigger_error() -> TestResult {
  run_with_stack("s14_pg_hop_breaker", || {
    let rt = mock_runtime().map_err(|err| err.to_string())?;
    rt.block_on(cold_pin(|| async {
      let env = setup_worker_env().await?;
      let identity = env.identity.clone();
      let mut sess = env.session(&identity);
      sql_ok(
        &mut sess,
        "CREATE TABLE loop_items (id INT PRIMARY KEY, body TEXT)",
      )
      .await?;
      sql_ok(
        &mut sess,
        "CREATE TRIGGER loop_hook AFTER INSERT ON loop_items FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops')",
      )
      .await?;

      // Each PG AFTER INSERT trigger event advances one causal hop up to the default ceiling.
      for hop in 1..=DEFAULT_MAX_DEPTH {
        sess.set_trigger_ctx(TriggerCtx {
          trace_id: 77,
          hop_depth: hop - 1,
        });
        sql_ok(
          &mut sess,
          &format!("INSERT INTO loop_items VALUES ({hop}, 'hop-{hop}')"),
        )
        .await?;
        let rows = outbox_rows(&mut sess).await?;
        assert_eq!(
          rows.len(),
          usize::from(hop),
          "hop {hop} must stage exactly one PG outbox row"
        );
        let row = rows
          .last()
          .ok_or_else(|| message("missing latest outbox row"))?;
        assert_eq!(row.rule_id, 0, "anydb.invoke stages rule-less rows");
        assert_eq!(row.hop_depth, hop);
        assert!(!row.truncated);
        assert_eq!(row.envelope.engine_id, EngineId::PG.get());
        assert_eq!(row.envelope.source_path, "pg/public/loop_items");
        assert_eq!(row.envelope.event_kind, "insert");
        assert_eq!(row.envelope.target_module, "ops");
        assert_eq!(row.envelope.trace_id, 77);
      }

      // Exceeding the ceiling trips the real breaker and records LOOP_DEPTH_EXCEEDED.
      sess.set_trigger_ctx(TriggerCtx {
        trace_id: 77,
        hop_depth: DEFAULT_MAX_DEPTH,
      });
      sql_ok(&mut sess, "INSERT INTO loop_items VALUES (99, 'breaker')").await?;
      let rows = outbox_rows(&mut sess).await?;
      assert_eq!(
        rows.len(),
        usize::from(DEFAULT_MAX_DEPTH),
        "breaker must not stage another outbox row"
      );
      let errors = exec_sql(
        &mut sess,
        "SELECT code, message, hop_depth FROM anydb.trigger_error ORDER BY occurred_ms",
      )
      .await?;
      assert_eq!(
        errors.len(),
        1,
        "breaker must write exactly one trigger_error row"
      );
      let want_code = ERR_LOOP_DEPTH_EXCEEDED.to_string();
      let want_hop = DEFAULT_MAX_DEPTH.to_string();
      assert_eq!(errors[0][0].as_deref(), Some(want_code.as_str()));
      assert_eq!(errors[0][1].as_deref(), Some("LOOP_DEPTH_EXCEEDED"));
      assert_eq!(errors[0][2].as_deref(), Some(want_hop.as_str()));
      Ok::<(), VerifyError>(())
    }))
    .map_err(|err| err.to_string())
  })
}
