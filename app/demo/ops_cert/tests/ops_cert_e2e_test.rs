use core::mem::size_of;

use anydb_demo_ops_cert::{
  OpsCertErr,
  pipeline::OpsCertDemo,
  schema::{ENV_TEMPLATE, SCHEMA_SQL},
  state::{PushJobState, TargetKind},
};
use anydb_mock_obj::MemObjStore;

const _: () = assert!(size_of::<OpsCertErr>() <= 96);

#[test]
fn schema_ddl_env_template_and_error_size() {
  for table in [
    "cert.domain",
    "cert.cert",
    "cert.job",
    "cert.target",
    "cert.push_job",
    "ops.err_log",
  ] {
    assert!(SCHEMA_SQL.contains(table), "missing table {table}");
  }
  assert!(SCHEMA_SQL.contains("anydb.invoke('/ops/cert/dispatch')"));
  assert!(SCHEMA_SQL.contains("anydb.invoke('/ops/alert/notify')"));
  assert!(SCHEMA_SQL.contains("worker:///ops/cert/scan"));
  assert!(ENV_TEMPLATE.contains("${ANYDB_OPS_ALIYUN_ACCESS_KEY_SECRET}"));
  assert!(!ENV_TEMPLATE.contains("LTAI"));
}

#[test]
fn happy_path_cron_issue_dispatch_server_and_aliyun() {
  let start_sec = 1_700_000_000_i64;
  let demo = OpsCertDemo::new(start_sec, MemObjStore::new()).unwrap();
  let dom_id = demo.add_domain("example.com", "cloudflare", "env://CF_DNS_TOKEN");
  demo
    .add_target(
      dom_id,
      TargetKind::ServerTcp,
      "edge.example.com:8443",
      "env://EDGE_KEY",
    )
    .unwrap();
  demo
    .add_target(
      dom_id,
      TargetKind::AliyunOssCdn,
      "cdn.example.com",
      "env://ALIYUN_CRED",
    )
    .unwrap();

  // First minute boundary fires cron job `/ops/cert/scan`.
  let fire_sec = start_sec + 60;
  let tick = demo.cron_tick(fire_sec).unwrap();
  assert_eq!(tick.polled, 1);
  assert_eq!(tick.succeeded, 1);
  assert_eq!(tick.failed, 0);

  let cert_li = demo.cert_li();
  assert_eq!(cert_li.len(), 1);
  assert_eq!(cert_li[0].domain_id, dom_id);
  assert!(demo.job_li().is_empty());

  let obj_bytes = demo
    .read_obj("tenant/1/cert/example.com.pem")
    .unwrap()
    .expect("issued cert must exist in R2 object store");
  assert!(String::from_utf8_lossy(&obj_bytes).contains("MOCK-CERT-V1"));

  // Dispatch auto-staged `/ops/cert/dispatch` trigger.
  let disp = demo.dispatch_triggers((fire_sec as u64) * 1000).unwrap();
  assert_eq!(disp.polled, 1);
  assert_eq!(disp.delivered, 1);
  assert_eq!(disp.terminal_failed, 0);

  let push_li = demo.push_job_li();
  assert_eq!(push_li.len(), 2);
  assert!(push_li.iter().all(|j| j.state == PushJobState::Done as i64));
  assert!(demo.err_log_li().is_empty());

  let log = demo.ext_log();
  assert_eq!(
    log.acme_call_li,
    vec![
      "/acme/order",
      "/acme/challenge",
      "/acme/finalize",
      "/acme/cert"
    ]
  );
  assert_eq!(log.tcp_push_li.len(), 1);
  assert_eq!(log.tcp_push_li[0].0, "edge.example.com");
  assert_eq!(log.tcp_push_li[0].1, 8443);
  assert!(log.tcp_push_li[0].2);
  assert_eq!(log.aliyun_call_li.len(), 2);
  assert_eq!(log.aliyun_call_li[0].0, "/aliyun/cdn/bind");
  assert!(
    log.aliyun_call_li[0].2,
    "HMAC-SHA256 signature must be 64 hex chars"
  );
  assert_eq!(log.aliyun_call_li[1].0, "/aliyun/cdn/clean");
  assert!(log.webhook_li.is_empty());
}

#[test]
fn fault_injection_backoff_retry_err_log_and_alert_webhook() {
  let start_sec = 1_700_000_000_i64;
  let demo = OpsCertDemo::new(start_sec, MemObjStore::new()).unwrap();
  let dom_id = demo.add_domain("fault.example.com", "aliyun", "env://ALI_DNS");
  let tcp_id = demo
    .add_target(dom_id, TargetKind::ServerTcp, "10.0.0.1:9443", "env://EDGE")
    .unwrap();
  let ali_id = demo
    .add_target(
      dom_id,
      TargetKind::AliyunOssCdn,
      "cdn.fault.example.com",
      "env://ALI",
    )
    .unwrap();

  // Inject 1 transient TCP failure and persistent Aliyun failure.
  demo.fault().fail_tcp_cnt.set(1);
  demo.fault().fail_aliyun_cnt.set(10);

  let fire_sec = start_sec + 60;
  let tick = demo.cron_tick(fire_sec).unwrap();
  assert_eq!(tick.succeeded, 1);

  let mut now_ms = (fire_sec as u64) * 1000;
  // Attempt 1: both TCP and Aliyun fail -> rescheduled with backoff.
  let d1 = demo.dispatch_triggers(now_ms).unwrap();
  assert_eq!(d1.retried, 1);
  assert_eq!(d1.terminal_failed, 0);

  // Attempt 2: TCP recovers to DONE; Aliyun fails again -> rescheduled.
  now_ms += 2_000;
  let d2 = demo.dispatch_triggers(now_ms).unwrap();
  assert_eq!(d2.retried, 1);
  let tcp_job = demo
    .push_job_li()
    .into_iter()
    .find(|j| j.target_id == tcp_id)
    .unwrap();
  assert_eq!(tcp_job.state, PushJobState::Done as i64);

  // Attempt 3: TCP skipped; Aliyun exhausts retries -> writes ops.err_log + stages alert trigger.
  now_ms += 4_000;
  let d3 = demo.dispatch_triggers(now_ms).unwrap();
  assert_eq!(d3.terminal_failed, 1);
  let ali_job = demo
    .push_job_li()
    .into_iter()
    .find(|j| j.target_id == ali_id)
    .unwrap();
  assert_eq!(ali_job.state, PushJobState::Backoff as i64);
  assert_eq!(ali_job.retry, 3);

  let errs = demo.err_log_li();
  assert_eq!(errs.len(), 1);
  assert_eq!(errs[0].err_code, "ALIYUN_API_FAILED");
  assert_eq!(errs[0].alert_sent, 0);

  // Auto-staged `/ops/alert/notify` trigger fires and delivers webhook summary.
  let d4 = demo.dispatch_triggers(now_ms).unwrap();
  assert_eq!(d4.delivered, 1);

  let errs_after = demo.err_log_li();
  assert_eq!(errs_after[0].alert_sent, 1);
  let log = demo.ext_log();
  assert_eq!(log.webhook_li.len(), 1);
  assert!(log.webhook_li[0].contains("ALIYUN_API_FAILED"));
  assert!(log.webhook_li[0].contains("fault.example.com"));
}
