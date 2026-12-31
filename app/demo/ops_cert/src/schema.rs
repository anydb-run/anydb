//! SQL DDL schema, trigger bindings, cron schedule, and secret-free env template.

/// Full SQL schema matching `ops/cf/ops/src/cert/{pg.sql,cdn/pg.sql}` generalized
/// to server TCP/TLS + Aliyun OSS/CDN targets, path triggers, and summary alerts.
pub const SCHEMA_SQL: &str = r#"
CREATE SCHEMA IF NOT EXISTS cert;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS cert.domain (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
  domain TEXT NOT NULL UNIQUE,
  dns_provider TEXT NOT NULL,
  dns_cred_ref TEXT NOT NULL,
  active SMALLINT NOT NULL DEFAULT 1 CHECK (active IN (0, 1))
);

CREATE TABLE IF NOT EXISTS cert.cert (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
  domain_id INTEGER NOT NULL UNIQUE,
  crt_pem TEXT NOT NULL,
  key_pem TEXT NOT NULL,
  expire_ts INTEGER NOT NULL,
  update_ts INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_cert_expire ON cert.cert (expire_ts);

-- State machine: 1=DNS_READY, 2=CHALLENGING, 3=FINALIZING, 4=ISSUED, 9=BACKOFF
CREATE TABLE IF NOT EXISTS cert.job (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
  domain_id INTEGER NOT NULL UNIQUE,
  state SMALLINT NOT NULL,
  state_ts INTEGER NOT NULL,
  expire_ts INTEGER NOT NULL,
  retry SMALLINT NOT NULL DEFAULT 0,
  order_url TEXT,
  finalize_url TEXT,
  cert_url TEXT,
  err TEXT
);

CREATE INDEX IF NOT EXISTS idx_cert_job_state ON cert.job (state, expire_ts);

-- Unified push target: kind IN ('server_tcp', 'aliyun_oss_cdn')
CREATE TABLE IF NOT EXISTS cert.target (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
  domain_id INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('server_tcp', 'aliyun_oss_cdn')),
  endpoint TEXT NOT NULL,
  cred_ref TEXT NOT NULL,
  active SMALLINT NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
  UNIQUE (domain_id, kind, endpoint)
);

CREATE INDEX IF NOT EXISTS idx_cert_target_domain ON cert.target (domain_id, active);

-- Push state machine: 1=BIND, 2=CLEAN, 3=DONE, 9=BACKOFF
CREATE TABLE IF NOT EXISTS cert.push_job (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
  target_id INTEGER NOT NULL UNIQUE,
  domain_id INTEGER NOT NULL,
  cert_ts INTEGER NOT NULL,
  state SMALLINT NOT NULL,
  state_ts INTEGER NOT NULL,
  expire_ts INTEGER NOT NULL,
  retry SMALLINT NOT NULL DEFAULT 0,
  err TEXT
);

CREATE INDEX IF NOT EXISTS idx_cert_push_job_state ON cert.push_job (state, expire_ts);

CREATE TABLE IF NOT EXISTS ops.err_log (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
  module TEXT NOT NULL,
  biz_key TEXT NOT NULL,
  err_code TEXT NOT NULL,
  err_msg TEXT NOT NULL,
  retry SMALLINT NOT NULL DEFAULT 0,
  occurred_ts INTEGER NOT NULL,
  alert_sent SMALLINT NOT NULL DEFAULT 0 CHECK (alert_sent IN (0, 1))
);

CREATE INDEX IF NOT EXISTS idx_ops_err_unsent ON ops.err_log (alert_sent, occurred_ts);

DROP TRIGGER IF EXISTS trg_cert_dispatch ON cert.cert;
CREATE TRIGGER trg_cert_dispatch
AFTER INSERT OR UPDATE OF crt_pem, key_pem, update_ts ON cert.cert
FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/cert/dispatch');

DROP TRIGGER IF EXISTS trg_target_dispatch ON cert.target;
CREATE TRIGGER trg_target_dispatch
AFTER INSERT OR UPDATE OF active ON cert.target
FOR EACH ROW WHEN (NEW.active = 1)
EXECUTE FUNCTION anydb.invoke('/ops/cert/dispatch');

DROP TRIGGER IF EXISTS trg_err_alert ON ops.err_log;
CREATE TRIGGER trg_err_alert
AFTER INSERT ON ops.err_log
FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/ops/alert/notify');

SELECT cron.schedule('ops-cert-scan', '* * * * *', 'worker:///ops/cert/scan');
"#;

/// Environment variable injection template (zero hardcoded credentials).
pub const ENV_TEMPLATE: &str = r#"# AnyDB ops_cert worker runtime environment template
# Inject real values from secret manager / NixOS sops-nix at deploy time.
ACME_URL=${ANYDB_OPS_ACME_URL}
ACME_ACCOUNT_REF=${ANYDB_OPS_ACME_ACCOUNT_REF}
ALIYUN_API_URL=${ANYDB_OPS_ALIYUN_API_URL}
ALIYUN_ACCESS_KEY_ID=${ANYDB_OPS_ALIYUN_ACCESS_KEY_ID}
ALIYUN_ACCESS_KEY_SECRET=${ANYDB_OPS_ALIYUN_ACCESS_KEY_SECRET}
ALERT_WEBHOOK_URL=${ANYDB_OPS_ALERT_WEBHOOK_URL}
PUSH_MAX_RETRY=${ANYDB_OPS_PUSH_MAX_RETRY}
"#;
