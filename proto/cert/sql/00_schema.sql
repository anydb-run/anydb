CREATE SCHEMA IF NOT EXISTS cert;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS cert.cloud (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS cert.service (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  cloud_id INTEGER NOT NULL REFERENCES cert.cloud (id),
  name TEXT NOT NULL,
  UNIQUE (cloud_id, name)
);

CREATE TABLE IF NOT EXISTS cert.user (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS cert.account (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  service_id INTEGER NOT NULL REFERENCES cert.service (id),
  user_id BIGINT NOT NULL REFERENCES cert.user (id),
  UNIQUE (service_id, user_id)
);
CREATE INDEX IF NOT EXISTS account_user ON cert.account (user_id);

CREATE TABLE IF NOT EXISTS cert.task_type (
  id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS cert.task_retry (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  task_type_id INTEGER NOT NULL REFERENCES cert.task_type (id),
  subject_id BIGINT NOT NULL,
  attempt SMALLINT NOT NULL DEFAULT 0,
  err INTEGER NOT NULL DEFAULT 0,
  UNIQUE (task_type_id, subject_id)
);

-- One row per UTC day that already claimed the daily cleanup sweep. Cron and
-- trigger wakeups can both arrive in the same minute, so the worker claims the
-- day before touching any provider inventory.
CREATE TABLE IF NOT EXISTS cert.cleanup_day (
  day INTEGER PRIMARY KEY
);

-- All time columns store UTC Unix minutes unless the column ends in _ms.
CREATE TABLE IF NOT EXISTS cert.domain (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  renew_ts INTEGER NOT NULL DEFAULT 0,
  domain TEXT NOT NULL UNIQUE,
  account_id BIGINT NOT NULL REFERENCES cert.account (id),
  active BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE INDEX IF NOT EXISTS domain_account ON cert.domain(account_id);
CREATE INDEX IF NOT EXISTS domain_renew ON cert.domain (renew_ts, id) WHERE active;

CREATE TABLE IF NOT EXISTS cert.cert (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  domain_id BIGINT NOT NULL UNIQUE REFERENCES cert.domain (id),
  crt TEXT NOT NULL,
  key TEXT NOT NULL,
  expire_ts INTEGER NOT NULL,
  update_ts INTEGER NOT NULL CHECK (update_ts < expire_ts)
);

-- ACME issuance state: 0 new order, 1 waiting for DNS, 2 polling order,
-- 3 key durable and finalizing, 9 backoff.
CREATE TABLE IF NOT EXISTS cert.cert_job (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  domain_id BIGINT NOT NULL UNIQUE REFERENCES cert.domain (id),
  expire_ts INTEGER NOT NULL,
  next_ts INTEGER NOT NULL,
  state SMALLINT NOT NULL CHECK (state IN (0, 1, 2, 3, 9))
);
CREATE INDEX IF NOT EXISTS cert_job_due ON cert.cert_job (next_ts, id);
CREATE INDEX IF NOT EXISTS cert_job_timeout ON cert.cert_job (expire_ts) WHERE state <> 9;

CREATE TABLE IF NOT EXISTS cert.acme_order (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  cert_job_id BIGINT NOT NULL UNIQUE REFERENCES cert.cert_job (id),
  order_url TEXT NOT NULL UNIQUE,
  finalize_url TEXT NOT NULL,
  pending_key TEXT,
  pending_csr TEXT
);
ALTER TABLE cert.acme_order ADD COLUMN IF NOT EXISTS pending_csr TEXT;

-- kind 1 = ACME DNS-01, 2 = Cloudflare SaaS ownership. Cleanup obligation
-- outlives orders and crashes; no permanent DNS record is created.
CREATE TABLE IF NOT EXISTS cert.challenge_record_set (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  domain_id BIGINT NOT NULL REFERENCES cert.domain (id),
  lease_ts INTEGER NOT NULL DEFAULT 0,
  kind SMALLINT NOT NULL CHECK (kind IN (1, 2)),
  UNIQUE (domain_id, kind)
);

CREATE TABLE IF NOT EXISTS cert.challenge_value (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  record_set_id BIGINT NOT NULL REFERENCES cert.challenge_record_set (id),
  expire_ts INTEGER NOT NULL,
  owned BOOLEAN,
  value TEXT NOT NULL CHECK (length(value) BETWEEN 1 AND 255),
  UNIQUE (record_set_id, value)
);

CREATE TABLE IF NOT EXISTS cert.dns_job (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  record_set_id BIGINT NOT NULL UNIQUE REFERENCES cert.challenge_record_set (id),
  next_ts INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS dns_due ON cert.dns_job (next_ts, record_set_id);

CREATE TABLE IF NOT EXISTS cert.acme_authorization (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  acme_order_id BIGINT NOT NULL REFERENCES cert.acme_order (id),
  challenge_id BIGINT NOT NULL REFERENCES cert.challenge_value (id),
  url TEXT NOT NULL,
  UNIQUE (acme_order_id, url)
);
CREATE INDEX IF NOT EXISTS acme_authorization_challenge ON cert.acme_authorization (challenge_id);

-- CDN binding. reconcile_ts = 0 means no reconcile scheduled; always test
-- reconcile_ts > 0 before comparing it with now.
CREATE TABLE IF NOT EXISTS cert.cdn (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  domain_id BIGINT NOT NULL REFERENCES cert.domain (id),
  reconcile_ts INTEGER NOT NULL DEFAULT 0,
  account_id BIGINT NOT NULL REFERENCES cert.account (id),
  active BOOLEAN NOT NULL DEFAULT TRUE,
  UNIQUE (domain_id, account_id)
);
CREATE INDEX IF NOT EXISTS cdn_account ON cert.cdn(account_id);
CREATE INDEX IF NOT EXISTS cdn_reconcile_due ON cert.cdn (reconcile_ts) WHERE reconcile_ts > 0;

CREATE TABLE IF NOT EXISTS cert.cdn_job (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  cdn_id BIGINT NOT NULL UNIQUE REFERENCES cert.cdn (id),
  next_ts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS cdn_due ON cert.cdn_job (next_ts, id);

-- Cloudflare SaaS custom hostname state. status codes are persisted numbers.
CREATE TABLE IF NOT EXISTS cert.cf_zone (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  uuid BYTEA NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS cert.cf_hostname (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  domain_id BIGINT NOT NULL REFERENCES cert.domain (id),
  zone_id BIGINT NOT NULL REFERENCES cert.cf_zone (id),
  uuid BYTEA,
  check_ts INTEGER,
  next_ts INTEGER NOT NULL DEFAULT 0,
  status SMALLINT NOT NULL DEFAULT 0 CHECK (status >= 0),
  UNIQUE (domain_id, zone_id)
);
CREATE INDEX IF NOT EXISTS cf_hostname_due ON cert.cf_hostname (next_ts, id);

CREATE TABLE IF NOT EXISTS cert.cf_cert (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  cf_hostname_id BIGINT NOT NULL UNIQUE REFERENCES cert.cf_hostname (id),
  expire_ts INTEGER,
  validation_ts INTEGER,
  status SMALLINT NOT NULL CHECK (status >= 0)
);

-- Push target: kind 1 = server TCP/TLS certificate push, 2 = reserved vendor push,
-- 3 = AnyDB control-plane tls_cert_store upsert.
CREATE TABLE IF NOT EXISTS cert.push_target (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  domain_id BIGINT NOT NULL REFERENCES cert.domain (id),
  kind SMALLINT NOT NULL CHECK (kind IN (1, 2, 3)),
  endpoint TEXT NOT NULL,
  cred_ref TEXT NOT NULL DEFAULT '',
  reconcile_ts INTEGER NOT NULL DEFAULT 0,
  active BOOLEAN NOT NULL DEFAULT TRUE,
  UNIQUE (domain_id, kind, endpoint)
);
CREATE INDEX IF NOT EXISTS push_target_domain ON cert.push_target(domain_id, active);

CREATE TABLE IF NOT EXISTS cert.push_job (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  target_id BIGINT NOT NULL UNIQUE REFERENCES cert.push_target (id),
  next_ts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS push_due ON cert.push_job (next_ts, id);

-- Alert outbox. Every exhausted task inserts here and the insert trigger wakes
-- the worker webhook path. Failure retries with the shared backoff schedule.
CREATE TABLE IF NOT EXISTS ops.err_log (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  module TEXT NOT NULL,
  biz_key TEXT NOT NULL,
  err_code INTEGER NOT NULL DEFAULT 0,
  err_msg TEXT NOT NULL DEFAULT '',
  retry SMALLINT NOT NULL DEFAULT 0,
  occurred_ts INTEGER NOT NULL,
  alert_sent BOOLEAN NOT NULL DEFAULT FALSE,
  alert_next_ts INTEGER NOT NULL DEFAULT 0,
  alert_retry SMALLINT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS err_alert_due ON ops.err_log (alert_next_ts, id)
  WHERE NOT alert_sent;
