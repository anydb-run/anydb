-- 1. System internal queue-maintenance triggers (cert.* state tables only).
CREATE OR REPLACE TRIGGER trg_cert_cdn_enqueue
AFTER INSERT OR UPDATE OF crt,key ON cert.cert
FOR EACH ROW EXECUTE FUNCTION cert.cert_cdn_enqueue();

CREATE OR REPLACE TRIGGER trg_cdn_bind_enqueue
AFTER INSERT OR UPDATE OF active ON cert.cdn
FOR EACH ROW EXECUTE FUNCTION cert.cdn_bind_enqueue();

CREATE OR REPLACE TRIGGER trg_cert_push_enqueue
AFTER INSERT OR UPDATE OF crt,key,update_ts ON cert.cert
FOR EACH ROW EXECUTE FUNCTION cert.cert_push_enqueue();

CREATE OR REPLACE TRIGGER trg_push_target_enqueue
AFTER INSERT OR UPDATE OF active ON cert.push_target
FOR EACH ROW EXECUTE FUNCTION cert.push_target_enqueue();

-- 2. System internal certificate-worker wakeups (distinct from tenant-subscribable
-- sys/cert/<domain_norm> control-plane events). Scheduled scans remain the
-- recovery path if the worker is temporarily unavailable.
-- Note: trg_cert_scan_wake watches crt and update_ts without subscribing to
-- standalone private-key updates.
CREATE OR REPLACE TRIGGER trg_cert_scan_wake
AFTER INSERT OR UPDATE OF crt,update_ts ON cert.cert
FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/cert/scan');

CREATE OR REPLACE TRIGGER trg_push_wake
AFTER INSERT OR UPDATE OF active ON cert.push_target
FOR EACH ROW WHEN (NEW.active)
EXECUTE FUNCTION anydb.invoke('/cert/push');

CREATE OR REPLACE TRIGGER trg_alert_wake
AFTER INSERT ON ops.err_log
FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/cert/alert');

-- 3. Tenant-subscribable control-plane certificate event contract:
--    - source_prefix: sys/cert/<domain_norm> (via anydb.trigger_rule)
--    - event_kind: cert.issued | cert.renewed | cert.expiring | cert.failed
--    - inline payload fields: tenant_id, domain, cert_version,
--      fingerprint_sha256, not_after_ms, event_kind (never plaintext private key)
--    - target_path: /<worker>/<sub_path> locked to the tenant's worker namespace,
--      bounded by TriggerCtx (default max_depth = 4, hard ceiling = 8) and
--      is_alert_rule suppression.
CREATE OR REPLACE FUNCTION cert.event_contract()
RETURNS TABLE(
  source_prefix text,
  event_kind text,
  payload_fields text,
  includes_private_key boolean
) LANGUAGE sql IMMUTABLE AS $$
  SELECT
    'sys/cert/<domain_norm>'::text,
    'cert.issued'::text,
    'tenant_id,domain,cert_version,fingerprint_sha256,not_after_ms,event_kind'::text,
    false
  UNION ALL
  SELECT
    'sys/cert/<domain_norm>'::text,
    'cert.renewed'::text,
    'tenant_id,domain,cert_version,fingerprint_sha256,not_after_ms,event_kind'::text,
    false
  UNION ALL
  SELECT
    'sys/cert/<domain_norm>'::text,
    'cert.expiring'::text,
    'tenant_id,domain,cert_version,fingerprint_sha256,not_after_ms,event_kind'::text,
    false
  UNION ALL
  SELECT
    'sys/cert/<domain_norm>'::text,
    'cert.failed'::text,
    'tenant_id,domain,cert_version,fingerprint_sha256,not_after_ms,event_kind'::text,
    false
$$;
