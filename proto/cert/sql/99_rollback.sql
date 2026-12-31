-- Rollback stops scheduled scans and worker wakeup triggers. Tables, existing
-- certificates, bindings and task history stay untouched so a later deploy can
-- resume from the same state. Every statement is idempotent.

-- Remove the scan schedule only when pg_cron is installed and the job exists.
-- The lookup keeps repeated rollbacks from raising on a missing job name.
DO $$
DECLARE
  v_jobname text;
BEGIN
  IF to_regclass('cron.job') IS NOT NULL AND EXISTS (
    SELECT FROM pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = 'cron' AND p.proname = 'unschedule'
  ) THEN
    FOR v_jobname IN SELECT jobname FROM cron.job WHERE jobname = 'cert-scan'
    LOOP
      PERFORM cron.unschedule(v_jobname);
    END LOOP;
  END IF;
END $$;

-- Drop only the event-driven wakeup triggers. The enqueue triggers stay so
-- queue rows keep matching certificate state; they never wake a worker.
DROP TRIGGER IF EXISTS trg_cert_scan_wake ON cert.cert;
DROP TRIGGER IF EXISTS trg_push_wake ON cert.push_target;
DROP TRIGGER IF EXISTS trg_alert_wake ON ops.err_log;
