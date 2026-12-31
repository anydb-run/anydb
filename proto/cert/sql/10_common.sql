CREATE OR REPLACE FUNCTION cert.account_get(p_cloud text, p_service text, p_account text)
RETURNS bigint AS $$
DECLARE
  v_cloud integer;
  v_service integer;
  v_user bigint;
  v_id bigint;
BEGIN
  INSERT INTO cert.cloud(name) VALUES (p_cloud) ON CONFLICT DO NOTHING;
  SELECT id INTO v_cloud FROM cert.cloud WHERE name=p_cloud;
  INSERT INTO cert.service(cloud_id,name) VALUES (v_cloud,p_service) ON CONFLICT DO NOTHING;
  SELECT id INTO v_service FROM cert.service WHERE cloud_id=v_cloud AND name=p_service;
  INSERT INTO cert.user(name) VALUES (p_account) ON CONFLICT DO NOTHING;
  SELECT id INTO v_user FROM cert.user WHERE name=p_account;
  INSERT INTO cert.account(service_id,user_id) VALUES (v_service,v_user) ON CONFLICT DO NOTHING;
  SELECT id INTO v_id FROM cert.account WHERE service_id=v_service AND user_id=v_user;
  RETURN v_id;
END $$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION cert.task_type_get(p_name text)
RETURNS integer AS $$
DECLARE
  v_id integer;
BEGIN
  SELECT id INTO v_id FROM cert.task_type WHERE name=p_name;
  IF FOUND THEN RETURN v_id; END IF;
  INSERT INTO cert.task_type(name) VALUES (p_name) ON CONFLICT DO NOTHING;
  SELECT id INTO v_id FROM cert.task_type WHERE name=p_name;
  RETURN v_id;
END $$ LANGUAGE plpgsql;

-- Authorization references the order, so it goes first.
CREATE OR REPLACE FUNCTION cert.retire_order(p_job bigint)
RETURNS void AS $$
BEGIN
  DELETE FROM cert.acme_authorization
    WHERE acme_order_id IN (SELECT id FROM cert.acme_order WHERE cert_job_id=p_job);
  DELETE FROM cert.acme_order WHERE cert_job_id=p_job;
END $$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION cert.domain_purge(p_domain bigint)
RETURNS void AS $$
BEGIN
  DELETE FROM cert.cdn_job WHERE cdn_id IN (SELECT id FROM cert.cdn WHERE domain_id=p_domain);
  DELETE FROM cert.cdn WHERE domain_id=p_domain;
  DELETE FROM cert.acme_authorization
    WHERE acme_order_id IN (SELECT id FROM cert.acme_order
      WHERE cert_job_id IN (SELECT id FROM cert.cert_job WHERE domain_id=p_domain));
  DELETE FROM cert.acme_order
    WHERE cert_job_id IN (SELECT id FROM cert.cert_job WHERE domain_id=p_domain);
  DELETE FROM cert.cert_job WHERE domain_id=p_domain;
  DELETE FROM cert.dns_job
    WHERE record_set_id IN (SELECT id FROM cert.challenge_record_set WHERE domain_id=p_domain);
  DELETE FROM cert.challenge_value
    WHERE record_set_id IN (SELECT id FROM cert.challenge_record_set WHERE domain_id=p_domain);
  DELETE FROM cert.challenge_record_set WHERE domain_id=p_domain;
  DELETE FROM cert.cert WHERE domain_id=p_domain;
  DELETE FROM cert.push_job
    WHERE target_id IN (SELECT id FROM cert.push_target WHERE domain_id=p_domain);
  DELETE FROM cert.push_target WHERE domain_id=p_domain;
  DELETE FROM cert.cf_cert
    WHERE cf_hostname_id IN (SELECT id FROM cert.cf_hostname WHERE domain_id=p_domain);
  DELETE FROM cert.cf_hostname WHERE domain_id=p_domain;
  DELETE FROM cert.domain WHERE id=p_domain;
END $$ LANGUAGE plpgsql;

-- Domains that are due for a new order.
CREATE OR REPLACE FUNCTION cert.renewal_domains(p_min integer, p_limit integer)
RETURNS TABLE(due_domain bigint) AS $$
BEGIN
  RETURN QUERY
    SELECT d.id FROM cert.domain d
    WHERE d.active AND d.renew_ts <= p_min
    AND NOT EXISTS (SELECT FROM cert.challenge_record_set r
      JOIN cert.challenge_value v ON v.record_set_id=r.id
      WHERE r.domain_id=d.id AND r.kind=1)
    AND (EXISTS (SELECT FROM cert.cdn WHERE domain_id=d.id AND active)
      OR EXISTS (SELECT FROM cert.push_target WHERE domain_id=d.id AND active))
    AND NOT EXISTS (SELECT FROM cert.cert_job WHERE domain_id=d.id)
    ORDER BY d.renew_ts,d.id LIMIT p_limit;
END $$ LANGUAGE plpgsql;

-- Jobs in backoff whose DNS records are gone and that still have a target.
CREATE OR REPLACE FUNCTION cert.retry_jobs(p_min integer)
RETURNS TABLE(due_job bigint) AS $$
BEGIN
  RETURN QUERY
    SELECT j.id FROM cert.cert_job j
    WHERE j.state=9 AND j.next_ts <= p_min
    AND NOT EXISTS (SELECT FROM cert.challenge_record_set r
      JOIN cert.challenge_value v ON v.record_set_id=r.id
      WHERE r.domain_id=j.domain_id AND r.kind=1)
    AND (EXISTS (SELECT FROM cert.cdn WHERE domain_id=j.domain_id AND active)
      OR EXISTS (SELECT FROM cert.push_target WHERE domain_id=j.domain_id AND active))
    ORDER BY j.next_ts,j.id;
END $$ LANGUAGE plpgsql;

-- Create queued orders, requeue retries and claim due jobs in one call.
CREATE OR REPLACE FUNCTION cert.cert_job_claim(
  p_min integer,
  p_lease integer,
  p_renew integer,
  p_limit integer
)
RETURNS TABLE(job_id bigint, job_domain bigint, job_state smallint, job_expire integer) AS $$
BEGIN
  INSERT INTO cert.cert_job(domain_id,state,expire_ts,next_ts)
    SELECT due_domain,0,p_min + p_lease,p_min FROM cert.renewal_domains(p_min,p_renew)
    ON CONFLICT DO NOTHING;
  UPDATE cert.cert_job j SET id=DEFAULT,state=0,expire_ts=p_min + p_lease
    WHERE j.state=9 AND j.id IN (
      SELECT r.id FROM cert.cert_job r JOIN cert.retry_jobs(p_min) t ON t.due_job=r.id
      WHERE r.state=9 ORDER BY r.next_ts,r.id LIMIT p_limit FOR UPDATE OF r SKIP LOCKED);
  RETURN QUERY
    WITH due AS (
      SELECT j.id FROM cert.cert_job j
      WHERE j.state<>9 AND j.next_ts <= p_min AND j.expire_ts > p_min
      ORDER BY j.next_ts,j.id LIMIT p_limit FOR UPDATE SKIP LOCKED)
    UPDATE cert.cert_job j SET next_ts=p_min + 1 FROM due
    WHERE j.id=due.id
    RETURNING j.id,j.domain_id,j.state,j.expire_ts;
END $$ LANGUAGE plpgsql;

-- Shared retry backoff: 5, 10, 20, 40, 60 minutes, then daily.
CREATE OR REPLACE FUNCTION cert.exhausted(p_prior integer)
RETURNS boolean LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT p_prior >= 5
$$;

CREATE OR REPLACE FUNCTION cert.retry_at(p_min integer,p_prior integer)
RETURNS integer LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT p_min + CASE WHEN cert.exhausted(p_prior) THEN 1440 ELSE least(60,5 << p_prior) END
$$;

CREATE OR REPLACE FUNCTION cert.task_fail(p_name text,p_subject bigint,p_err integer)
RETURNS integer LANGUAGE sql AS $$
  INSERT INTO cert.task_retry AS r(task_type_id,subject_id,attempt,err)
    VALUES (cert.task_type_get(p_name),p_subject,1,p_err)
    ON CONFLICT(task_type_id,subject_id) DO UPDATE SET attempt=r.attempt+1,err=excluded.err
    RETURNING attempt::integer
$$;

CREATE OR REPLACE FUNCTION cert.task_clear(p_name text,p_subject bigint)
RETURNS void LANGUAGE sql AS $$
  DELETE FROM cert.task_retry WHERE subject_id=p_subject AND
    task_type_id=(SELECT id FROM cert.task_type WHERE name=p_name)
$$;

CREATE OR REPLACE FUNCTION cert.task_purge()
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM cert.task_retry r USING cert.task_type t
  WHERE r.task_type_id=t.id AND CASE t.name
    WHEN 'cert_issue' THEN NOT EXISTS (SELECT FROM cert.cert_job WHERE domain_id=r.subject_id)
    WHEN 'cdn_sync' THEN NOT EXISTS (SELECT FROM cert.cdn_job WHERE cdn_id=r.subject_id)
    WHEN 'push_cert' THEN NOT EXISTS (SELECT FROM cert.push_job WHERE target_id=r.subject_id)
    WHEN 'dns_challenge' THEN NOT EXISTS (SELECT FROM cert.dns_job WHERE record_set_id=r.subject_id)
    WHEN 'cf_hostname_check' THEN NOT EXISTS (SELECT FROM cert.cf_hostname WHERE id=r.subject_id)
    ELSE false END;
END $$;

-- Claim the daily cleanup sweep. Returns true only for the first caller of the
-- given UTC day, so duplicate wakeups in that day skip provider inventory.
CREATE OR REPLACE FUNCTION cert.cleanup_claim(p_day integer)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO cert.cleanup_day(day) VALUES (p_day) ON CONFLICT DO NOTHING;
  RETURN FOUND;
END $$;

CREATE OR REPLACE FUNCTION ops.err_add(
  p_module text,
  p_biz_key text,
  p_err_code integer,
  p_err_msg text,
  p_retry integer,
  p_min integer
) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
  v_id bigint;
BEGIN
  INSERT INTO ops.err_log(module,biz_key,err_code,err_msg,retry,occurred_ts,alert_next_ts)
    VALUES(p_module,p_biz_key,p_err_code,left(coalesce(p_err_msg,''),500),p_retry,p_min,p_min)
    RETURNING id INTO v_id;
  RETURN v_id;
END $$;

CREATE OR REPLACE FUNCTION ops.alert_claim(p_min integer,p_lease integer,p_limit integer)
RETURNS TABLE(id bigint,module text,biz_key text,err_code integer,err_msg text,retry smallint,occurred_ts integer)
LANGUAGE plpgsql AS $$
BEGIN
  RETURN QUERY
    WITH due AS (
      SELECT e.id FROM ops.err_log e
      WHERE NOT e.alert_sent AND e.alert_next_ts <= p_min
      ORDER BY e.alert_next_ts,e.id LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    UPDATE ops.err_log e SET alert_next_ts=p_min+p_lease FROM due
    WHERE e.id=due.id
    RETURNING e.id,e.module,e.biz_key,e.err_code,e.err_msg,e.retry,e.occurred_ts;
END $$;

CREATE OR REPLACE FUNCTION ops.alert_finish(p_min integer,p_lease integer,p_result jsonb)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  item record;
  prior integer;
BEGIN
  FOR item IN
    SELECT e.id,e.alert_retry,(c->>1)::integer AS err
    FROM ops.err_log e
    JOIN jsonb_array_elements(p_result) c ON e.id=(c->>0)::bigint
    WHERE e.alert_next_ts=p_min+p_lease AND NOT e.alert_sent
    ORDER BY e.id FOR UPDATE OF e
  LOOP
    IF item.err=0 THEN
      UPDATE ops.err_log SET alert_sent=true WHERE id=item.id;
      CONTINUE;
    END IF;
    prior := item.alert_retry;
    UPDATE ops.err_log SET alert_retry=prior+1,
      alert_next_ts=cert.retry_at(p_min,prior) WHERE id=item.id;
  END LOOP;
END $$;
