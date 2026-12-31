-- Push queue: each target has at most one generation. next_ts is both the
-- next run time and the lease token. A replaced job gets a new identity.
CREATE OR REPLACE FUNCTION cert.push_claim(
  p_min integer,p_lease integer,p_limit integer
) RETURNS TABLE(
  job_id bigint,target_id bigint,kind smallint,endpoint text,
  domain text,crt text,key text
) LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM cert.push_job j WHERE NOT EXISTS (
    SELECT FROM cert.push_target t JOIN cert.domain d ON d.id=t.domain_id
      JOIN cert.cert c ON c.domain_id=t.domain_id
    WHERE t.id=j.target_id AND t.active AND d.active);
  WITH due AS (
    UPDATE cert.push_target t SET reconcile_ts=0
    WHERE t.active AND t.reconcile_ts>0 AND t.reconcile_ts<=p_min
      AND EXISTS (SELECT FROM cert.domain d JOIN cert.cert c ON c.domain_id=d.id
        WHERE d.id=t.domain_id AND d.active)
    RETURNING id)
  INSERT INTO cert.push_job(target_id) SELECT id FROM due ON CONFLICT DO NOTHING;
  RETURN QUERY
    WITH due AS (
      SELECT j.id,j.target_id FROM cert.push_job j
      WHERE j.next_ts<=p_min
      ORDER BY j.next_ts,j.id LIMIT p_limit FOR UPDATE OF j SKIP LOCKED)
    UPDATE cert.push_job j SET next_ts=p_lease
    FROM due,cert.push_target t,cert.domain d,cert.cert c
    WHERE j.id=due.id AND t.id=j.target_id AND t.active AND d.active
      AND d.id=t.domain_id AND c.domain_id=t.domain_id
    RETURNING j.id,j.target_id,t.kind,t.endpoint,d.domain,c.crt,c.key;
END $$;

CREATE OR REPLACE FUNCTION cert.push_finish(
  p_min integer,p_lease integer,p_result jsonb
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  item record;
  prior integer;
BEGIN
  FOR item IN
    SELECT j.id,j.target_id,(c->>1)::integer AS err
    FROM cert.push_job j
    JOIN cert.push_target t ON t.id=j.target_id
    JOIN jsonb_array_elements(p_result) c ON j.id=(c->>0)::bigint
    WHERE j.next_ts=p_lease
    ORDER BY j.id FOR UPDATE OF j,t
  LOOP
    IF item.err<>0 THEN
      prior := cert.task_fail('push_cert',item.target_id,item.err)-1;
      IF NOT cert.exhausted(prior) THEN
        UPDATE cert.push_job SET next_ts=cert.retry_at(p_min,prior) WHERE id=item.id;
        CONTINUE;
      END IF;
      UPDATE cert.push_target SET reconcile_ts=cert.retry_at(p_min,prior)
        WHERE id=item.target_id;
      PERFORM ops.err_add('cert.push',item.target_id::text,item.err,
        'certificate push exhausted',prior,p_min);
    END IF;
    DELETE FROM cert.push_job WHERE id=item.id;
    PERFORM cert.task_clear('push_cert',item.target_id);
  END LOOP;
END $$;

CREATE OR REPLACE FUNCTION cert.cert_push_enqueue() RETURNS trigger AS $$
BEGIN
  IF TG_OP='UPDATE' AND (OLD.crt,OLD.key,OLD.update_ts) IS NOT DISTINCT FROM (NEW.crt,NEW.key,NEW.update_ts)
    THEN RETURN NEW; END IF;
  PERFORM id FROM cert.push_target WHERE domain_id=NEW.domain_id AND active ORDER BY id FOR UPDATE;
  DELETE FROM cert.task_retry WHERE task_type_id=(SELECT id FROM cert.task_type WHERE name='push_cert')
    AND subject_id IN (SELECT id FROM cert.push_target WHERE domain_id=NEW.domain_id AND active);
  UPDATE cert.push_target SET reconcile_ts=0
    WHERE domain_id=NEW.domain_id AND active AND reconcile_ts>0;
  INSERT INTO cert.push_job(target_id)
    SELECT id FROM cert.push_target WHERE domain_id=NEW.domain_id AND active
    ON CONFLICT(target_id) DO UPDATE SET id=DEFAULT,next_ts=0;
  RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION cert.push_target_enqueue() RETURNS trigger AS $$
BEGIN
  IF TG_OP='UPDATE' AND OLD.active=NEW.active THEN RETURN NEW; END IF;
  DELETE FROM cert.task_retry WHERE task_type_id=(SELECT id FROM cert.task_type WHERE name='push_cert')
    AND subject_id=NEW.id;
  IF NOT NEW.active THEN
    DELETE FROM cert.push_job WHERE target_id=NEW.id;
  ELSIF EXISTS (SELECT FROM cert.cert c JOIN cert.domain d ON d.id=c.domain_id
    WHERE c.domain_id=NEW.domain_id AND d.active) THEN
    INSERT INTO cert.push_job(target_id) VALUES (NEW.id)
    ON CONFLICT(target_id) DO UPDATE SET id=DEFAULT,next_ts=0;
  END IF;
  RETURN NEW;
END $$ LANGUAGE plpgsql;
