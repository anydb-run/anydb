CREATE OR REPLACE FUNCTION cert.cdn_claim(
  p_min integer,
  p_lease integer,
  p_limit integer
)
RETURNS TABLE(job_id bigint, job_cdn bigint, job_crt text, job_key text) AS $$
BEGIN
  DELETE FROM cert.cdn_job j WHERE NOT EXISTS (
    SELECT FROM cert.cdn b JOIN cert.domain d ON d.id=b.domain_id
      JOIN cert.cert c ON c.domain_id=b.domain_id
    WHERE b.id=j.cdn_id AND b.active AND d.active);
  WITH due AS (
    UPDATE cert.cdn SET reconcile_ts=0
    WHERE active AND reconcile_ts > 0 AND reconcile_ts <= p_min
    RETURNING id)
  INSERT INTO cert.cdn_job(cdn_id) SELECT id FROM due ON CONFLICT DO NOTHING;
  RETURN QUERY
    WITH due AS (
      SELECT id FROM cert.cdn_job
      WHERE next_ts <= p_min ORDER BY next_ts,id LIMIT p_limit FOR UPDATE SKIP LOCKED)
    UPDATE cert.cdn_job j SET next_ts=p_lease
    FROM due,cert.cdn b LEFT JOIN cert.cert c ON c.domain_id=b.domain_id
    WHERE j.id=due.id AND j.cdn_id=b.id
    RETURNING j.id,j.cdn_id,c.crt,c.key;
END $$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION cert.cert_cdn_enqueue() RETURNS trigger AS $$
BEGIN
  IF TG_OP='UPDATE' AND (OLD.crt,OLD.key) IS NOT DISTINCT FROM (NEW.crt,NEW.key)
    THEN RETURN NEW; END IF;
  -- Bindings precede jobs and retry rows in every writer.
  PERFORM id FROM cert.cdn WHERE domain_id=NEW.domain_id AND active ORDER BY id FOR UPDATE;
  DELETE FROM cert.task_retry WHERE task_type_id=(SELECT id FROM cert.task_type WHERE name='cdn_sync')
    AND subject_id IN (SELECT id FROM cert.cdn WHERE domain_id=NEW.domain_id AND active);
  UPDATE cert.cdn SET reconcile_ts=0 WHERE domain_id=NEW.domain_id AND active AND reconcile_ts > 0;
  INSERT INTO cert.cdn_job (cdn_id)
  SELECT b.id FROM cert.cdn b WHERE b.domain_id=NEW.domain_id AND b.active
  ON CONFLICT (cdn_id) DO UPDATE SET id = DEFAULT, next_ts = 0;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION cert.cdn_bind_enqueue() RETURNS trigger AS $$
BEGIN
  IF TG_OP='UPDATE' AND OLD.active=NEW.active THEN RETURN NEW; END IF;
  DELETE FROM cert.task_retry WHERE task_type_id=(SELECT id FROM cert.task_type WHERE name='cdn_sync')
    AND subject_id=NEW.id;
  IF NOT NEW.active THEN
    DELETE FROM cert.cdn_job WHERE cdn_id = NEW.id;
  ELSIF EXISTS (SELECT FROM cert.cert WHERE domain_id=NEW.domain_id) THEN
    INSERT INTO cert.cdn_job (cdn_id) VALUES (NEW.id)
    ON CONFLICT (cdn_id) DO UPDATE SET id = DEFAULT, next_ts = 0;
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Results contain only [job ID, error code]. Lock bindings before job rows.

CREATE OR REPLACE FUNCTION cert.cdn_finish(p_min integer,p_lease integer,p_result jsonb)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  item record;
  prior integer;
BEGIN
  FOR item IN
    SELECT j.id,j.cdn_id,(c->>1)::integer AS err
    FROM cert.cdn b
    JOIN cert.cdn_job j ON j.cdn_id=b.id
    JOIN jsonb_array_elements(p_result) c ON j.id=(c->>0)::bigint
    WHERE j.next_ts=p_lease
    ORDER BY b.id FOR UPDATE OF b,j
  LOOP
    IF item.err<>0 THEN
      prior := cert.task_fail('cdn_sync',item.cdn_id,item.err)-1;
      IF NOT cert.exhausted(prior) THEN
        UPDATE cert.cdn_job SET next_ts=cert.retry_at(p_min,prior) WHERE id=item.id;
        CONTINUE;
      END IF;
      UPDATE cert.cdn SET reconcile_ts=cert.retry_at(p_min,prior) WHERE id=item.cdn_id;
      PERFORM ops.err_add('cert.cdn',item.cdn_id::text,item.err,'CDN certificate sync exhausted',prior,p_min);
    END IF;
    DELETE FROM cert.cdn_job WHERE id=item.id;
    PERFORM cert.task_clear('cdn_sync',item.cdn_id);
  END LOOP;
END $$;
