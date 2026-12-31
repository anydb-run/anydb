CREATE OR REPLACE FUNCTION cert.dns_claim(
  p_min integer,
  p_lease integer,
  p_batch integer
)
RETURNS TABLE(
  due_record bigint,
  due_domain bigint,
  due_kind smallint,
  due_job bigint,
  due_name text,
  due_account bigint
) AS $$
BEGIN
  INSERT INTO cert.dns_job(record_set_id,next_ts)
    SELECT r.id,p_min FROM cert.challenge_record_set r
    WHERE r.lease_ts <= p_min
    AND EXISTS (SELECT FROM cert.challenge_value c
      WHERE c.record_set_id=r.id AND c.expire_ts <= p_min)
    AND NOT EXISTS (SELECT FROM cert.dns_job dj WHERE dj.record_set_id=r.id)
    ON CONFLICT DO NOTHING;
  RETURN QUERY
    WITH due AS (
      SELECT r.id,r.domain_id,r.kind,j.id AS dns_job_id,d.domain,d.account_id
      FROM cert.dns_job j
      JOIN cert.challenge_record_set r ON r.id=j.record_set_id
      JOIN cert.domain d ON d.id=r.domain_id
      WHERE j.next_ts <= p_min AND r.lease_ts <= p_min
      AND EXISTS (SELECT FROM cert.challenge_value c
        WHERE c.record_set_id=r.id AND c.expire_ts <= p_min)
      ORDER BY j.next_ts,r.id LIMIT p_batch FOR UPDATE OF r SKIP LOCKED)
    UPDATE cert.challenge_record_set r SET lease_ts=p_min + p_lease FROM due
    WHERE r.id=due.id
    RETURNING r.id,due.domain_id,due.kind,due.dns_job_id,due.domain,due.account_id;
  RETURN QUERY
    WITH due AS (
      SELECT r.id,r.domain_id,r.kind,j.id AS dns_job_id,d.domain,d.account_id
      FROM cert.dns_job j
      JOIN cert.challenge_record_set r ON r.id=j.record_set_id
      JOIN cert.domain d ON d.id=r.domain_id
      WHERE j.next_ts <= p_min AND r.lease_ts <= p_min
      AND NOT EXISTS (SELECT FROM cert.challenge_value c
        WHERE c.record_set_id=r.id AND c.expire_ts <= p_min)
      ORDER BY j.next_ts,r.id LIMIT p_batch FOR UPDATE OF r SKIP LOCKED)
    UPDATE cert.challenge_record_set r SET lease_ts=p_min + p_lease FROM due
    WHERE r.id=due.id
    RETURNING r.id,due.domain_id,due.kind,due.dns_job_id,due.domain,due.account_id;
END $$ LANGUAGE plpgsql;

-- The whole status page in one round trip. Identities are text so JSON cannot
-- lose 64-bit precision.
CREATE OR REPLACE FUNCTION cert.domain_state()
RETURNS jsonb AS $$
DECLARE
  v_domain jsonb;
BEGIN
  SELECT coalesce(jsonb_agg(jsonb_build_object(
    'id', d.id::text,
    'domain', d.domain,
    'cloud', cl.name,
    'service', sv.name,
    'expire_ts', ce.expire_ts,
    'update_ts', ce.update_ts,
    'state', j.state,
    'next_ts', j.next_ts,
    'deadline', j.expire_ts,
    'retry', coalesce(t.attempt,0),
    'err', coalesce(t.err,0),
    'dns_li', coalesce((
      SELECT jsonb_agg(jsonb_build_object(
        'kind', r.kind,
        'lease_ts', r.lease_ts,
        'next_ts', dj.next_ts,
        'retry', coalesce(dt.attempt,0)) ORDER BY r.kind)
      FROM cert.challenge_record_set r
      LEFT JOIN cert.dns_job dj ON dj.record_set_id=r.id
      LEFT JOIN cert.task_type dtt ON dtt.name='dns_challenge'
      LEFT JOIN cert.task_retry dt ON dt.task_type_id=dtt.id AND dt.subject_id=r.id
      WHERE r.domain_id=d.id
      AND EXISTS (SELECT FROM cert.challenge_value WHERE record_set_id=r.id)
    ), '[]'::jsonb),
    'cdn_li', coalesce((
      SELECT jsonb_agg(jsonb_build_object(
        'id', b.id::text,
        'job_id', cj.id::text,
        'cloud', bcl.name,
        'service', bsv.name,
        'next_ts', cj.next_ts,
        'retry', coalesce(ct.attempt,0),
        'err', coalesce(ct.err,0)) ORDER BY b.id)
      FROM cert.cdn b
      JOIN cert.account ba ON ba.id=b.account_id
      JOIN cert.service bsv ON bsv.id=ba.service_id
      JOIN cert.cloud bcl ON bcl.id=bsv.cloud_id
      LEFT JOIN cert.cdn_job cj ON cj.cdn_id=b.id
      LEFT JOIN cert.task_type ctt ON ctt.name='cdn_sync'
      LEFT JOIN cert.task_retry ct ON ct.task_type_id=ctt.id AND ct.subject_id=b.id
      WHERE b.domain_id=d.id AND b.active
    ), '[]'::jsonb)
  ) ORDER BY d.id), '[]'::jsonb)
  INTO v_domain
  FROM cert.domain d
  JOIN cert.account a ON a.id=d.account_id
  JOIN cert.service sv ON sv.id=a.service_id
  JOIN cert.cloud cl ON cl.id=sv.cloud_id
  LEFT JOIN cert.cert ce ON ce.domain_id=d.id
  LEFT JOIN cert.cert_job j ON j.domain_id=d.id
  LEFT JOIN cert.task_type tt ON tt.name='cert_issue'
  LEFT JOIN cert.task_retry t ON t.task_type_id=tt.id AND t.subject_id=d.id
  WHERE d.active;
  RETURN v_domain;
END $$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION cert.view_state()
RETURNS jsonb AS $$
DECLARE
  v_saas jsonb;
BEGIN
  SELECT coalesce(jsonb_agg(jsonb_build_object(
    'hostname', d.domain,
    'host_status', f.status,
    'ssl_status', s.status,
    'expire_ts', s.expire_ts,
    'check_ts', f.check_ts,
    'next_ts', f.next_ts,
    'retry', coalesce(t.attempt,0),
    'err', coalesce(t.err,0)) ORDER BY d.id), '[]'::jsonb)
  INTO v_saas
  FROM cert.cf_hostname f
  JOIN cert.domain d ON d.id=f.domain_id
  LEFT JOIN cert.cf_cert s ON s.cf_hostname_id=f.id
  LEFT JOIN cert.task_type tt ON tt.name='cf_hostname_check'
  LEFT JOIN cert.task_retry t ON t.task_type_id=tt.id AND t.subject_id=f.id
  WHERE d.active;

  RETURN jsonb_build_array(cert.domain_state(), v_saas);
END $$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION cert.challenge_enqueue(
  p_domain bigint,p_kind integer,p_value text,p_min integer,p_deadline integer
) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
  v_record bigint;
  v_value bigint;
BEGIN
  INSERT INTO cert.challenge_record_set(domain_id,kind) VALUES (p_domain,p_kind)
    ON CONFLICT(domain_id,kind) DO UPDATE SET kind=excluded.kind RETURNING id INTO v_record;
  INSERT INTO cert.dns_job(record_set_id,next_ts) VALUES(v_record,p_min)
    ON CONFLICT(record_set_id) DO UPDATE SET id=DEFAULT,next_ts=excluded.next_ts;
  PERFORM cert.task_clear('dns_challenge',v_record);
  INSERT INTO cert.challenge_value(record_set_id,value,expire_ts) VALUES(v_record,p_value,p_deadline)
    ON CONFLICT(record_set_id,value) DO UPDATE SET expire_ts=excluded.expire_ts
    RETURNING id INTO v_value;
  RETURN v_value;
END $$;

CREATE OR REPLACE FUNCTION cert.challenge_release(p_domain bigint,p_kind integer,p_min integer)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  v_record bigint;
BEGIN
  SELECT id INTO v_record FROM cert.challenge_record_set
    WHERE domain_id=p_domain AND kind=p_kind FOR UPDATE;
  IF NOT FOUND THEN RETURN; END IF;
  UPDATE cert.challenge_value SET expire_ts=p_min
    WHERE record_set_id=v_record AND expire_ts>p_min;
  IF FOUND THEN
    PERFORM cert.task_clear('dns_challenge',v_record);
    UPDATE cert.dns_job SET next_ts=p_min WHERE record_set_id=v_record;
  END IF;
END $$;

-- Check the generation and lease before touching the order or its retry count.
CREATE OR REPLACE FUNCTION cert.job_fail(p_job bigint,p_min integer,p_err integer,p_lease integer)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
  v_domain bigint;
  v_prior integer;
  v_next integer;
BEGIN
  SELECT domain_id INTO v_domain FROM cert.cert_job
    WHERE id=p_job AND next_ts=p_lease AND state<>9
      AND (p_err=1 OR state<>3) FOR UPDATE;
  IF NOT FOUND THEN RETURN false; END IF;
  v_prior := cert.task_fail('cert_issue',v_domain,p_err)-1;
  v_next := cert.retry_at(p_min,v_prior);
  PERFORM cert.retire_order(p_job);
  IF cert.exhausted(v_prior) THEN
    PERFORM cert.task_clear('cert_issue',v_domain);
    PERFORM ops.err_add('cert.issue',v_domain::text,p_err,'certificate issuance exhausted',v_prior,p_min);
    UPDATE cert.domain SET renew_ts=v_next WHERE id=v_domain;
    DELETE FROM cert.cert_job WHERE id=p_job;
  ELSE
    UPDATE cert.cert_job SET state=9,next_ts=v_next WHERE id=p_job;
  END IF;
  PERFORM cert.challenge_release(v_domain,1,p_min);
  RETURN true;
END $$;

-- Sweep expired orders and return only the fields needed for each next step.
CREATE OR REPLACE FUNCTION cert.acme_claim(p_min integer)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
  v_job record;
  v_rows jsonb;
BEGIN
  FOR v_job IN SELECT id,next_ts FROM cert.cert_job WHERE state<>9 AND expire_ts<=p_min
    ORDER BY expire_ts,id LIMIT 16 FOR UPDATE SKIP LOCKED
  LOOP
    PERFORM cert.job_fail(v_job.id,p_min,1,v_job.next_ts);
  END LOOP;
  SELECT jsonb_agg(jsonb_build_array(j.job_id::text,j.job_domain::text,j.job_state,
    CASE WHEN j.job_state>=2 THEN o.order_url END,
    CASE WHEN j.job_state>=2 THEN o.finalize_url END,
    o.pending_key IS NOT NULL,
    CASE WHEN j.job_state=1 THEN (
      SELECT jsonb_agg(jsonb_build_array(a.url,c.value) ORDER BY a.id)
      FROM cert.acme_authorization a JOIN cert.challenge_value c ON c.id=a.challenge_id
      WHERE a.acme_order_id=o.id) END,
    CASE WHEN j.job_state=3 THEN o.pending_csr END)) INTO v_rows
  FROM cert.cert_job_claim(p_min,15,2,4) j
  LEFT JOIN cert.acme_order o ON o.cert_job_id=j.job_id;
  RETURN coalesce(v_rows,'[]'::jsonb);
END $$;

CREATE OR REPLACE FUNCTION cert.acme_open(
  p_job bigint,p_min integer,p_order text,p_url text,p_items jsonb
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  v_domain bigint;
  v_deadline integer;
  v_order bigint;
BEGIN
  UPDATE cert.cert_job SET state=CASE WHEN jsonb_array_length(p_items)>0 THEN 1 ELSE 2 END
    WHERE id=p_job AND state=0 AND next_ts=p_min+1
    RETURNING domain_id,expire_ts INTO v_domain,v_deadline;
  IF NOT FOUND THEN RETURN; END IF;
  INSERT INTO cert.acme_order(cert_job_id,order_url,finalize_url)
    VALUES (p_job,p_order,p_url) RETURNING id INTO v_order;
  INSERT INTO cert.acme_authorization(acme_order_id,challenge_id,url)
    SELECT v_order,cert.challenge_enqueue(v_domain,1,item->>1,p_min,v_deadline),item->>0
    FROM jsonb_array_elements(p_items) item;
END $$;

-- Store the key before contacting the CA. A lost reply must not cause a second finalize.
CREATE OR REPLACE FUNCTION cert.acme_prepare(
  p_job bigint,p_min integer,p_key text,p_csr text
)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  IF p_key IS NULL OR p_csr IS NULL THEN RETURN false; END IF;
  UPDATE cert.cert_job SET state=3 WHERE id=p_job AND state=2 AND next_ts=p_min+1;
  IF NOT FOUND THEN RETURN false; END IF;
  UPDATE cert.acme_order SET pending_key=p_key,pending_csr=p_csr
    WHERE cert_job_id=p_job;
  IF NOT FOUND THEN RAISE EXCEPTION 'Missing ACME order'; END IF;
  RETURN true;
END $$;

CREATE OR REPLACE FUNCTION cert.acme_save(
  p_job bigint,p_min integer,p_crt text,p_expire integer,p_renew integer
) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  v_domain bigint;
  v_key text;
BEGIN
  SELECT j.domain_id,o.pending_key INTO v_domain,v_key
    FROM cert.cert_job j JOIN cert.acme_order o ON o.cert_job_id=j.id
    WHERE j.id=p_job AND j.state=3 AND j.next_ts=p_min+1 AND o.pending_key IS NOT NULL
    FOR UPDATE OF j;
  IF NOT FOUND THEN RETURN; END IF;
  PERFORM cert.retire_order(p_job);
  DELETE FROM cert.cert_job WHERE id=p_job;
  PERFORM cert.task_clear('cert_issue',v_domain);
  INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts)
    VALUES(v_domain,p_crt,v_key,p_expire,p_min)
    ON CONFLICT(domain_id) DO UPDATE SET crt=excluded.crt,key=excluded.key,
      expire_ts=excluded.expire_ts,update_ts=excluded.update_ts;
  UPDATE cert.domain SET renew_ts=p_renew WHERE id=v_domain;
  PERFORM cert.challenge_release(v_domain,1,p_min);
END $$;

-- Resolve the full site snapshot atomically. Payloads contain identities only.
-- p_site rows are [domain, DNS index, CDN indices] into the 1-based account list.
CREATE OR REPLACE FUNCTION cert.domain_sync(p_account jsonb, p_site jsonb)
RETURNS TABLE(site_id text, dns_id text, cdn_li jsonb) AS $$
DECLARE
  v_account bigint[];
  v_changed boolean;
  v_job record;
  v_domain bigint;
BEGIN
  -- Serialize cold starts and account reclamation without blocking readers.
  LOCK TABLE cert.account IN EXCLUSIVE MODE;

  SELECT array_agg(coalesce(a.id,cert.account_get(x->>0,x->>1,x->>2)) ORDER BY n)
    INTO v_account FROM jsonb_array_elements(p_account) WITH ORDINALITY AS t(x,n)
    LEFT JOIN cert.cloud c ON c.name=x->>0
    LEFT JOIN cert.service s ON s.cloud_id=c.id AND s.name=x->>1
    LEFT JOIN cert.user u ON u.name=x->>2
    LEFT JOIN cert.account a ON a.service_id=s.id AND a.user_id=u.id;

  INSERT INTO cert.domain(domain,account_id)
    SELECT x->>0,v_account[(x->>1)::integer] FROM jsonb_array_elements(p_site) x
    LEFT JOIN cert.domain d ON d.domain=x->>0
    WHERE d.id IS NULL OR NOT d.active OR d.account_id<>v_account[(x->>1)::integer]
    ON CONFLICT(domain) DO UPDATE SET account_id=excluded.account_id,active=true;
  v_changed := FOUND;

  WITH desired AS (
    SELECT d.id AS domain_id,v_account[k::integer] AS account_id
    FROM jsonb_array_elements(p_site) x
    JOIN cert.domain d ON d.domain=x->>0
    CROSS JOIN LATERAL jsonb_array_elements_text(x->2) k
  ), enabled AS (
    INSERT INTO cert.cdn(domain_id,account_id)
      SELECT w.domain_id,w.account_id FROM desired w
      LEFT JOIN cert.cdn b USING(domain_id,account_id)
      WHERE b.id IS NULL OR NOT b.active
      ON CONFLICT(domain_id,account_id) DO UPDATE SET active=true,reconcile_ts=0
  )
  UPDATE cert.cdn b SET active=false WHERE b.active AND NOT EXISTS (
    SELECT FROM desired w WHERE w.domain_id=b.domain_id AND w.account_id=b.account_id);
  v_changed := v_changed OR FOUND;

  UPDATE cert.domain d SET active=false,renew_ts=0 WHERE d.active
    AND NOT EXISTS (SELECT FROM jsonb_array_elements(p_site) x WHERE x->>0=d.domain);
  IF FOUND OR v_changed THEN
    FOR v_job IN SELECT j.id,j.domain_id FROM cert.cert_job j
      JOIN cert.domain d ON d.id=j.domain_id
      WHERE NOT d.active OR (
        NOT EXISTS (SELECT FROM cert.cdn b WHERE b.domain_id=j.domain_id AND b.active)
        AND NOT EXISTS (SELECT FROM cert.push_target t
          WHERE t.domain_id=j.domain_id AND t.active))
      ORDER BY j.id FOR UPDATE OF j
    LOOP
      PERFORM cert.retire_order(v_job.id);
      DELETE FROM cert.cert_job WHERE id=v_job.id;
      UPDATE cert.challenge_value v SET expire_ts=0 FROM cert.challenge_record_set r
        WHERE r.id=v.record_set_id AND r.domain_id=v_job.domain_id AND r.kind=1;
    END LOOP;

    -- Preserve the DNS account until outstanding TXT records are cleaned up.
    DELETE FROM cert.cert c USING cert.domain d WHERE d.id=c.domain_id AND NOT d.active;
    UPDATE cert.challenge_value v SET expire_ts=0
      FROM cert.challenge_record_set r JOIN cert.domain d ON d.id=r.domain_id
      WHERE r.id=v.record_set_id AND NOT d.active AND v.expire_ts<>0;
    v_changed := true;
  END IF;

  FOR v_domain IN SELECT d.id FROM cert.domain d WHERE NOT d.active AND NOT EXISTS (
    SELECT FROM cert.challenge_record_set r JOIN cert.challenge_value v ON v.record_set_id=r.id
    WHERE r.domain_id=d.id) ORDER BY d.id FOR UPDATE
  LOOP
    PERFORM cert.domain_purge(v_domain);
    v_changed := true;
  END LOOP;

  IF v_changed THEN
    PERFORM cert.task_purge();
    DELETE FROM cert.account a WHERE NOT EXISTS (SELECT FROM cert.domain WHERE account_id=a.id)
      AND NOT EXISTS (SELECT FROM cert.cdn WHERE account_id=a.id);
    DELETE FROM cert.user u WHERE NOT EXISTS (SELECT FROM cert.account WHERE user_id=u.id);
  END IF;

  RETURN QUERY
    SELECT d.id::text,d.account_id::text,(
      SELECT coalesce(jsonb_agg(b.id::text ORDER BY idx),'[]'::jsonb)
      FROM jsonb_array_elements_text(x->2) WITH ORDINALITY AS bindings(k,idx)
      JOIN cert.cdn b ON b.domain_id=d.id AND b.account_id=v_account[k::integer])
    FROM jsonb_array_elements(p_site) WITH ORDINALITY AS sites(x,n)
    JOIN cert.domain d ON d.domain=x->>0 ORDER BY n;
END $$ LANGUAGE plpgsql STRICT;

-- Each TXT group is leased together with the exact values seen at claim time.
CREATE OR REPLACE FUNCTION cert.dns_batch(p_min integer)
RETURNS jsonb LANGUAGE sql AS $$
  SELECT coalesce(jsonb_agg(jsonb_build_array(due_record::text,due_domain::text,
    due_kind,due_job::text,due_name,due_account::text,(
      SELECT jsonb_agg(jsonb_build_array(c.id::text,c.value,c.owned,c.expire_ts) ORDER BY c.id)
      FROM cert.challenge_value c WHERE c.record_set_id=due_record
    ))),'[]'::jsonb) FROM cert.dns_claim(p_min,2,2)
$$;

-- Commit the ownership decision before contacting the provider to write TXT.
DROP FUNCTION IF EXISTS cert.dns_own(bigint,bigint,integer,jsonb);
CREATE OR REPLACE FUNCTION cert.dns_own(p_min integer,p_groups jsonb)
RETURNS SETOF text LANGUAGE plpgsql AS $$
DECLARE
  item record;
BEGIN
  FOR item IN
    SELECT r.id,g->2 AS vals FROM jsonb_array_elements(p_groups) g
    JOIN cert.challenge_record_set r ON r.id=(g->>0)::bigint
    JOIN cert.dns_job j ON j.record_set_id=r.id AND j.id=(g->>1)::bigint
    WHERE r.lease_ts=p_min+2 ORDER BY r.id FOR UPDATE OF r,j
  LOOP
    -- Validate each group independently. Lock values in a stable order.
    IF (SELECT count(*) FROM (
      SELECT c.id FROM cert.challenge_value c
      JOIN jsonb_array_elements(item.vals) v ON c.id=(v->>0)::bigint
      WHERE c.record_set_id=item.id AND c.expire_ts=(v->>1)::integer
        AND c.owned IS NOT DISTINCT FROM (v->>2)::boolean
        AND (c.expire_ts>p_min OR c.owned)
      ORDER BY c.id FOR UPDATE OF c
    ) valid)<>jsonb_array_length(item.vals) THEN CONTINUE; END IF;
    UPDATE cert.challenge_value c SET owned=(v->>3)::boolean
      FROM jsonb_array_elements(item.vals) v WHERE c.id=(v->>0)::bigint
        AND c.record_set_id=item.id AND c.owned IS NULL;
    RETURN NEXT item.id::text;
  END LOOP;
END $$;

-- Rows contain record, job, result (0 done, 1 error, 2 awaiting confirmation), expired ids.
CREATE OR REPLACE FUNCTION cert.dns_finish(p_min integer,p_results jsonb)
RETURNS TABLE(failed_record text,gave_up boolean) LANGUAGE plpgsql AS $$
DECLARE
  v_row jsonb;
  v_record bigint;
  v_job bigint;
  v_status integer;
  v_prior integer;
  v_next integer;
  v_deadline integer;
  v_expired bigint[];
BEGIN
  FOR v_row IN SELECT value FROM jsonb_array_elements(p_results)
  LOOP
    v_record := (v_row->>0)::bigint;
    v_job := (v_row->>1)::bigint;
    v_status := (v_row->>2)::integer;
    PERFORM FROM cert.challenge_record_set r JOIN cert.dns_job j ON j.record_set_id=r.id
      WHERE r.id=v_record AND r.lease_ts=p_min+2 AND j.id=v_job FOR UPDATE OF r,j;
    IF NOT FOUND THEN CONTINUE; END IF;

    v_next := 0;
    IF v_status=2 THEN
      UPDATE cert.dns_job SET next_ts=p_min+1 WHERE id=v_job;
      UPDATE cert.challenge_record_set SET lease_ts=0 WHERE id=v_record;
      CONTINUE;
    END IF;
    IF v_status<>0 THEN
      v_prior := cert.task_fail('dns_challenge',v_record,0)-1;
      v_next := cert.retry_at(p_min,v_prior);
      IF v_status=1 AND cert.exhausted(v_prior) THEN
        PERFORM ops.err_add('cert.dns',v_record::text,1,'DNS challenge cleanup exhausted',v_prior,p_min);
        RETURN QUERY SELECT v_record::text,cert.exhausted(v_prior);
      ELSE
        SELECT min(expire_ts) INTO v_deadline FROM cert.challenge_value WHERE record_set_id=v_record;
        UPDATE cert.dns_job SET next_ts=CASE WHEN v_deadline>p_min
          THEN least(v_next,v_deadline) ELSE v_next END WHERE id=v_job;
        UPDATE cert.challenge_record_set SET lease_ts=0 WHERE id=v_record;
        CONTINUE;
      END IF;
    ELSIF jsonb_array_length(v_row->3)>0 THEN
      SELECT array_agg(id) INTO v_expired FROM cert.challenge_value
        WHERE record_set_id=v_record AND expire_ts<=p_min
          AND id IN (SELECT value::bigint FROM jsonb_array_elements_text(v_row->3));
      DELETE FROM cert.acme_authorization WHERE challenge_id=ANY(v_expired);
      DELETE FROM cert.challenge_value WHERE id=ANY(v_expired);
    END IF;
    PERFORM cert.task_clear('dns_challenge',v_record);
    UPDATE cert.challenge_record_set SET lease_ts=v_next WHERE id=v_record;
    DELETE FROM cert.dns_job WHERE id=v_job;
  END LOOP;
END $$;

-- Keep slow provider calls outside the transaction. Each row is one outcome:
-- [job, 0, order, finalize, challenges], [job, 1], [job, 2, key], [job, 3, crt, expiry, renewal], [job, 9].
CREATE OR REPLACE FUNCTION cert.acme_finish(p_min integer,p_results jsonb)
RETURNS TABLE(job_id text,prepared boolean) LANGUAGE plpgsql AS $$
DECLARE
  v_row jsonb;
  v_job bigint;
BEGIN
  FOR v_row IN SELECT value FROM jsonb_array_elements(p_results)
  LOOP
    v_job := (v_row->>0)::bigint;
    BEGIN
      CASE (v_row->>1)::integer
        WHEN 0 THEN PERFORM cert.acme_open(v_job,p_min,v_row->>2,v_row->>3,v_row->4);
        WHEN 1 THEN
          UPDATE cert.cert_job SET state=2 WHERE id=v_job AND state=1 AND next_ts=p_min+1;
        WHEN 2 THEN
          IF cert.acme_prepare(v_job,p_min,v_row->>2,v_row->>3) THEN
            RETURN QUERY SELECT v_job::text,true;
          END IF;
        WHEN 3 THEN
          PERFORM cert.acme_save(v_job,p_min,v_row->>2,(v_row->>3)::integer,(v_row->>4)::integer);
        WHEN 9 THEN
          IF cert.job_fail(v_job,p_min,2,p_min+1) THEN RETURN QUERY SELECT v_job::text,false; END IF;
      END CASE;
    EXCEPTION WHEN integrity_constraint_violation OR data_exception THEN
      -- Roll back only this order. Never retry finalization with a different key.
      PERFORM cert.job_fail(v_job,p_min,2,p_min+1);
      RETURN QUERY SELECT v_job::text,false;
    END;
  END LOOP;
END $$;

CREATE OR REPLACE FUNCTION cert.work_due(p_min integer,p_saas boolean)
RETURNS TABLE(acme boolean,cf boolean,cdn boolean,push boolean) LANGUAGE plpgsql AS $$
BEGIN
  RETURN QUERY SELECT
    EXISTS(SELECT FROM cert.retry_jobs(p_min))
      OR EXISTS(SELECT FROM cert.cert_job WHERE state<>9 AND (next_ts<=p_min OR expire_ts<=p_min))
      OR EXISTS(SELECT FROM cert.renewal_domains(p_min,1)),
    EXISTS(SELECT FROM cert.cf_hostname WHERE next_ts<=p_min)
      OR (p_saas IS DISTINCT FROM EXISTS(SELECT FROM cert.cf_hostname)),
    EXISTS(SELECT FROM cert.cdn_job WHERE next_ts<=p_min)
      OR EXISTS(SELECT FROM cert.cdn WHERE active AND reconcile_ts>0 AND reconcile_ts<=p_min),
    EXISTS(SELECT FROM cert.push_job WHERE next_ts<=p_min)
      OR EXISTS(SELECT FROM cert.push_target WHERE active AND reconcile_ts>0 AND reconcile_ts<=p_min);
END $$;

-- Sync identities on cold starts before claiming jobs in the same transaction.
CREATE OR REPLACE FUNCTION cert.tick(
  p_min integer,p_saas boolean,p_accounts jsonb DEFAULT NULL,p_sites jsonb DEFAULT NULL
) RETURNS TABLE(acme jsonb,dns jsonb,cdn jsonb,cf boolean,push jsonb,alert jsonb,bindings jsonb,account_li jsonb) LANGUAGE plpgsql AS $$
DECLARE
  due record;
BEGIN
  IF p_sites IS NOT NULL THEN
    SELECT coalesce(jsonb_agg(jsonb_build_array(site_id,dns_id,cdn_li) ORDER BY ordinality),
      '[]'::jsonb) INTO bindings FROM cert.domain_sync(p_accounts,p_sites) WITH ORDINALITY;
  END IF;
  SELECT * INTO due FROM cert.work_due(p_min,p_saas);
  acme := CASE WHEN due.acme THEN cert.acme_claim(p_min) ELSE '[]'::jsonb END;
  dns := cert.dns_batch(p_min);
  cdn := '[]'::jsonb;
  IF due.cdn THEN
    SELECT coalesce(jsonb_agg(jsonb_build_array(job_id::text,job_cdn::text,
      job_crt,job_key)),'[]'::jsonb) INTO cdn FROM cert.cdn_claim(p_min,p_min+2,4);
  END IF;
  push := '[]'::jsonb;
  IF due.push THEN
    SELECT coalesce(jsonb_agg(jsonb_build_array(job_id::text,target_id::text,kind,
      endpoint,domain,crt,key)),'[]'::jsonb) INTO push FROM cert.push_claim(p_min,p_min+2,4);
  END IF;
  cf := due.cf;
  SELECT coalesce(jsonb_agg(jsonb_build_array(id::text,module,biz_key,err_code,
    err_msg,retry,occurred_ts)),'[]'::jsonb) INTO alert FROM ops.alert_claim(p_min,2,8);
  SELECT coalesce(jsonb_agg(jsonb_build_array(a.id::text,c.name,s.name,u.name) ORDER BY a.id),'[]'::jsonb)
    INTO account_li FROM cert.account a
    JOIN cert.service s ON s.id=a.service_id
    JOIN cert.cloud c ON c.id=s.cloud_id
    JOIN cert.user u ON u.id=a.user_id;
  RETURN NEXT;
END $$;
