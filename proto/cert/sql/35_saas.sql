CREATE OR REPLACE FUNCTION cert.cf_bind(p_conf jsonb)
RETURNS TABLE(host_name text,host_id text) LANGUAGE plpgsql AS $$
DECLARE
  stale record;
BEGIN
  LOCK TABLE cert.cf_zone IN EXCLUSIVE MODE;
  IF EXISTS (
    SELECT FROM jsonb_array_elements(p_conf) c
    LEFT JOIN cert.domain d ON d.domain=c->>0 AND d.active
    WHERE d.id IS NULL
  ) THEN
    RAISE EXCEPTION 'Refresh Cloudflare bindings';
  END IF;

  INSERT INTO cert.cf_zone(uuid)
    SELECT DISTINCT decode(c->>1,'hex') FROM jsonb_array_elements(p_conf) c
    WHERE NOT EXISTS (SELECT FROM cert.cf_zone z WHERE z.uuid=decode(c->>1,'hex'))
    ON CONFLICT DO NOTHING;

  INSERT INTO cert.cf_hostname(domain_id,zone_id)
    SELECT d.id,z.id FROM jsonb_array_elements(p_conf) c
    JOIN cert.domain d ON d.domain=c->>0 AND d.active
    JOIN cert.cf_zone z ON z.uuid=decode(c->>1,'hex')
    WHERE NOT EXISTS (SELECT FROM cert.cf_hostname h WHERE h.domain_id=d.id AND h.zone_id=z.id)
    ON CONFLICT DO NOTHING;

  FOR stale IN
    SELECT h.id,h.domain_id FROM cert.cf_hostname h
    JOIN cert.domain d ON d.id=h.domain_id
    JOIN cert.cf_zone z ON z.id=h.zone_id
    WHERE NOT EXISTS (SELECT FROM jsonb_array_elements(p_conf) c
      WHERE c->>0=d.domain AND z.uuid=decode(c->>1,'hex'))
    ORDER BY h.id FOR UPDATE OF h
  LOOP
    DELETE FROM cert.cf_cert WHERE cf_hostname_id=stale.id;
    DELETE FROM cert.cf_hostname WHERE id=stale.id;
    PERFORM cert.task_clear('cf_hostname_check',stale.id);
    PERFORM cert.challenge_release(stale.domain_id,2,0);
  END LOOP;

  DELETE FROM cert.cf_zone z WHERE NOT EXISTS (SELECT FROM cert.cf_hostname h WHERE h.zone_id=z.id);
  RETURN QUERY SELECT d.domain,h.id::text FROM cert.cf_hostname h
    JOIN cert.domain d ON d.id=h.domain_id;
END $$;

-- Claim due hosts in bounded batches, including the last validation.
CREATE OR REPLACE FUNCTION cert.cf_claim(
  p_min integer,p_lease integer,p_limit integer,p_conf jsonb
)
RETURNS TABLE(job_id text,host_name text,zone_hex text,remote_id text,validation integer)
LANGUAGE plpgsql AS $$
BEGIN
  IF p_conf IS NOT NULL AND (p_min % 60=0 OR NOT EXISTS (SELECT FROM cert.cf_hostname)) THEN
    PERFORM cert.cf_bind(p_conf);
  END IF;
  RETURN QUERY
    WITH due AS (
      SELECT h.id,d.domain,z.uuid FROM cert.cf_hostname h
      JOIN cert.domain d ON d.id=h.domain_id AND d.active
      JOIN cert.cf_zone z ON z.id=h.zone_id
      WHERE h.next_ts<=p_min
      ORDER BY h.next_ts,h.id LIMIT p_limit FOR UPDATE OF h SKIP LOCKED
    )
    UPDATE cert.cf_hostname h SET next_ts=p_lease
    FROM due LEFT JOIN cert.cf_cert s ON s.cf_hostname_id=due.id
    WHERE h.id=due.id
    RETURNING h.id::text,due.domain,encode(due.uuid,'hex'),CASE WHEN h.uuid IS NULL THEN NULL ELSE encode(h.uuid,'hex') END,s.validation_ts;
END $$;

-- [host ID, error code, remote UUID, host status, SSL status, expiry,
--  next check, last validation, optional ownership proof].
CREATE OR REPLACE FUNCTION cert.cf_finish(p_min integer,p_lease integer,p_result jsonb)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
  item record;
  prior integer;
  proof text;
  previous text;
BEGIN
  FOR item IN
    SELECT h.id,h.domain_id,c AS data,(c->>1)::integer AS err
    FROM jsonb_array_elements(p_result) c
    JOIN cert.cf_hostname h ON h.id=(c->>0)::bigint
    WHERE h.next_ts=p_lease AND (h.check_ts IS NULL OR h.check_ts<p_min)
    ORDER BY h.id FOR UPDATE OF h
  LOOP
    IF item.err<>0 THEN
      prior := cert.task_fail('cf_hostname_check',item.id,item.err)-1;
      UPDATE cert.cf_hostname SET check_ts=p_min,next_ts=cert.retry_at(p_min,prior)
        WHERE id=item.id;
      IF cert.exhausted(prior) THEN
        PERFORM cert.task_clear('cf_hostname_check',item.id);
        PERFORM ops.err_add('cert.saas',item.id::text,item.err,'Cloudflare hostname check exhausted',prior,p_min);
      END IF;
      CONTINUE;
    END IF;

    UPDATE cert.cf_hostname SET uuid=decode(item.data->>2,'hex'),status=(item.data->>3)::smallint,
      check_ts=p_min,next_ts=(item.data->>6)::integer WHERE id=item.id;
    INSERT INTO cert.cf_cert(cf_hostname_id,status,expire_ts,validation_ts)
      VALUES(item.id,(item.data->>4)::smallint,(item.data->>5)::integer,(item.data->>7)::integer)
      ON CONFLICT(cf_hostname_id) DO UPDATE SET status=EXCLUDED.status,
        expire_ts=EXCLUDED.expire_ts,validation_ts=EXCLUDED.validation_ts
      WHERE (cf_cert.status,cf_cert.expire_ts,cf_cert.validation_ts) IS DISTINCT FROM
        (EXCLUDED.status,EXCLUDED.expire_ts,EXCLUDED.validation_ts);
    PERFORM cert.task_clear('cf_hostname_check',item.id);

    proof := item.data->>8;
    IF (item.data->>3)::smallint=2 THEN
      PERFORM cert.challenge_release(item.domain_id,2,p_min);
    ELSIF proof IS NOT NULL THEN
      SELECT v.value INTO previous FROM cert.challenge_record_set r
        JOIN cert.challenge_value v ON v.record_set_id=r.id
        WHERE r.domain_id=item.domain_id AND r.kind=2;
      IF NOT FOUND THEN
        PERFORM cert.challenge_enqueue(item.domain_id,2,proof,p_min,p_min+60);
      ELSIF previous<>proof THEN
        PERFORM cert.challenge_release(item.domain_id,2,p_min);
      END IF;
    END IF;
  END LOOP;
END $$;
