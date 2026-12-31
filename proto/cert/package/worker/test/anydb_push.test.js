import { PGlite } from '@electric-sql/pglite'
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test'
import read from '@1-/read'
import { sqlRows } from '@anydb/cert-store-sql/db'
import { tickClaim } from '@anydb/cert-store-sql/tick'
import { anydbTlsPush } from '../src/anydb_push.js'
import { pushRun, scanRun } from '../src/scheduled.js'
import worker from '../src/index.js'

const sql_dir = import.meta.dirname + '/../../../sql',
  db = new PGlite(),
  q = (sql, params = []) => sqlRows(db, sql, params),
  leaf = await read(import.meta.dirname + '/../../core/test/fixture/leaf.pem'),
  alt_cert =
    '-----BEGIN CERTIFICATE-----\nAQIDBAUGBwg=\n-----END CERTIFICATE-----\n',
  synthetic_key_a = 'SYNTHETIC-TEST-KEY-MATERIAL-A',
  synthetic_key_b = 'SYNTHETIC-TEST-KEY-MATERIAL-B',
  fakeDb = (rows) => {
    const calls = []
    return {
      calls,
      query: async (sql, params) => {
        calls.push([sql, params])
        return { rows }
      }
    }
  }

let reset_sql

beforeAll(async () => {
  const files = [
    '00_schema.sql',
    '10_common.sql',
    '20_cert.sql',
    '30_cdn.sql',
    '35_saas.sql',
    '36_push.sql',
    '40_trigger.sql'
  ]
  const ddl =
    'CREATE SCHEMA IF NOT EXISTS anydb;\n' +
    'CREATE OR REPLACE FUNCTION anydb.invoke() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;\n' +
    'CREATE TABLE IF NOT EXISTS public.tls_upsert_call (' +
    'id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,' +
    'host_norm TEXT NOT NULL,crt_pem TEXT NOT NULL,key_pem TEXT NOT NULL,' +
    'result_json JSONB NOT NULL);\n' +
    'CREATE OR REPLACE FUNCTION anydb.tls_cert_set(' +
    'p_domain text,p_cert_pem text,p_key_pem text) RETURNS jsonb ' +
    'LANGUAGE plpgsql AS $$ DECLARE res jsonb; BEGIN ' +
    "IF p_domain = 'fail.example.org' THEN " +
    "RAISE EXCEPTION 'invalid pem %', p_key_pem; END IF; " +
    "res := jsonb_build_object('ok',p_domain <> 'reject.example.org'," +
    "'host_norm',CASE WHEN p_domain = 'mismatch.example.org' " +
    "THEN 'other.example.org' ELSE p_domain END," +
    "'version',1,'unchanged',false); " +
    "IF p_domain <> 'reject.example.org' THEN " +
    'INSERT INTO public.tls_upsert_call(host_norm,crt_pem,key_pem,result_json) ' +
    'VALUES (p_domain,p_cert_pem,p_key_pem,res); END IF; ' +
    'RETURN res; END $$;\n' +
    (await Promise.all(files.map((name) => read(sql_dir + '/' + name))))
      .join('\n')
      .replace(/anydb\.invoke\('[^']*'\)/g, 'anydb.invoke()')
  await db.exec(ddl)
  const tables = await q(
    "SELECT table_schema || '.' || table_name FROM information_schema.tables WHERE table_schema IN ('cert','ops')"
  )
  reset_sql =
    'TRUNCATE ' +
    tables.map(([name]) => name).join(',') +
    ' RESTART IDENTITY CASCADE;\nTRUNCATE public.tls_upsert_call RESTART IDENTITY'
}, 30000)

beforeEach(() => db.exec(reset_sql))
afterAll(() => db.close())

test('anydbTlsPush normalizes host and executes anydb.tls_cert_set over OPS db', async () => {
  const fake = fakeDb([
    [JSON.stringify({ ok: true, host_norm: 'mail.example.org' })]
  ])
  expect(
    await anydbTlsPush(fake, ' Mail.Example.ORG. ', leaf, synthetic_key_a)
  ).toEqual({ ok: true, host_norm: 'mail.example.org' })
  expect(fake.calls).toEqual([
    [
      'SELECT anydb.tls_cert_set($1, $2, $3)',
      ['mail.example.org', leaf, synthetic_key_a]
    ]
  ])
})

test('kind = 3 syncs newly issued and renewed cert.cert rows through OPS SQL', async () => {
  await tickClaim(db, 100, false, [['huawei', 'dns', 'owner']], [
    ['Mail.Example.ORG.', 1, []]
  ])
  await q('DELETE FROM cert.cert_job')
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const domain_id = (await q('SELECT id FROM cert.domain'))[0][0]
  await q(
    'INSERT INTO cert.push_target(domain_id,kind,endpoint,cred_ref) VALUES ($1,3,$2,$3)',
    [domain_id, 'anydb', 'control-plane']
  )
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, leaf, synthetic_key_a, 999999999, 100]
  )
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[1]])

  const push_env = { OPS: db },
    no_fetch = async () => {
      throw Error('unexpected HTTP request')
    }

  expect(await pushRun(push_env, 100 * 60000, no_fetch)).toEqual([['1', 0]])
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])
  expect(
    await q('SELECT host_norm,crt_pem,key_pem FROM public.tls_upsert_call')
  ).toEqual([['mail.example.org', leaf, synthetic_key_a]])

  // Renewing cert.cert re-enqueues and syncs idempotently via /cert/push trigger route.
  await q(
    'UPDATE cert.cert SET crt=$1, key=$2, update_ts=105 WHERE domain_id=$3',
    [alt_cert, synthetic_key_b, domain_id]
  )
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[1]])
  expect(await pushRun(push_env, 105 * 60000, no_fetch)).toEqual([['2', 0]])
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])
  expect(
    await q(
      'SELECT host_norm,crt_pem,key_pem FROM public.tls_upsert_call ORDER BY id'
    )
  ).toEqual([
    ['mail.example.org', leaf, synthetic_key_a],
    ['mail.example.org', alt_cert, synthetic_key_b]
  ])

  // Verify worker.trigger routes /cert/push cleanly alongside existing config.
  await q(
    'UPDATE cert.cert SET crt=$1, key=$2, update_ts=106 WHERE domain_id=$3',
    [leaf, synthetic_key_a, domain_id]
  )
  expect(
    await worker.trigger(
      { target_sub_path: '/cert/push', tsMs: 106 * 60000 },
      { OPS: db }
    )
  ).toEqual({ status: 'ack' })
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])
  expect(
    await q(
      'SELECT host_norm,crt_pem,key_pem FROM public.tls_upsert_call ORDER BY id'
    )
  ).toEqual([
    ['mail.example.org', leaf, synthetic_key_a],
    ['mail.example.org', alt_cert, synthetic_key_b],
    ['mail.example.org', leaf, synthetic_key_a]
  ])
})

test('kind = 3 scanRun uses OPS SQL without HTTP fallback and ignores endpoint text', async () => {
  await tickClaim(db, 100, false, [['huawei', 'dns', 'owner']], [
    ['smtp.example.org', 1, []]
  ])
  await q('DELETE FROM cert.cert_job')
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const domain_id = (await q('SELECT id FROM cert.domain'))[0][0]
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, leaf, synthetic_key_a, 999999999, 100]
  )
  await q(
    'INSERT INTO cert.push_target(domain_id,kind,endpoint) VALUES ($1,3,$2)',
    [domain_id, 'https://ctrl.example:9443/prefix?tenant_id=42']
  )

  let fetch_calls = 0
  const scan_env = {
      OPS: db,
      CERT_CONFIG: JSON.stringify([
        [['huawei', 'dns', 'owner', ['ak', 'sk']]],
        [['smtp.example.org', 0, []]],
        [],
        null
      ])
    },
    counts = await scanRun(scan_env, 100 * 60000, async () => {
      fetch_calls += 1
      throw Error('unexpected HTTP request')
    })
  expect(counts[4]).toBe(1)
  expect(fetch_calls).toBe(0)
  expect(
    await q('SELECT host_norm,crt_pem,key_pem FROM public.tls_upsert_call')
  ).toEqual([['smtp.example.org', leaf, synthetic_key_a]])
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])
})

test('kind = 3 fails closed on SQL error, preserves retry backoff, and never leaks secrets', async () => {
  const secret_key = 'SYNTHETIC-SECRET-PRIVATE-KEY-999'
  await tickClaim(db, 100, false, [['huawei', 'dns', 'owner']], [
    ['fail.example.org', 1, []]
  ])
  await q('DELETE FROM cert.cert_job')
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const domain_id = (await q('SELECT id FROM cert.domain'))[0][0]
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, leaf, secret_key, 999999999, 100]
  )
  await q(
    'INSERT INTO cert.push_target(domain_id,kind,endpoint) VALUES ($1,3,$2)',
    [domain_id, 'anydb:9']
  )

  const fail_env = { OPS: db },
    captured = [],
    orig_error = console.error
  console.error = (...args) => captured.push(args.map(String).join(' '))
  let cur_min = 100
  try {
    const expected_delays = [5, 10, 20, 40, 60]
    for (const delay of expected_delays) {
      expect(await pushRun(fail_env, cur_min * 60000)).toEqual([['1', 1]])
      const [[next_ts]] = await q('SELECT next_ts FROM cert.push_job')
      expect(next_ts).toBe(cur_min + delay)
      cur_min = next_ts
    }
    // 6th failure exhausts retries, records ops.err_log, and keeps reconcile_ts scheduled.
    expect(await pushRun(fail_env, cur_min * 60000)).toEqual([['1', 1]])
  } finally {
    console.error = orig_error
  }
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])
  expect(await q('SELECT reconcile_ts FROM cert.push_target')).toEqual([
    [cur_min + 1440]
  ])
  const err_rows = await q(
      'SELECT module,err_code,err_msg,retry FROM ops.err_log'
    ),
    logs = captured.join('\n')
  expect(err_rows).toEqual([['cert.push', 1, 'certificate push exhausted', 5]])
  expect(JSON.stringify(err_rows)).not.toContain(secret_key)
  expect(JSON.stringify(err_rows)).not.toContain('PRIVATE KEY')
  expect(logs).not.toContain(secret_key)
  expect(logs.toUpperCase()).not.toContain('PRIVATE KEY')
})

test('anydbTlsPush fails closed on invalid input and malformed results without leaking secrets', async () => {
  const secret_key = 'SYNTHETIC-SECRET-PRIVATE-KEY-999'
  await expect(
    anydbTlsPush(null, 'mx.example.org', leaf, secret_key)
  ).rejects.toThrow('Missing OPS database binding')
  await expect(
    anydbTlsPush(fakeDb([]), '   ', leaf, secret_key)
  ).rejects.toThrow('Invalid certificate host')
  await expect(
    anydbTlsPush(fakeDb([]), 'mx.example.org', '   ', secret_key)
  ).rejects.toThrow('Missing certificate PEM or private key')
  await expect(
    anydbTlsPush(fakeDb([]), 'mx.example.org', leaf, '')
  ).rejects.toThrow('Missing certificate PEM or private key')

  await expect(
    anydbTlsPush(fakeDb([['not-json']]), 'mx.example.org', leaf, secret_key)
  ).rejects.toThrow('invalid JSON')
  await expect(
    anydbTlsPush(fakeDb([[[]]]), 'mx.example.org', leaf, secret_key)
  ).rejects.toThrow('invalid result')
  await expect(
    anydbTlsPush(
      fakeDb([[{ ok: false, error: 'boom ' + secret_key }]]),
      'mx.example.org',
      leaf,
      secret_key
    )
  ).rejects.toThrow('AnyDB tls-cert upsert failed: [redacted]')
  const db_err = {
    query: async () => {
      throw Error('boom ' + secret_key)
    }
  }
  await expect(
    anydbTlsPush(db_err, 'mx.example.org', leaf, secret_key)
  ).rejects.toThrow('AnyDB tls-cert upsert failed: [redacted]')
  const db_err_trim = {
    query: async () => {
      throw Error('boom ' + secret_key)
    }
  }
  await expect(
    anydbTlsPush(db_err_trim, 'mx.example.org', leaf, secret_key + '\n')
  ).rejects.toThrow('AnyDB tls-cert upsert failed: [redacted]')
  const key_error = {
    query: async () => ({
      rows: [[{ ok: false, error: '-----BEGIN PRIVATE KEY-----' }]]
    })
  }
  await expect(
    anydbTlsPush(key_error, 'mx.example.org', leaf, secret_key)
  ).rejects.toThrow('AnyDB tls-cert upsert failed: [redacted]')
  await expect(
    anydbTlsPush(
      fakeDb([[{ ok: true, host_norm: 'other.example.org' }]]),
      'mx.example.org',
      leaf,
      secret_key
    )
  ).rejects.toThrow('host mismatch')

  const ok_fake = fakeDb([[{ ok: true, host_norm: 'mx.example.org' }]])
  expect(
    await anydbTlsPush(ok_fake, 'MX.Example.ORG.', leaf, secret_key)
  ).toEqual({ ok: true, host_norm: 'mx.example.org' })
  expect(ok_fake.calls).toEqual([
    [
      'SELECT anydb.tls_cert_set($1, $2, $3)',
      ['mx.example.org', leaf, secret_key]
    ]
  ])
})
