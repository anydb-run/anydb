import { PGlite } from '@electric-sql/pglite'
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test'
import read from '@1-/read'
import { sqlRows } from '@anydb/cert-store-sql/db'
import { tickClaim } from '@anydb/cert-store-sql/tick'
import { configLoad, vendorPush } from '../src/config.js'
import { alertRun, pushRun, scanRun } from '../src/scheduled.js'

const sql_dir = import.meta.dirname + '/../../../sql',
  db = new PGlite(),
  q = (sql, params = []) => sqlRows(db, sql, params),
  leaf = await read(import.meta.dirname + '/../../core/test/fixture/leaf.pem'),
  alt = '-----BEGIN CERTIFICATE-----\nAQIDBAUGBwg=\n-----END CERTIFICATE-----\n',
  headerVal = (headers, name) =>
    headers.find(([k]) => k.toLowerCase() === name.toLowerCase())?.[1],
  resJson = (body, status = 200) => ({
    ok: status >= 200 && status < 300,
    status,
    text: async () => JSON.stringify({ Response: body })
  }),
  FUTURE = '2028-06-01 00:00:00',
  PAST = '2020-06-01 00:00:00'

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
    ' RESTART IDENTITY CASCADE'
}, 30000)

beforeEach(() => db.exec(reset_sql))
afterAll(() => db.close())

test('scheduled scan publishes ACME TXT through Tencent DNSPod provider', async () => {
  const min = 100,
    calls = [],
    env = {
      OPS: db,
      CERT_CONFIG: JSON.stringify([
        [['tencent', 'dns', 'owner', ['sid', 'skey']]],
        [['example.org', 0, []]],
        [],
        null
      ])
    },
    fetch_impl = async (url, init) => {
      expect(url).toBe('https://dnspod.tencentcloudapi.com/')
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      calls.push([action, payload])
      if (action === 'DescribeRecordList')
        return resJson({ RecordCountInfo: { TotalCount: 0 }, RecordList: [] })
      if (action === 'CreateRecord') return resJson({ RecordId: 101 })
      throw Error('Unexpected DNSPod action: ' + action)
    }
  await tickClaim(db, min, false, [['tencent', 'dns', 'owner']], [
    ['example.org', 1, []]
  ])
  await q('DELETE FROM cert.cert_job')
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const domain_id = (await q('SELECT id FROM cert.domain'))[0][0],
    record_id = (
      await q(
        'INSERT INTO cert.challenge_record_set(domain_id,kind) VALUES ($1,1) RETURNING id',
        [domain_id]
      )
    )[0][0]
  await q(
    'INSERT INTO cert.challenge_value(record_set_id,value,expire_ts) VALUES ($1,$2,$3)',
    [record_id, 'tc-token-1', min + 30]
  )
  await q(
    'INSERT INTO cert.dns_job(record_set_id,next_ts) VALUES ($1,$2)',
    [record_id, min]
  )
  const counts = await scanRun(env, min * 60000, fetch_impl)
  expect(counts).toEqual([0, 1, 0, false, 0, 0])
  expect(calls.map(([a]) => a)).toEqual(['DescribeRecordList', 'CreateRecord'])
  expect(await q('SELECT owned FROM cert.challenge_value')).toEqual([[true]])
})

test('scheduled scan syncs EdgeOne certs and runs SSL cleanup at UTC 00:17', async () => {
  const clean_min = Math.floor(Date.UTC(2026, 5, 1) / 60000) + 17,
    sync_min = clean_min - 1,
    actions = [],
    deleted = [],
    env = {
      OPS: db,
      CERT_CONFIG: JSON.stringify([
        [
          ['tencent', 'dns', 'owner', ['sid', 'skey']],
          ['tencent', 'teo', 'owner', ['sid', 'skey']]
        ],
        [['example.org', 0, [1]]],
        [],
        null
      ])
    }
  await tickClaim(
    db,
    sync_min,
    false,
    [
      ['tencent', 'dns', 'owner'],
      ['tencent', 'teo', 'owner']
    ],
    [['example.org', 1, [2]]]
  )
  await q('DELETE FROM cert.cert_job')
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const domain_id = (await q('SELECT id FROM cert.domain'))[0][0]
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, leaf, 'PRIVATE KEY', 999999999, sync_min]
  )
  let bound = false
  const fetch_impl = async (url, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      actions.push(action)
      if (url === 'https://teo.tencentcloudapi.com/') {
        if (action === 'DescribeZones')
          return resJson({
            TotalCount: 1,
            Zones: [{ ZoneId: 'zone-1', ZoneName: 'example.org', Status: 'active' }]
          })
        if (action === 'DescribeAccelerationDomains')
          return resJson({
            TotalCount: 1,
            AccelerationDomains: [
              {
                DomainName: 'edge.example.org',
                DomainStatus: 'online',
                Certificate: { List: [{ CertId: bound ? 'cert-new' : 'cert-old' }] }
              }
            ]
          })
        if (action === 'ModifyHostsCertificate') {
          bound = true
          return resJson({})
        }
      }
      if (url === 'https://ssl.tencentcloudapi.com/') {
        if (action === 'DescribeCertificateDetail') {
          if (payload.CertificateId === 'cert-old')
            return resJson({ CertificateId: 'cert-old', CertificatePublicKey: alt })
          if (payload.CertificateId === 'cert-new')
            return resJson({
              CertificateId: 'cert-new',
              Status: 1,
              CertEndTime: FUTURE,
              CertificatePublicKey: leaf
            })
          return resJson({
            CertificateId: payload.CertificateId,
            Status: 3,
            CertEndTime: PAST,
            DeployedResources: []
          })
        }
        if (action === 'DescribeCertificates')
          return resJson({
            TotalCount: bound ? 2 : 0,
            Certificates: bound
              ? [
                  {
                    CertificateId: 'cert-new',
                    Domain: 'example.org',
                    Alias: 'ops-example.org',
                    Status: 1,
                    CertEndTime: FUTURE
                  },
                  {
                    CertificateId: 'cert-expired',
                    Domain: 'example.org',
                    Alias: 'ops-example.org',
                    Status: 3,
                    CertEndTime: PAST
                  }
                ]
              : []
          })
        if (action === 'UploadCertificate')
          return resJson({ CertificateId: 'cert-new' })
        if (action === 'DeleteCertificate') {
          deleted.push(payload.CertificateId)
          return resJson({ DeleteResult: true })
        }
      }
      throw Error('Unexpected request: ' + url + ' ' + action)
    },
    sync_counts = await scanRun(env, sync_min * 60000, fetch_impl),
    clean_counts = await scanRun(env, clean_min * 60000, fetch_impl)
  expect(sync_counts).toEqual([0, 0, 1, false, 0, 0])
  expect(clean_counts).toEqual([0, 0, 0, false, 0, 0])
  expect(actions).toContain('ModifyHostsCertificate')
  expect(deleted).toEqual(['cert-expired'])
})

test('push target kind 2 deploys Tencent SSL cert and records retry/err_log on failure', async () => {
  const min = 200,
    calls = [],
    env = {
      OPS: db,
      CERT_CONFIG: JSON.stringify([
        [
          ['tencent', 'dns', 'owner', ['sid', 'skey']],
          ['tencent', 'ssl', 'owner', ['sid', 'skey']]
        ],
        [['example.org', 0, []]],
        [],
        null
      ])
    }
  await tickClaim(
    db,
    min,
    false,
    [
      ['tencent', 'dns', 'owner'],
      ['tencent', 'ssl', 'owner']
    ],
    [['example.org', 1, []]]
  )
  await q('DELETE FROM cert.cert_job')
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const domain_id = (await q('SELECT id FROM cert.domain'))[0][0]
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, leaf, 'PRIVATE KEY', 999999999, min]
  )
  await q(
    'INSERT INTO cert.push_target(domain_id,kind,endpoint,cred_ref) VALUES ($1,2,$2,$3)',
    [domain_id, 'tencent/ssl/owner:cdn:cdn.example.org', 'owner']
  )
  const fetch_ok = async (_, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      calls.push([action, payload])
      if (action === 'DescribeCertificates')
        return resJson({ TotalCount: 0, Certificates: [] })
      if (action === 'UploadCertificate')
        return resJson({ CertificateId: 'cert-up-1' })
      if (action === 'DeployCertificateInstance')
        return resJson({ DeployRecordId: 888 })
      throw Error('Unexpected SSL action: ' + action)
    },
    ok_res = await pushRun(env, min * 60000, fetch_ok)
  expect(ok_res).toEqual([['1', 0]])
  expect(calls.map(([a]) => a)).toEqual([
    'DescribeCertificates',
    'UploadCertificate',
    'DeployCertificateInstance'
  ])
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])

  await q(
    'INSERT INTO cert.push_target(domain_id,kind,endpoint,cred_ref) VALUES ($1,2,$2,$3)',
    [domain_id, 'tencent/ssl/missing:cdn:bad.example.org', 'missing']
  )
  const fail_res = await pushRun(env, min * 60000, fetch_ok)
  expect(fail_res).toEqual([['2', 1]])
  expect(
    await q(
      "SELECT attempt FROM cert.task_retry t JOIN cert.task_type tt ON tt.id=t.task_type_id WHERE tt.name='push_cert'"
    )
  ).toEqual([[1]])
})

test('kind = 2 push exhausts 5/10/20/40/60 backoff into ops.err_log without leaking secrets and supports owner fallback', async () => {
  const secret_id = 'SID_SECRET_DO_NOT_LEAK',
    secret_key = 'SKEY_SECRET_DO_NOT_LEAK',
    priv_key = '-----BEGIN PRIVATE KEY-----\nSECRET_KEY_MATERIAL\n-----END PRIVATE KEY-----',
    env_multi = {
      OPS: db,
      ALERT_WEBHOOK_URL: 'https://alert.example/hook',
      CERT_CONFIG: JSON.stringify([
        [
          ['tencent', 'dns', 'owner-a', [secret_id, secret_key]],
          ['tencent', 'ssl', 'owner-a', [secret_id, secret_key]],
          ['tencent', 'ssl', 'owner-b', ['SID_B', 'SKEY_B']]
        ],
        [['example.org', 0, []]],
        [],
        null
      ])
    }

  // Owner fallback (omitted owner) resolves first matching tencent/ssl account; explicit owner picks owner-b.
  const cfg = configLoad(env_multi),
    deployed_by = []
  await vendorPush(
    cfg,
    'tencent/ssl:cdn:fallback.example.org',
    'example.org',
    leaf,
    priv_key,
    async (_, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        auth = headerVal(init.headers, 'authorization')
      deployed_by.push([action, auth.includes('Credential=' + secret_id + '/')])
      if (action === 'DescribeCertificates')
        return resJson({ TotalCount: 0, Certificates: [] })
      if (action === 'UploadCertificate')
        return resJson({ CertificateId: 'cert-fb' })
      if (action === 'DeployCertificateInstance')
        return resJson({ DeployRecordId: 1 })
      return resJson({})
    }
  )
  await vendorPush(
    cfg,
    'tencent/ssl/owner-b:cdn:explicit.example.org',
    'example.org',
    leaf,
    priv_key,
    async (_, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        auth = headerVal(init.headers, 'authorization')
      deployed_by.push([action, auth.includes('Credential=SID_B/')])
      if (action === 'DescribeCertificates')
        return resJson({ TotalCount: 0, Certificates: [] })
      if (action === 'UploadCertificate')
        return resJson({ CertificateId: 'cert-ob' })
      if (action === 'DeployCertificateInstance')
        return resJson({ DeployRecordId: 2 })
      return resJson({})
    }
  )
  expect(deployed_by.every(([, matched]) => matched)).toBe(true)

  // Missing CERT_CONFIG degrades gracefully in pushRun and runs full 5/10/20/40/60 backoff into ops.err_log.
  await tickClaim(
    db,
    100,
    false,
    [
      ['tencent', 'dns', 'owner-a'],
      ['tencent', 'ssl', 'owner-a']
    ],
    [['example.org', 1, []]]
  )
  await q('DELETE FROM cert.cert_job')
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const domain_id = (await q('SELECT id FROM cert.domain'))[0][0]
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, leaf, priv_key, 999999999, 100]
  )
  await q(
    'INSERT INTO cert.push_target(domain_id,kind,endpoint,cred_ref) VALUES ($1,2,$2,$3)',
    [domain_id, 'tencent/ssl/owner-a:cdn:cdn.example.org', 'owner-a']
  )

  const fail_fetch = async () =>
      resJson({
        Error: {
          Code: 'AuthFailure.SignatureFailure',
          Message: secret_id + ' ' + secret_key + ' ' + priv_key
        }
      }),
    expected_delays = [5, 10, 20, 40, 60]
  let cur_min = 100
  for (let i = 0; i < expected_delays.length; ++i) {
    expect(await pushRun(env_multi, cur_min * 60000, fail_fetch)).toEqual([
      ['1', 1]
    ])
    const [[next_ts]] = await q('SELECT next_ts FROM cert.push_job')
    expect(next_ts).toBe(cur_min + expected_delays[i])
    cur_min = next_ts
  }
  // 6th failure (prior=5) exhausts retries, sets 1440m reconcile_ts, clears push_job, writes ops.err_log.
  expect(await pushRun(env_multi, cur_min * 60000, fail_fetch)).toEqual([
    ['1', 1]
  ])
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])
  expect(await q('SELECT reconcile_ts FROM cert.push_target')).toEqual([
    [cur_min + 1440]
  ])
  const err_rows = await q(
    'SELECT module,err_code,err_msg,retry FROM ops.err_log'
  )
  expect(err_rows).toEqual([['cert.push', 1, 'certificate push exhausted', 5]])

  let webhook_body = ''
  await alertRun(env_multi, cur_min * 60000, async (_, init) => {
    webhook_body = init.body
    return { ok: true, status: 200 }
  })
  for (const secret of [
    secret_id,
    secret_key,
    'SECRET_KEY_MATERIAL',
    'TC3-HMAC-SHA256',
    'BEGIN PRIVATE KEY'
  ]) {
    expect(webhook_body).not.toContain(secret)
    expect(JSON.stringify(err_rows)).not.toContain(secret)
  }

  // Missing CERT_CONFIG also records backoff safely without crashing pushRun.
  await q(
    'UPDATE cert.push_target SET reconcile_ts=$1',
    [cur_min + 1440]
  )
  expect(
    await pushRun({ OPS: db }, (cur_min + 1440) * 60000, fail_fetch)
  ).toEqual([['2', 1]])
  expect(
    await q(
      "SELECT attempt FROM cert.task_retry t JOIN cert.task_type tt ON tt.id=t.task_type_id WHERE tt.name='push_cert'"
    )
  ).toEqual([[1]])
})

test('malformed CERT_CONFIG does not leak secrets and records retry state on kind = 2 pushRun', async () => {
  const secret = 'SUPER_SECRET_KEY_VALUE',
    bad_env = { OPS: db, CERT_CONFIG: '{"broken":"' + secret + '"' }
  expect(() => configLoad(bad_env)).toThrow()
  try {
    configLoad(bad_env)
  } catch (err) {
    expect(String(err?.message ?? err)).not.toContain(secret)
  }

  await tickClaim(db, 300, false, [['tencent', 'dns', 'owner']], [
    ['example.org', 1, []]
  ])
  await q('DELETE FROM cert.cert_job')
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const domain_id = (await q('SELECT id FROM cert.domain'))[0][0]
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, leaf, 'PRIVATE KEY', 999999999, 300]
  )
  await q(
    'INSERT INTO cert.push_target(domain_id,kind,endpoint,cred_ref) VALUES ($1,2,$2,$3)',
    [domain_id, 'tencent/ssl/owner:cdn:cdn.example.org', 'owner']
  )

  const res = await pushRun(bad_env, 300 * 60000, async () => resJson({}))
  expect(res).toEqual([['1', 1]])
  expect(
    await q(
      "SELECT attempt FROM cert.task_retry t JOIN cert.task_type tt ON tt.id=t.task_type_id WHERE tt.name='push_cert'"
    )
  ).toEqual([[1]])
})
