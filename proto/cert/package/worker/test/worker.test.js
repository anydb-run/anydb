import { PGlite } from '@electric-sql/pglite'
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test'
import read from '@1-/read'
import { sqlRows } from '@anydb/cert-store-sql/db'
import { tickClaim } from '@anydb/cert-store-sql/tick'
import { scanRun, alertRun } from '../src/scheduled.js'
import {
  configLoad,
  ctxBuild,
  CTX_OPEN_DNS,
  CTX_PROVIDER_FOR
} from '../src/config.js'
import { tcpPush } from '../src/connect.js'
import worker from '../src/index.js'

const sqlDir = import.meta.dirname + '/../../../sql',
  db = new PGlite(),
  q = (sql, params = []) => sqlRows(db, sql, params),
  leaf = await read(import.meta.dirname + '/../../core/test/fixture/leaf.pem'),
  config = JSON.stringify([
    [
      ['huawei', 'dns', 'owner', ['ak', 'sk']],
      ['aliyun', 'cdn', 'owner', ['ak', 'sk']]
    ],
    [['example.org', 0, [1]]],
    [],
    null
  ]),
  env = {
    OPS: db,
    CERT_CONFIG: config,
    ALERT_WEBHOOK_URL: 'https://alert.example/hook'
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
    (await Promise.all(files.map((name) => read(sqlDir + '/' + name))))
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

const actionOf = (init) =>
  init.headers.find(([key]) => key.toLowerCase() === 'x-acs-action')?.[1]

test('configLoad validates config and builds site identities', () => {
  const loaded = configLoad(env)
  expect(loaded[0]).toEqual([
    ['huawei', 'dns', 'owner'],
    ['aliyun', 'cdn', 'owner']
  ])
  expect(loaded[1]).toEqual([['example.org', 1, [2]]])
  expect(loaded[2][0]).toEqual(['example.org', 0, [1]])
  expect(() => configLoad({ CERT_CONFIG: '{}' })).toThrow()
  const normalized = configLoad({
    CERT_CONFIG: JSON.stringify([
      [
        ['huawei', 'dns', 'owner', ['ak', 'sk']],
        ['aliyun', 'cdn', 'owner', ['ak', 'sk']]
      ],
      [['Example.ORG.', 0, [1]]],
      [['SaaS.Example.ORG.', '12345678123412341234123456789abc', 1]],
      null
    ])
  })
  expect(normalized[2][0][0]).toBe('example.org')
  expect(normalized[4][0][0]).toBe('saas.example.org')
})

test('context resolves cleanup account without an active site binding', async () => {
  const loaded = configLoad(env),
    urls = [],
    fetch_impl = async (url) => {
      urls.push(url)
      if (url.includes('/v2/zones?'))
        return {
          ok: true,
          status: 200,
          text: async () =>
            JSON.stringify({ zones: [{ id: 'zone-1', name: 'example.org.' }] })
        }
      if (url.includes('/recordsets'))
        return {
          ok: true,
          status: 200,
          text: async () =>
            JSON.stringify({ recordsets: [], metadata: { total_count: 0 } })
        }
      throw Error('unexpected DNS request ' + url)
    },
    ctx = ctxBuild(loaded, [], [['99', 'huawei', 'dns', 'owner']], fetch_impl),
    [existing] = await ctx[CTX_OPEN_DNS](
      '123',
      '99',
      'example.org',
      '_acme-challenge',
      AbortSignal.timeout(1000)
    )
  expect(existing).toEqual([])
  expect(urls.length).toBe(2)
})

test('scheduled scan claims CDN job and sends provider result to SQL', async () => {
  await tickClaim(
    db,
    50,
    false,
    [
      ['huawei', 'dns', 'owner'],
      ['aliyun', 'cdn', 'owner']
    ],
    [['example.org', 1, [2]]]
  )
  await q('UPDATE cert.domain SET renew_ts=999999999')
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ((SELECT id FROM cert.domain),$1,$2,$3,$4)',
    [leaf, 'PRIVATE KEY', 999999999, 50]
  )
  const calls = []
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    calls.push(action)
    if (action === 'DescribeUserDomains')
      return {
        ok: true,
        status: 200,
        json: async () => ({
          Domains: {
            PageData: [{ DomainName: 'example.org', DomainStatus: 'online' }]
          },
          TotalCount: 1
        })
      }
    if (action === 'DescribeCdnHttpsDomainList')
      return {
        ok: true,
        status: 200,
        json: async () => ({ CertInfos: { CertInfo: [] }, TotalCount: 0 })
      }
    if (action === 'SetCdnDomainSSLCertificate')
      return { ok: true, status: 200, json: async () => ({}) }
    throw Error('unexpected action ' + action)
  }
  const counts = await scanRun(env, 100 * 60000, fetch_impl)
  expect(counts).toEqual([0, 0, 1, false, 0, 0])
  expect(calls).toContain('SetCdnDomainSSLCertificate')
  expect(await q('SELECT count(*)::int FROM cert.cdn_job')).toEqual([[0]])
  expect(await q('SELECT count(*)::int FROM cert.cert')).toEqual([[1]])
})

test('alert run posts unsent error and marks it sent', async () => {
  await q(
    'INSERT INTO ops.err_log(module,biz_key,err_code,err_msg,retry,occurred_ts,alert_next_ts) VALUES ($1,$2,$3,$4,$5,$6,$7)',
    ['cert.push', 'example.org', 5, 'exhausted', 5, 100, 100]
  )
  let posted
  const fetch_impl = async (url, init) => {
    posted = [url, JSON.parse(init.body)]
    return { ok: true, status: 200 }
  }
  const results = await alertRun(env, 100 * 60000, fetch_impl)
  expect(results).toEqual([['1', 0]])
  expect(posted[0]).toBe('https://alert.example/hook')
  expect(posted[1].module).toBe('cert.push')
  expect(await q('SELECT alert_sent FROM ops.err_log')).toEqual([[true]])
})

test('connect push writes JSON payload and checks ACK', async () => {
  let sent,
    closed = false
  const socket = {
    writable: {
      getWriter: () => ({
        write: async (bytes) => {
          sent = new TextDecoder().decode(bytes)
        },
        releaseLock: () => {}
      })
    },
    readable: {
      getReader: () => ({
        read: async () => ({ value: new TextEncoder().encode('ACK:ok') }),
        releaseLock: () => {}
      })
    },
    close: async () => {
      closed = true
    }
  }
  const connect_fn = async (hostname, port, secure) => {
    expect(hostname).toBe('127.0.0.1')
    expect(port).toBe(8443)
    expect(secure).toBe('on')
    return socket
  }
  const reply = await tcpPush(
    '127.0.0.1:8443',
    'example.org',
    'CERT-PEM',
    'KEY-PEM',
    connect_fn
  )
  expect(reply).toBe('ACK:ok')
  expect(JSON.parse(sent)).toMatchObject({
    domain: 'example.org',
    pem_len: 8,
    crt_pem: 'CERT-PEM'
  })
  expect(closed).toBe(true)
})

test('daily cleanup runs at UTC 00:17 and calls provider inventory without error', async () => {
  await tickClaim(
    db,
    50,
    false,
    [
      ['huawei', 'dns', 'owner'],
      ['aliyun', 'cdn', 'owner']
    ],
    [['example.org', 1, [2]]]
  )
  await q('UPDATE cert.domain SET renew_ts=999999999')
  const actions = []
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    actions.push(action)
    if (action === 'ListCloudResources')
      return {
        ok: true,
        status: 200,
        json: async () => ({ Data: [], Total: 0, CurrentPage: 1, ShowSize: 50 })
      }
    if (action === 'DescribeCdnHttpsDomainList')
      return {
        ok: true,
        status: 200,
        json: async () => ({ CertInfos: { CertInfo: [] }, TotalCount: 0 })
      }
    if (action === 'ListUserCertificateOrder')
      return {
        ok: true,
        status: 200,
        json: async () => ({
          CertificateOrderList: [],
          TotalCount: 0,
          CurrentPage: 1,
          ShowSize: 50
        })
      }
    throw Error('unexpected cleanup action ' + action)
  }
  const counts = await scanRun(env, 1457 * 60000, fetch_impl)
  expect(counts).toEqual([0, 0, 0, false, 0, 0])
  expect(actions).toContain('ListUserCertificateOrder')
})

test('status endpoint returns formatted domain and SaaS state', async () => {
  await tickClaim(
    db,
    50,
    false,
    [
      ['huawei', 'dns', 'owner'],
      ['aliyun', 'cdn', 'owner']
    ],
    [['example.org', 1, [2]]]
  )
  const res = await worker.fetch(new Request('http://worker/status'), env),
    body = await res.json()
  expect(res.status).toBe(200)
  expect(body.domain_li.length).toBe(1)
  expect(body.domain_li[0].domain).toBe('example.org')
  expect(body.domain_li[0].has_cert).toBe(false)
  expect(body.domain_li[0].days_left).toBe(null)
  expect(body.saas).toEqual([])
})

const cleanupFetch = (actions) => async (url, init) => {
    const action = actionOf(init)
    actions.push(action)
    if (action === 'ListUserCertificateOrder')
      return {
        ok: true,
        status: 200,
        json: async () => ({ CertificateOrderList: [], TotalCount: 0 })
      }
    throw Error('unexpected cleanup action ' + action)
  },
  seedCleanup = async () => {
    await tickClaim(
      db,
      50,
      false,
      [
        ['huawei', 'dns', 'owner'],
        ['aliyun', 'cdn', 'owner']
      ],
      [['example.org', 1, [2]]]
    )
    await q('UPDATE cert.domain SET renew_ts=999999999')
  },
  offline_env = {
    OPS: db,
    CERT_CONFIG: JSON.stringify([
      [['huawei', 'dns', 'owner', ['ak', 'sk']]],
      [['example.org', 0, []]],
      [],
      null
    ])
  },
  seedAlertAndPush = async (min) => {
    await tickClaim(
      db,
      min,
      false,
      [['huawei', 'dns', 'owner']],
      [['example.org', 1, []]]
    )
    await q('UPDATE cert.domain SET renew_ts=999999999')
    const domain_id = (await q('SELECT id FROM cert.domain'))[0][0]
    await q(
      'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
      [domain_id, leaf, 'PRIVATE KEY', 999999999, min]
    )
    await q(
      'INSERT INTO cert.push_target(domain_id,kind,endpoint,cred_ref) VALUES ($1,1,$2,$3)',
      [domain_id, '127.0.0.1:443', 'push']
    )
    await q(
      'INSERT INTO ops.err_log(module,biz_key,err_code,err_msg,retry,occurred_ts,alert_next_ts) VALUES ($1,$2,$3,$4,$5,$6,$7)',
      ['cert.push', 'example.org', 5, 'exhausted', 5, min, min]
    )
  },
  pushAttempt = async () =>
    q(
      "SELECT attempt FROM cert.task_retry t JOIN cert.task_type tt ON tt.id=t.task_type_id WHERE tt.name='push_cert'"
    )

test('daily cleanup claims each UTC day once across duplicate wakeups', async () => {
  await seedCleanup()
  let actions = []
  await scanRun(env, 1457 * 60000, cleanupFetch(actions))
  expect(actions).toEqual(['ListUserCertificateOrder'])
  actions = []
  await scanRun(env, 1457 * 60000, cleanupFetch(actions))
  expect(actions).toEqual([])
  expect(await q('SELECT day FROM cert.cleanup_day')).toEqual([[1]])
  await scanRun(env, 2897 * 60000, cleanupFetch(actions))
  expect(actions).toEqual(['ListUserCertificateOrder'])
  expect(await q('SELECT day FROM cert.cleanup_day ORDER BY day')).toEqual([
    [1],
    [2]
  ])
})

test('daily cleanup failure writes ops.err_log with a bounded message', async () => {
  await seedCleanup()
  const failing_fetch = async (url, init) => {
    if (actionOf(init) === 'ListUserCertificateOrder')
      throw Error('cleanup backend down')
    throw Error('unexpected cleanup action')
  }
  const counts = await scanRun(env, 1457 * 60000, failing_fetch)
  expect(counts).toEqual([0, 0, 0, false, 0, 0])
  expect(
    await q(
      'SELECT module,biz_key,err_code,err_msg,retry,occurred_ts,alert_sent,alert_next_ts FROM ops.err_log'
    )
  ).toEqual([
    ['cert.cleanup', '1:0', 1, 'cleanup backend down', 0, 1457, false, 1457]
  ])
  const long_msg = 'z'.repeat(600)
  const long_fetch = async (url, init) => {
    if (actionOf(init) === 'ListUserCertificateOrder') throw Error(long_msg)
    throw Error('unexpected cleanup action')
  }
  await scanRun(env, 2897 * 60000, long_fetch)
  const rows = await q('SELECT biz_key, err_msg FROM ops.err_log ORDER BY id')
  expect(rows[1][0]).toBe('2:0')
  expect(rows[1][1].length).toBe(500)
  expect(await q('SELECT day FROM cert.cleanup_day ORDER BY day')).toEqual([
    [1],
    [2]
  ])
})

test('trigger routes alert invocations by target path and source path', async () => {
  const cases = [
    { target_sub_path: '/cert/alert', tsMs: 200 * 60000 },
    { path: '/cert/alert', tsMs: 200 * 60000 },
    { source_path: 'err_log', tsMs: 200 * 60000 }
  ]
  for (const ev of cases) {
    await db.exec(reset_sql)
    await seedAlertAndPush(100)
    expect(await worker.trigger(ev, offline_env)).toEqual({ status: 'ack' })
    expect(await q('SELECT alert_retry FROM ops.err_log')).toEqual([[1]])
    expect(await q('SELECT next_ts FROM cert.push_job')).toEqual([[0]])
    expect(await q('SELECT count(*)::int FROM cert.task_retry')).toEqual([[0]])
  }
})

test('trigger routes push invocations by target path and source path', async () => {
  const cases = [
    { target_sub_path: '/cert/push', tsMs: 200 * 60000 },
    { path: '/cert/push', tsMs: 200 * 60000 },
    { source_path: 'push_target', tsMs: 200 * 60000 }
  ]
  for (const ev of cases) {
    await db.exec(reset_sql)
    await seedAlertAndPush(100)
    expect(await worker.trigger(ev, offline_env)).toEqual({ status: 'ack' })
    expect(await q('SELECT alert_retry FROM ops.err_log')).toEqual([[0]])
    expect(await q('SELECT next_ts FROM cert.push_job')).toEqual([[205]])
    expect(await pushAttempt()).toEqual([[1]])
  }
})

test('trigger and scheduled routes scan invocations through the full sweep', async () => {
  const cases = [
    { target_sub_path: '/cert/scan', tsMs: 200 * 60000 },
    { path: '/cert/scan', tsMs: 200 * 60000 },
    { source_path: 'cert', tsMs: 200 * 60000 },
    { tsMs: 200 * 60000 },
    null
  ]
  for (const ev of cases) {
    await db.exec(reset_sql)
    await seedAlertAndPush(100)
    if (ev === null)
      await worker.scheduled({ scheduledTime: 200 * 60000 }, offline_env)
    else expect(await worker.trigger(ev, offline_env)).toEqual({ status: 'ack' })
    expect(await q('SELECT alert_retry FROM ops.err_log')).toEqual([[1]])
    expect(await q('SELECT next_ts FROM cert.push_job')).toEqual([[205]])
    expect(await pushAttempt()).toEqual([[1]])
  }
})

test('Cloudflare SaaS requests fall back to Global API Key on 10000 denial', async () => {
  const zone_hex = '12345678123412341234123456789abc'
  const cf_env = {
      OPS: db,
      CERT_CONFIG: JSON.stringify([
        [
          [
            'cloudflare',
            'saas',
            'owner',
            ['token-only', 'owner@example.org', 'global-key']
          ]
        ],
        [],
        [['saas.example.org', zone_hex, 0]],
        null
      ])
    },
    headers = []
  const fetch_impl = async (url, init) => {
    headers.push(init.headers)
    if (init.headers.Authorization)
      return {
        ok: false,
        status: 403,
        json: async () => ({
          success: false,
          errors: [{ code: 10000, message: 'request is not authorized' }]
        })
      }
    return {
      ok: true,
      status: 200,
      json: async () => ({
        success: true,
        result: [
          {
            id: '12345678-1234-1234-1234-123456789abc',
            hostname: 'saas.example.org',
            status: 'active',
            ssl: {
              status: 'active',
              method: 'http',
              expires_on: '2027-01-01T00:00:00Z',
              validity_days: 90
            }
          }
        ]
      })
    }
  }
  const ctx = ctxBuild(configLoad(cf_env), [], [], fetch_impl),
    provider = ctx[CTX_PROVIDER_FOR]('saas.example.org', zone_hex),
    result = await provider('saas.example.org', 100, null, null)
  expect(headers.length).toBe(2)
  expect(headers[0].Authorization).toBe('Bearer token-only')
  expect(headers[1]['X-Auth-Email']).toBe('owner@example.org')
  expect(headers[1]['X-Auth-Key']).toBe('global-key')
  expect(result[0]).toEqual([0, 0, 1])
  expect(result[1][1]).toBe('active')
  expect(result[1][2]).toBe('active')
})

const ZONE_HEX = '12345678123412341234123456789abc',
  CF_UUID = '12345678-1234-1234-1234-123456789abc',
  SAAS_PROOF = 'saas-ownership-proof',
  jsonRes = (body, status = 200) => ({
    ok: status >= 200 && status < 300,
    status,
    json: async () => body
  }),
  aliyunDnsMock = () => {
    const rows = [],
      calls = []
    let seq = 1
    const fetch_impl = async (url, init) => {
      expect(url).toBe('https://alidns.aliyuncs.com/')
      const action = actionOf(init),
        params = Object.fromEntries(new URLSearchParams(init.body ?? ''))
      calls.push([action, params])
      if (action === 'DescribeDomainRecords')
        return jsonRes({
          TotalCount: rows.length,
          DomainRecords: { Record: rows }
        })
      if (action === 'AddDomainRecord') {
        rows.push({
          RecordId: String(seq++),
          RR: params.RR,
          Type: params.Type,
          Value: params.Value,
          TTL: Number(params.TTL),
          Status: 'ENABLE',
          Line: 'default'
        })
        return jsonRes({ RecordId: String(seq - 1) })
      }
      if (action === 'DeleteDomainRecord') {
        const index = rows.findIndex((row) => row.RecordId === params.RecordId)
        if (index >= 0) rows.splice(index, 1)
        return jsonRes({})
      }
      throw Error('unexpected Aliyun DNS action ' + action)
    }
    return { rows, calls, fetch_impl }
  },
  cloudflareMock = () => {
    const state = { row: null, calls: [] }
    const fetch_impl = async (url, init) => {
      const prefix =
          'https://api.cloudflare.com/client/v4/zones/' + ZONE_HEX + '/',
        method = init.method ?? 'GET'
      if (!url.startsWith(prefix)) throw Error('unexpected CF url ' + url)
      const path = url.slice(prefix.length)
      state.calls.push([method, path])
      if (method === 'GET' && path.startsWith('custom_hostnames?'))
        return jsonRes({ success: true, result: state.row ? [state.row] : [] })
      if (method === 'POST' && path === 'custom_hostnames') {
        state.row = {
          id: CF_UUID,
          hostname: 'saas.example.org',
          status: 'pending',
          ssl: { status: 'pending_validation', method: 'http' },
          ownership_verification: {
            type: 'txt',
            name: '_cf-custom-hostname.saas.example.org',
            value: SAAS_PROOF
          }
        }
        return jsonRes({ success: true, result: state.row })
      }
      throw Error('unexpected CF request ' + method + ' ' + path)
    }
    return { state, fetch_impl }
  },
  saasMock = () => {
    const dns = aliyunDnsMock(),
      cf = cloudflareMock()
    return {
      dns,
      cf,
      fetch_impl: async (url, init) =>
        url.startsWith('https://alidns.aliyuncs.com/')
          ? dns.fetch_impl(url, init)
          : cf.fetch_impl(url, init)
    }
  },
  aliyun_env = {
    OPS: db,
    CERT_CONFIG: JSON.stringify([
      [['aliyun', 'dns', 'owner', ['ak', 'sk']]],
      [['example.org', 0, []]],
      [],
      null
    ])
  },
  saasEnv = (saas) => ({
    OPS: db,
    CERT_CONFIG: JSON.stringify([
      [
        ['aliyun', 'dns', 'owner', ['ak', 'sk']],
        ['cloudflare', 'saas', 'owner', ['token', 'owner@example.org', 'key']]
      ],
      [['saas.example.org', 0, []]],
      saas,
      null
    ])
  }),
  saasPublish = async (mock, env) => {
    await scanRun(env, 60 * 60000, mock.fetch_impl)
    await scanRun(env, 65 * 60000, mock.fetch_impl)
  },
  dnsActions = (mock, action) =>
    mock.dns.calls.filter(([name]) => name === action)

test('scheduled scan publishes ACME TXT through the Aliyun DNS provider', async () => {
  const min = 100,
    mock = aliyunDnsMock()
  await tickClaim(db, min, false, [['aliyun', 'dns', 'owner']], [
    ['example.org', 1, []]
  ])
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
    [record_id, 'token-1', min + 30]
  )
  await q(
    'INSERT INTO cert.dns_job(record_set_id,next_ts) VALUES ($1,$2)',
    [record_id, min]
  )
  const counts = await scanRun(aliyun_env, min * 60000, mock.fetch_impl)
  expect(counts).toEqual([0, 1, 0, false, 0, 0])
  expect(mock.calls).toEqual([
    [
      'DescribeDomainRecords',
      {
        DomainName: 'example.org',
        RRKeyWord: '_acme-challenge',
        PageNumber: '1',
        PageSize: '100'
      }
    ],
    [
      'AddDomainRecord',
      {
        DomainName: 'example.org',
        RR: '_acme-challenge',
        Type: 'TXT',
        Value: 'token-1',
        TTL: '600'
      }
    ]
  ])
  expect(await q('SELECT owned FROM cert.challenge_value')).toEqual([[true]])
  expect(await q('SELECT next_ts FROM cert.dns_job')).toEqual([[min + 1]])
})

test('Cloudflare SaaS ownership TXT is published then cleaned up end to end', async () => {
  const mock = saasMock(),
    env = saasEnv([['saas.example.org', ZONE_HEX, 1]])
  await scanRun(env, 60 * 60000, mock.fetch_impl)
  expect(await q('SELECT status FROM cert.cf_hostname')).toEqual([[1]])
  expect(await q('SELECT value, expire_ts FROM cert.challenge_value')).toEqual([
    [SAAS_PROOF, 120]
  ])
  expect(dnsActions(mock, 'AddDomainRecord')).toEqual([])
  await scanRun(env, 65 * 60000, mock.fetch_impl)
  expect(dnsActions(mock, 'AddDomainRecord')).toEqual([
    [
      'AddDomainRecord',
      {
        DomainName: 'saas.example.org',
        RR: '_cf-custom-hostname',
        Type: 'TXT',
        Value: SAAS_PROOF,
        TTL: '600'
      }
    ]
  ])
  expect(await q('SELECT owned FROM cert.challenge_value')).toEqual([[true]])
  mock.cf.state.row = {
    ...mock.cf.state.row,
    status: 'active',
    ssl: {
      status: 'active',
      method: 'http',
      expires_on: '2027-01-01T00:00:00Z',
      validity_days: 90
    }
  }
  await scanRun(env, 70 * 60000, mock.fetch_impl)
  expect(await q('SELECT status FROM cert.cf_hostname')).toEqual([[2]])
  expect(await q('SELECT expire_ts FROM cert.challenge_value')).toEqual([[70]])
  await scanRun(env, 75 * 60000, mock.fetch_impl)
  expect(dnsActions(mock, 'DeleteDomainRecord').length).toBe(1)
  expect(mock.dns.rows).toEqual([])
  await scanRun(env, 77 * 60000, mock.fetch_impl)
  expect(await q('SELECT count(*)::int FROM cert.challenge_value')).toEqual([[0]])
  expect(await q('SELECT count(*)::int FROM cert.dns_job')).toEqual([[0]])
  expect(await q('SELECT status FROM cert.cf_hostname')).toEqual([[2]])
})

test('removing the last Cloudflare SaaS binding deletes the ownership TXT record', async () => {
  const mock = saasMock(),
    env = saasEnv([['saas.example.org', ZONE_HEX, 1]])
  await saasPublish(mock, env)
  expect(mock.dns.rows.map((row) => row.Value)).toEqual([SAAS_PROOF])
  await q('UPDATE cert.cf_hostname SET next_ts=999999')
  await q('UPDATE cert.challenge_value SET expire_ts=999999')
  const removed_env = saasEnv([]),
    counts = await scanRun(removed_env, 360 * 60000, mock.fetch_impl)
  expect(counts[3]).toBe(true)
  expect(await q('SELECT count(*)::int FROM cert.cf_hostname')).toEqual([[0]])
  expect(await q('SELECT count(*)::int FROM cert.cf_zone')).toEqual([[0]])
  expect(await q('SELECT expire_ts FROM cert.challenge_value')).toEqual([[0]])
  expect(mock.dns.rows.map((row) => row.Value)).toEqual([SAAS_PROOF])
  await scanRun(removed_env, 361 * 60000, mock.fetch_impl)
  expect(dnsActions(mock, 'DeleteDomainRecord').length).toBe(1)
  expect(mock.dns.rows).toEqual([])
  await scanRun(removed_env, 363 * 60000, mock.fetch_impl)
  expect(await q('SELECT count(*)::int FROM cert.challenge_value')).toEqual([[0]])
  expect(await q('SELECT count(*)::int FROM cert.dns_job')).toEqual([[0]])
})
