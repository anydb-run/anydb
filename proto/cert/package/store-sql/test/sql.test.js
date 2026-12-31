import { PGlite } from '@electric-sql/pglite'
import { afterAll, beforeAll, beforeEach, expect, test } from 'bun:test'
import read from '@1-/read'
import { sqlJson, sqlRows } from '../src/db.js'
import { tickClaim } from '../src/tick.js'
import { dnsOwn, dnsFinish } from '../src/dns.js'
import { cdnFinish } from '../src/cdn.js'
import { pushClaim, pushFinish } from '../src/push.js'
import { alertClaim, alertFinish, cleanupClaim, errAdd } from '../src/alert.js'

const sqlDir = import.meta.dirname + '/../../../sql',
  db = new PGlite(),
  q = async (sql, params = []) => sqlRows(db, sql, params)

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
  await db.exec(ddl)
  const table_li = await q(
    "SELECT table_schema || '.' || table_name FROM information_schema.tables WHERE table_schema IN ('cert','ops')"
  )
  reset_sql =
    'TRUNCATE ' +
    table_li.map(([name]) => name).join(',') +
    ' RESTART IDENTITY CASCADE'
}, 30000)

beforeEach(() => db.exec(reset_sql))
afterAll(() => db.close())

const sync = async (domain = 'example.org') =>
  tickClaim(
    db,
    100,
    false,
    [
      ['huawei', 'dns', 'test@example.org'],
      ['aliyun', 'cdn', 'test@example.org']
    ],
    [[domain, 1, [2]]]
  )

test('schema is repeatable and tick syncs domains and bindings', async () => {
  const [acme, dns, cdn, cf, push, alert, bindings] = await sync()
  expect(acme.length).toBe(1)
  expect(acme[0][2]).toBe(0)
  expect(dns).toEqual([])
  expect(cdn).toEqual([])
  expect(cf).toBe(false)
  expect(push).toEqual([])
  expect(alert).toEqual([])
  expect(bindings.length).toBe(1)
  expect(bindings[0][0]).toBeString()
  expect(bindings[0][1]).toBeString()
  expect(bindings[0][2].length).toBe(1)
  expect(await q('SELECT domain FROM cert.domain')).toEqual([['example.org']])
  expect(await q('SELECT active FROM cert.cdn')).toEqual([[true]])
})

test('ACME job opens order and enqueues DNS ownership', async () => {
  const [claimed, , , , , , bindings] = await sync()
  expect(bindings.length).toBe(1)
  expect(claimed.length).toBe(1)
  expect(claimed[0][2]).toBe(0)
  const job_id = claimed[0][0]
  await q('SELECT cert.acme_open($1,$2,$3,$4,$5::jsonb)', [
    job_id,
    100,
    'https://ca/order/1',
    'https://ca/finalize/1',
    JSON.stringify([
      ['https://ca/challenge/1', 'token-1'],
      ['https://ca/challenge/2', 'token-2']
    ])
  ])
  expect(await q('SELECT state FROM cert.cert_job')).toEqual([[1]])
  expect(
    await q(
      'SELECT value, owned, expire_ts FROM cert.challenge_value ORDER BY id'
    )
  ).toEqual([
    ['token-1', null, 115],
    ['token-2', null, 115]
  ])
  const batch = sqlJson((await q('SELECT cert.dns_batch($1)', [100]))[0]?.[0])
  expect(batch.length).toBe(1)
  expect(batch[0][0]).toBeString()
  expect(batch[0][2]).toBe(1)
  expect(batch[0][6].length).toBe(2)
  const group = batch[0]
  const accepted = await dnsOwn(db, 100, [
    [group[0], group[3], group[6].map((row) => [row[0], row[3], row[2], true])]
  ])
  expect(accepted).toEqual([group[0]])
  expect(await q('SELECT owned FROM cert.challenge_value ORDER BY id')).toEqual(
    [[true], [true]]
  )
  await dnsFinish(db, 100, [[group[0], group[3], 2, []]])
  expect(await q('SELECT next_ts FROM cert.dns_job')).toEqual([[101]])
  expect(await q('SELECT count(*)::int FROM cert.task_retry')).toEqual([[0]])
  const next_batch = sqlJson(
    (await q('SELECT cert.dns_batch($1)', [101]))[0]?.[0]
  )
  expect(next_batch.length).toBe(1)
  await dnsFinish(db, 101, [[group[0], group[3], 0, []]])
  expect(await q('SELECT count(*)::int FROM cert.dns_job')).toEqual([[0]])
  expect(await q('SELECT bool_and(owned) FROM cert.challenge_value')).toEqual([
    [true]
  ])
})

test('ACME finalize persists key and saves certificate after retry', async () => {
  const [claimed] = await sync(),
    job_id = claimed[0][0]
  await q('SELECT cert.acme_open($1,$2,$3,$4,$5::jsonb)', [
    job_id,
    100,
    'https://ca/order/2',
    'https://ca/finalize/2',
    '[]'
  ])
  const claimed_rows = sqlJson(
    (await q('SELECT cert.acme_claim($1)', [101]))[0]?.[0]
  )
  expect(claimed_rows.length).toBe(1)
  expect(claimed_rows[0][2]).toBe(2)
  expect(claimed_rows[0][4]).toBe('https://ca/finalize/2')
  const prepared = await q('SELECT * FROM cert.acme_finish($1,$2::jsonb)', [
    101,
    JSON.stringify([[String(job_id), 2, 'KEY', 'CSR']])
  ])
  expect(prepared).toEqual([[String(job_id), true]])
  expect(
    await q('SELECT pending_key,pending_csr FROM cert.acme_order')
  ).toEqual([['KEY', 'CSR']])
  const resumed = sqlJson(
    (await q('SELECT cert.acme_claim($1)', [102]))[0]?.[0]
  )
  expect(resumed.length).toBe(1)
  expect(resumed[0][2]).toBe(3)
  expect(resumed[0][4]).toBe('https://ca/finalize/2')
  expect(resumed[0][5]).toBe(true)
  expect(resumed[0][7]).toBe('CSR')
  await q('SELECT cert.acme_finish($1,$2::jsonb)', [
    102,
    JSON.stringify([[String(job_id), 3, 'CERT', 200, 150]])
  ])
  expect(await q('SELECT crt,key,expire_ts,update_ts FROM cert.cert')).toEqual([
    ['CERT', 'KEY', 200, 102]
  ])
  expect(await q('SELECT count(*)::int FROM cert.cert_job')).toEqual([[0]])
  expect(await q('SELECT renew_ts FROM cert.domain')).toEqual([[150]])
})

test('CDN job enqueues on certificate insert and retries then exhausts with alert', async () => {
  const [, , , , , , bindings] = await sync()
  const domain_id = bindings[0][0]
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, 'CERT', 'KEY', 200, 100]
  )
  const jobs = await q('SELECT j.id,j.next_ts FROM cert.cdn_job j')
  expect(jobs.length).toBe(1)
  const claim = await q('SELECT * FROM cert.cdn_claim($1,$2,$3)', [100, 102, 4])
  expect(claim.length).toBe(1)
  expect(claim[0][2]).toBe('CERT')
  await cdnFinish(db, 100, 102, [[String(claim[0][0]), 4]])
  const retry = await q('SELECT next_ts FROM cert.cdn_job')
  expect(retry[0][0]).toBeGreaterThan(100)
  for (let i = 0; i < 5; ++i) {
    const next_ts = (await q('SELECT next_ts FROM cert.cdn_job'))[0][0],
      c = await q('SELECT * FROM cert.cdn_claim($1,$2,$3)', [
        next_ts,
        next_ts + 2,
        4
      ])
    expect(c.length).toBe(1)
    await cdnFinish(db, next_ts, next_ts + 2, [[String(c[0][0]), 4]])
  }
  expect((await q('SELECT count(*)::int FROM cert.cdn_job'))[0][0]).toBe(0)
  expect((await q('SELECT reconcile_ts FROM cert.cdn'))[0][0]).toBeGreaterThan(
    0
  )
  expect(
    await q('SELECT count(*)::int FROM ops.err_log WHERE module=$1', [
      'cert.cdn'
    ])
  ).toEqual([[1]])
})

test('push target trigger, TCP result and alert outbox state flow', async () => {
  const [, , , , , , bindings] = await sync()
  const domain_id = bindings[0][0]
  await q(
    'INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES ($1,$2,$3,$4,$5)',
    [domain_id, 'CERT', 'KEY', 200, 100]
  )
  await q(
    'INSERT INTO cert.push_target(domain_id,kind,endpoint,cred_ref) VALUES ($1,1,$2,$3)',
    [domain_id, '127.0.0.1:443', 'push']
  )
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[1]])
  const rows = await pushClaim(db, 100, 102, 4)
  expect(rows.length).toBe(1)
  expect(rows[0][2]).toBe(1)
  expect(rows[0][3]).toBe('127.0.0.1:443')
  expect(rows[0][4]).toBe('example.org')
  await pushFinish(db, 100, 102, [[String(rows[0][0]), 0]])
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])

  // A failure retries, then exhaustion writes one alert outbox row.
  const cert = await q('SELECT id FROM cert.cert')
  await q('UPDATE cert.cert SET crt=$1, update_ts=101 WHERE id=$2', [
    'CERT2',
    cert[0][0]
  ])
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[1]])
  for (let i = 0; i < 6; ++i) {
    const next_ts = (await q('SELECT next_ts FROM cert.push_job'))[0][0],
      due = await pushClaim(db, next_ts, next_ts + 2, 4)
    expect(due.length).toBe(1)
    await pushFinish(db, next_ts, next_ts + 2, [[String(due[0][0]), 1]])
  }
  expect(
    await q('SELECT count(*)::int FROM ops.err_log WHERE module=$1', [
      'cert.push'
    ])
  ).toEqual([[1]])
  expect(await q('SELECT count(*)::int FROM cert.push_job')).toEqual([[0]])
  const alert_min = (await q('SELECT alert_next_ts FROM ops.err_log'))[0][0],
    alerts = await alertClaim(db, alert_min, 2, 8)
  expect(alerts.length).toBe(1)
  await alertFinish(db, alert_min, 2, [[String(alerts[0][0]), 0]])
  expect(await q('SELECT alert_sent FROM ops.err_log')).toEqual([[true]])
})

test('alert claim and finish retry on webhook failure', async () => {
  await q(
    'INSERT INTO ops.err_log(module,biz_key,err_code,err_msg,retry,occurred_ts) VALUES ($1,$2,$3,$4,$5,$6)',
    ['cert.test', 'k', 1, 'boom', 5, 100]
  )
  const rows = await alertClaim(db, 100, 2, 8)
  expect(rows.length).toBe(1)
  await alertFinish(db, 100, 2, [[String(rows[0][0]), 1]])
  expect(
    await q(
      'SELECT alert_sent, alert_retry, alert_next_ts > 100 FROM ops.err_log'
    )
  ).toEqual([[false, 1, true]])
})

test('cleanup claim is idempotent per day and errAdd writes the alert outbox', async () => {
  expect(await cleanupClaim(db, 1457)).toBe(true)
  expect(await cleanupClaim(db, 1457)).toBe(false)
  expect(await cleanupClaim(db, 1458)).toBe(true)
  expect(await q('SELECT day FROM cert.cleanup_day ORDER BY day')).toEqual([
    [1457],
    [1458]
  ])
  await errAdd(db, 'cert.cleanup', '1:0', 1, 'cleanup failed', 0, 100)
  await errAdd(db, 'cert.cleanup', '1:1', 1, 'x'.repeat(600), 0, 100)
  await errAdd(db, 'cert.cleanup', '1:2', 1, null, 0, 100)
  expect(
    await q(
      'SELECT module, biz_key, err_code, err_msg, retry, occurred_ts, alert_sent, alert_next_ts FROM ops.err_log ORDER BY id'
    )
  ).toEqual([
    ['cert.cleanup', '1:0', 1, 'cleanup failed', 0, 100, false, 100],
    ['cert.cleanup', '1:1', 1, 'x'.repeat(500), 0, 100, false, 100],
    ['cert.cleanup', '1:2', 1, '', 0, 100, false, 100]
  ])
})
