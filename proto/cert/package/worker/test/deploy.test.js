import { PGlite } from '@electric-sql/pglite'
import { expect, test } from 'bun:test'
import { Buffer } from 'node:buffer'
import read from '@1-/read'
import {
  BUNDLE_NAME_LI,
  SQL_FILE_LI,
  SQL_ROLLBACK_FILE_LI,
  cliOptParse,
  deployApply,
  deployReqLiBuild,
  rollbackApply,
  rollbackRun,
  sqlBundleRead,
  summaryFormat,
  workerBundleBuild
} from '../src/deploy.js'

const CERT_ROOT = import.meta.dirname + '/../../..',
  SQL_DIR = CERT_ROOT + '/sql',
  SCHEMA_FILE_LI = SQL_FILE_LI.filter((name) => name !== '50_cron.sql'),
  // Fake pg_cron objects so the rollback script is exercised without a real
  // extension. The unschedule overload mirrors pg_cron's name-based variant.
  CRON_DDL =
    'CREATE SCHEMA IF NOT EXISTS cron;\n' +
    'CREATE TABLE cron.job (jobid bigint PRIMARY KEY, jobname text NOT NULL);\n' +
    'CREATE OR REPLACE FUNCTION cron.unschedule(p_name text) RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN DELETE FROM cron.job WHERE jobname=p_name; RETURN TRUE; END $$;\n',
  schemaExec = async (db, with_cron) => {
    const body = await Promise.all(
        SCHEMA_FILE_LI.map((name) => read(SQL_DIR + '/' + name))
      ),
      ddl =
        'CREATE SCHEMA IF NOT EXISTS anydb;\n' +
        'CREATE OR REPLACE FUNCTION anydb.invoke() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;\n' +
        (with_cron ? CRON_DDL : '') +
        body.join('\n').replace(/anydb\.invoke\('[^']*'\)/g, 'anydb.invoke()')
    await db.exec(ddl)
  },
  triggerQuery = (db) =>
    db
      .query(
        "SELECT tgname FROM pg_trigger WHERE NOT tgisinternal AND tgname LIKE 'trg_%wake' ORDER BY tgname"
      )
      .then((res) => res.rows.map((row) => row.tgname)),
  SAMPLE_CONFIG = JSON.stringify([
    [
      ['huawei', 'dns', 'owner@example.org', ['secret-ak', 'secret-sk']],
      ['aliyun', 'cdn', 'owner@example.org', ['cdn-ak', 'cdn-sk']]
    ],
    [['example.org', 0, [1]]],
    [],
    ['SECRET-ACME-PEM', 'https://acme.example/acct/1']
  ]),
  SAMPLE_ALERT_URL = 'https://alert.example/webhook?token=top-secret-hook'

test('sqlBundleRead loads ordered sql/00..50 files', async () => {
  const sql_li = await sqlBundleRead(CERT_ROOT + '/sql', SQL_FILE_LI)
  expect(sql_li.map(([name]) => name)).toEqual([
    '00_schema.sql',
    '10_common.sql',
    '20_cert.sql',
    '30_cdn.sql',
    '35_saas.sql',
    '36_push.sql',
    '40_trigger.sql',
    '50_cron.sql'
  ])
  expect(sql_li[6][1]).toContain("anydb.invoke('/cert/scan')")
  expect(sql_li[7][1]).toContain("worker:///cert/scan")
})

test('workerBundleBuild produces ESM bundle keeping cloudflare:sockets external', async () => {
  const [code, byte_len, data_b64] = await workerBundleBuild(
    CERT_ROOT + '/package/worker/src/index.js'
  )
  expect(byte_len).toBeGreaterThan(1000)
  expect(code).toContain('cloudflare:sockets')
  expect(Buffer.from(data_b64, 'base64').byteLength).toBe(byte_len)
})

test('deployReqLiBuild builds 3 modules with env_var_li and empty cron_li', async () => {
  const [, byte_len, data_b64] = await workerBundleBuild(
      CERT_ROOT + '/package/worker/src/index.js'
    ),
    req_li = deployReqLiBuild(
      7,
      'ops_db',
      'OPS',
      byte_len,
      data_b64,
      SAMPLE_CONFIG,
      SAMPLE_ALERT_URL,
      BUNDLE_NAME_LI
    )
  expect(req_li.map((req) => req.manifest.name)).toEqual([
    'cert/scan',
    'cert/push',
    'cert/alert'
  ])
  for (const req of req_li) {
    expect(req.manifest.tenant_id).toBe(7)
    expect(req.manifest.entry).toBe('index.js')
    expect(req.manifest.cron_li).toEqual([])
    expect(req.manifest.binding_li).toEqual([
      { binding: 'OPS', db_name: 'ops_db', read_only: false }
    ])
    expect(req.manifest.bucket_li).toEqual([])
    expect(req.manifest.chunk_li).toEqual([
      {
        path: 'index.js',
        kind: 'esm',
        size: byte_len,
        crc32c: 0,
        encoding: 'identity'
      }
    ])
    expect(req.manifest.env_var_li).toEqual([
      { key: 'CERT_CONFIG', value: SAMPLE_CONFIG },
      { key: 'ALERT_WEBHOOK_URL', value: SAMPLE_ALERT_URL }
    ])
    expect(req.chunk_li).toEqual([{ path: 'index.js', data_b64 }])
  }
})

test('dry-run summary and cliOptParse never expose secret values', async () => {
  const opt_li = cliOptParse(
      ['--dry-run', '--tenant-id', '9', '--db-name=cert_db'],
      {
        ANYDB_API_TOKEN: 'bearer-secret-xyz',
        ANYDB_PG_DSN: 'postgres://user:pg-secret-pass@127.0.0.1:5432/cert_db',
        CERT_CONFIG: SAMPLE_CONFIG,
        ALERT_WEBHOOK_URL: SAMPLE_ALERT_URL
      }
    ),
    sql_li = await sqlBundleRead(CERT_ROOT + '/sql', SQL_FILE_LI),
    [, byte_len, data_b64] = await workerBundleBuild(
      CERT_ROOT + '/package/worker/src/index.js'
    ),
    req_li = deployReqLiBuild(
      opt_li[2],
      opt_li[3],
      opt_li[4],
      byte_len,
      data_b64,
      opt_li[8],
      opt_li[9],
      BUNDLE_NAME_LI
    ),
    summary = summaryFormat(sql_li, req_li, opt_li[0], opt_li[1])

  expect(opt_li[0]).toBe(true)
  expect(opt_li[2]).toBe(9)
  expect(opt_li[3]).toBe('cert_db')
  expect(summary).toContain('mode: dry-run')
  expect(summary).toContain('00_schema.sql')
  expect(summary).toContain('50_cron.sql')
  expect(summary).toContain('bundle: cert/scan')
  expect(summary).toContain('bundle: cert/push')
  expect(summary).toContain('bundle: cert/alert')
  expect(summary).toContain('chunk_bytes=' + byte_len)
  expect(summary).toContain('env_keys=[CERT_CONFIG,ALERT_WEBHOOK_URL]')
  for (const secret of [
    'secret-ak',
    'secret-sk',
    'cdn-ak',
    'cdn-sk',
    'SECRET-ACME-PEM',
    'top-secret-hook',
    'bearer-secret-xyz',
    'pg-secret-pass',
    data_b64
  ])
    expect(summary).not.toContain(secret)
})

test('deployApply runs SQL before posting 3 worker bundles with Bearer token', async () => {
  const step_li = [],
    sql_li = await sqlBundleRead(CERT_ROOT + '/sql', SQL_FILE_LI),
    [, byte_len, data_b64] = await workerBundleBuild(
      CERT_ROOT + '/package/worker/src/index.js'
    ),
    req_li = deployReqLiBuild(
      1,
      'anydb',
      'OPS',
      byte_len,
      data_b64,
      SAMPLE_CONFIG,
      SAMPLE_ALERT_URL,
      BUNDLE_NAME_LI
    )

  await deployApply(
    sql_li,
    req_li,
    false,
    'postgres://127.0.0.1:5432/anydb',
    'http://127.0.0.1:9187',
    'tok-123',
    async (dsn, items) => {
      step_li.push(['sql', dsn, items.map(([name]) => name)])
    },
    async (url, token, req) => {
      step_li.push(['deploy', url, token, req.manifest.name])
      return { ok: true }
    }
  )

  expect(step_li).toEqual([
    ['sql', 'postgres://127.0.0.1:5432/anydb', SQL_FILE_LI],
    ['deploy', 'http://127.0.0.1:9187', 'tok-123', 'cert/scan'],
    ['deploy', 'http://127.0.0.1:9187', 'tok-123', 'cert/push'],
    ['deploy', 'http://127.0.0.1:9187', 'tok-123', 'cert/alert']
  ])
})

test('rollback sql unschedules cron and drops only wakeup triggers', async () => {
  expect(SQL_FILE_LI).not.toContain('99_rollback.sql')
  const sql_li = await sqlBundleRead(SQL_DIR, SQL_ROLLBACK_FILE_LI),
    text = sql_li[0][1]
  expect(sql_li.map(([name]) => name)).toEqual(['99_rollback.sql'])
  expect(text).toContain('cron.unschedule')
  expect(text).toContain("'cert-scan'")
  for (const name of ['trg_cert_scan_wake', 'trg_push_wake', 'trg_alert_wake'])
    expect(text).toContain('DROP TRIGGER IF EXISTS ' + name)
  expect(text).not.toMatch(/DROP TABLE|TRUNCATE|DROP SCHEMA|DROP FUNCTION/i)
  expect(text).not.toMatch(/cron\.schedule\(/)
})

test('cliOptParse selects rollback subcommand without requiring secrets', async () => {
  const opt_li = cliOptParse(
    ['rollback', '--pg-dsn=postgres://127.0.0.1:5432/anydb'],
    {}
  )
  expect(opt_li[0]).toBe(false)
  expect(opt_li[7]).toBe('postgres://127.0.0.1:5432/anydb')
  expect(opt_li[11]).toBe(true)
  expect(cliOptParse(['deploy'], {})[11]).toBe(false)
  expect(cliOptParse([], {})[11]).toBe(false)
  const summary = await rollbackRun(SQL_DIR, true, '')
  expect(summary).toContain('action: rollback')
})

test('rollbackRun executes rollback SQL only when live and requires pg_dsn', async () => {
  const call_li = [],
    sql_exec = async (dsn, item_li) => {
      call_li.push([dsn, item_li.map(([name]) => name)])
    },
    dry = await rollbackRun(SQL_DIR, true, '', sql_exec)
  expect(dry).toContain('mode: dry-run')
  expect(dry).toContain('action: rollback')
  expect(dry).toContain('99_rollback.sql')
  expect(call_li).toEqual([])
  const live = await rollbackRun(
    SQL_DIR,
    false,
    'postgres://127.0.0.1:5432/anydb',
    sql_exec
  )
  expect(live).toContain('mode: live')
  expect(call_li).toEqual([
    ['postgres://127.0.0.1:5432/anydb', ['99_rollback.sql']]
  ])
  await expect(
    rollbackApply(await sqlBundleRead(SQL_DIR, SQL_ROLLBACK_FILE_LI), '', sql_exec)
  ).rejects.toThrow('Missing pg_dsn')
})

test('rollback sql is idempotent and keeps tables, certs and task history', async () => {
  const db = new PGlite()
  try {
    await schemaExec(db, true)
    expect(await triggerQuery(db)).toEqual([
      'trg_alert_wake',
      'trg_cert_scan_wake',
      'trg_push_wake'
    ])
    await db.exec(
      "INSERT INTO cron.job(jobid,jobname) VALUES (1,'cert-scan'),(2,'other-job');\n" +
        "SELECT cert.account_get('huawei','dns','owner');\n" +
        "INSERT INTO cert.domain(renew_ts,domain,account_id) VALUES (0,'example.org',1);\n" +
        "INSERT INTO cert.cert(domain_id,crt,key,expire_ts,update_ts) VALUES (1,'CERT-PEM','KEY-PEM',2000,1000);\n" +
        'INSERT INTO cert.cert_job(domain_id,expire_ts,next_ts,state) VALUES (1,2000,1000,0);\n' +
        "INSERT INTO cert.push_target(domain_id,kind,endpoint) VALUES (1,1,'tls://push.example:443');\n" +
        "INSERT INTO ops.err_log(module,biz_key,occurred_ts) VALUES ('cert.push','1',1000);\n"
    )
    const rollback_sql = await read(SQL_DIR + '/99_rollback.sql')
    await db.exec(rollback_sql)
    await db.exec(rollback_sql)
    expect(await triggerQuery(db)).toEqual([])
    expect(
      (await db.query('SELECT jobname FROM cron.job ORDER BY jobid')).rows
    ).toEqual([{ jobname: 'other-job' }])
    expect(
      (await db.query('SELECT crt FROM cert.cert')).rows
    ).toEqual([{ crt: 'CERT-PEM' }])
    expect(
      (await db.query('SELECT domain FROM cert.domain')).rows
    ).toEqual([{ domain: 'example.org' }])
    expect(
      (await db.query('SELECT count(*)::int AS n FROM cert.cert_job')).rows
    ).toEqual([{ n: 1 }])
    expect(
      (await db.query('SELECT count(*)::int AS n FROM ops.err_log')).rows
    ).toEqual([{ n: 1 }])
    // Enqueue triggers stay so a later deploy keeps queue rows consistent.
    expect(
      (
        await db.query(
          "SELECT count(*)::int AS n FROM pg_trigger WHERE NOT tgisinternal AND tgname='trg_cert_cdn_enqueue'"
        )
      ).rows
    ).toEqual([{ n: 1 }])
  } finally {
    await db.close()
  }
}, 30000)

test('rollback sql succeeds when pg_cron is absent', async () => {
  const db = new PGlite()
  try {
    await schemaExec(db, false)
    const rollback_sql = await read(SQL_DIR + '/99_rollback.sql')
    await db.exec(rollback_sql)
    await db.exec(rollback_sql)
    expect(await triggerQuery(db)).toEqual([])
  } finally {
    await db.close()
  }
}, 30000)

test('deployReqLiBuild keeps Worker env limited to config and alert without cert push HTTP settings', async () => {
  const opt_li = cliOptParse(['--tenant-id', '11'], {
      ANYDB_ADMIN_URL: 'http://127.0.0.1:9187',
      ANYDB_API_TOKEN: 'deploy-admin-secret-placeholder'
    }),
    [, byte_len, data_b64] = await workerBundleBuild(
      CERT_ROOT + '/package/worker/src/index.js'
    ),
    req_li = deployReqLiBuild(
      opt_li[2],
      opt_li[3],
      opt_li[4],
      byte_len,
      data_b64,
      SAMPLE_CONFIG,
      SAMPLE_ALERT_URL,
      BUNDLE_NAME_LI
    ),
    sql_li = await sqlBundleRead(SQL_DIR, SQL_FILE_LI),
    summary = summaryFormat(sql_li, req_li, true, false)

  expect(opt_li[5]).toBe('http://127.0.0.1:9187')
  expect(opt_li[6]).toBe('deploy-admin-secret-placeholder')
  expect(req_li[1].manifest.env_var_li).toEqual([
    { key: 'CERT_CONFIG', value: SAMPLE_CONFIG },
    { key: 'ALERT_WEBHOOK_URL', value: SAMPLE_ALERT_URL }
  ])
  expect(summary).toContain('env_keys=[CERT_CONFIG,ALERT_WEBHOOK_URL]')
  expect(summary).not.toContain('ANYDB_ADMIN_URL')
  expect(summary).not.toContain('ANYDB_TENANT_ID')
  expect(summary).not.toContain('ANYDB_API_TOKEN')
  expect(summary).not.toContain('deploy-admin-secret-placeholder')
})
