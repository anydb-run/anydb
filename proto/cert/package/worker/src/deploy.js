import { Buffer } from 'node:buffer'
import { readFile } from 'node:fs/promises'
import { configLoad } from './config.js'

export const SQL_FILE_LI = [
    '00_schema.sql',
    '10_common.sql',
    '20_cert.sql',
    '30_cdn.sql',
    '35_saas.sql',
    '36_push.sql',
    '40_trigger.sql',
    '50_cron.sql'
  ],
  SQL_ROLLBACK_FILE_LI = ['99_rollback.sql'],
  BUNDLE_NAME_LI = ['cert/scan', 'cert/push', 'cert/alert']

const FLAG_VALUE_MAP = {
    '--tenant-id': 2,
    '--db-name': 3,
    '--ops-binding': 4,
    '--admin-url': 5,
    '--api-token': 6,
    '--pg-dsn': 7
  },
  readFlagValue = (argv, idx, flag) => {
    const raw = argv[idx],
      eq = raw.indexOf('=')
    if (eq >= 0) return [raw.slice(eq + 1), idx]
    const next = argv[idx + 1]
    if (next === undefined || next.startsWith('-'))
      throw Error('Missing value for ' + flag)
    return [next, idx + 1]
  },
  positiveIntParse = (raw, label) => {
    const num = Number(raw)
    if (!Number.isSafeInteger(num) || num < 1)
      throw Error('Invalid ' + label + ': ' + String(raw))
    return num
  },
  defaultPsqlExec = async (pg_dsn, sql_li) => {
    const combined = sql_li.map(([, sql]) => sql).join('\n'),
      proc = Bun.spawn(
        ['psql', pg_dsn, '-X', '-q', '-w', '-v', 'ON_ERROR_STOP=1'],
        {
          stdin: 'pipe',
          stdout: 'pipe',
          stderr: 'pipe'
        }
      )
    proc.stdin.write(combined)
    await proc.stdin.end()
    const [code, stderr] = await Promise.all([
      proc.exited,
      new Response(proc.stderr).text()
    ])
    if (code !== 0)
      throw Error('psql failed with exit ' + code + ': ' + stderr.trim())
  },
  defaultDeployPost = async (admin_url, admin_token, req) => {
    const endpoint = admin_url.replace(/\/+$/, '') + '/api/v1/worker/deploy',
      res = await fetch(endpoint, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: 'Bearer ' + admin_token
        },
        body: JSON.stringify(req)
      })
    if (!res.ok) {
      const text = await res.text()
      throw Error(
        'Deploy failed for ' +
          req.manifest.name +
          ' (' +
          res.status +
          '): ' +
          text.slice(0, 200)
      )
    }
    return res.json()
  },
  sqlListFormat = (sql_li) =>
    sql_li
      .map(
        ([name, text]) =>
          name + '(' + new TextEncoder().encode(text).byteLength + 'B)'
      )
      .join(', '),
  rollbackSummaryFormat = (sql_li, dry_run) =>
    [
      'mode: ' + (dry_run ? 'dry-run' : 'live'),
      'action: rollback',
      'sql_li: ' + sqlListFormat(sql_li)
    ].join('\n')

export const cliOptParse = (argv = [], env = {}) => {
    const out = [
      false,
      false,
      String(env.ANYDB_TENANT_ID ?? '1'),
      String(env.ANYDB_DB_NAME ?? 'anydb'),
      String(env.ANYDB_OPS_BINDING ?? 'OPS'),
      String(env.ANYDB_ADMIN_URL ?? ''),
      String(env.ANYDB_API_TOKEN ?? ''),
      String(env.ANYDB_PG_DSN ?? env.PG_DSN ?? ''),
      String(env.CERT_CONFIG ?? ''),
      String(env.ALERT_WEBHOOK_URL ?? ''),
      false,
      false
    ]
    for (let idx = 0; idx < argv.length; ++idx) {
      const arg = argv[idx]
      if (arg === '--dry-run') out[0] = true
      else if (arg === '--skip-sql') out[1] = true
      else if (arg === '-h' || arg === '--help') out[10] = true
      else if (arg === 'rollback' || arg === '--rollback') out[11] = true
      else if (arg === 'deploy') out[11] = false
      else {
        const eq = arg.indexOf('='),
          flag = eq >= 0 ? arg.slice(0, eq) : arg,
          slot = FLAG_VALUE_MAP[flag]
        if (slot === undefined) throw Error('Unknown flag: ' + arg)
        const [val, next_idx] = readFlagValue(argv, idx, flag)
        out[slot] = val
        idx = next_idx
      }
    }
    out[2] = positiveIntParse(out[2], 'tenant_id')
    out[3] = out[3].trim()
    out[4] = out[4].trim()
    out[5] = out[5].trim()
    if (!out[3]) throw Error('Missing db_name')
    if (!out[4]) throw Error('Missing ops_binding')
    return out
  },
  sqlBundleRead = async (sql_dir, file_li = SQL_FILE_LI) => {
    const out = []
    for (const name of file_li) {
      const text = await readFile(sql_dir + '/' + name, 'utf8')
      if (!text.trim()) throw Error('Empty SQL file: ' + name)
      out.push([name, text])
    }
    return out
  },
  workerBundleBuild = async (entry_path) => {
    const built = await Bun.build({
      entrypoints: [entry_path],
      external: ['cloudflare:sockets'],
      target: 'browser',
      format: 'esm'
    })
    if (!built.success || !built.outputs.length) {
      const msg = built.logs.map((log) => log.message).join('; ')
      throw Error('Bun.build failed: ' + (msg || 'no output'))
    }
    const code = await built.outputs[0].text(),
      bytes = new TextEncoder().encode(code)
    return [code, bytes.byteLength, Buffer.from(bytes).toString('base64')]
  },
  deployReqLiBuild = (
    tenant_id,
    db_name,
    ops_binding,
    code_byte_len,
    data_b64,
    cert_config,
    alert_url,
    name_li = BUNDLE_NAME_LI
  ) => {
    const env_var_li = []
    if (cert_config) {
      // Validate structure early before uploading secrets to AnyDB.
      configLoad({ CERT_CONFIG: cert_config })
      env_var_li.push({ key: 'CERT_CONFIG', value: cert_config })
    }
    if (alert_url)
      env_var_li.push({ key: 'ALERT_WEBHOOK_URL', value: alert_url })
    return name_li.map((name) => ({
      manifest: {
        tenant_id,
        name,
        entry: 'index.js',
        chunk_li: [
          {
            path: 'index.js',
            kind: 'esm',
            size: code_byte_len,
            crc32c: 0,
            encoding: 'identity'
          }
        ],
        binding_li: [
          {
            binding: ops_binding,
            db_name,
            read_only: false
          }
        ],
        bucket_li: [],
        cron_li: [],
        env_var_li
      },
      chunk_li: [
        {
          path: 'index.js',
          data_b64
        }
      ]
    }))
  },
  summaryFormat = (sql_li, req_li, dry_run, skip_sql) => {
    const line_li = [
      'mode: ' + (dry_run ? 'dry-run' : 'live'),
      'sql_skip: ' + String(skip_sql),
      'sql_li: ' + sqlListFormat(sql_li)
    ]
    for (const req of req_li) {
      const { manifest } = req,
        chunk_bytes = manifest.chunk_li.reduce((sum, item) => sum + item.size, 0),
        env_key_li = manifest.env_var_li.map(({ key }) => key)
      line_li.push(
        'bundle: ' +
          manifest.name +
          ' tenant=' +
          manifest.tenant_id +
          ' chunk_bytes=' +
          chunk_bytes +
          ' cron_li=' +
          manifest.cron_li.length +
          ' env_keys=[' +
          env_key_li.join(',') +
          ']'
      )
    }
    return line_li.join('\n')
  },
  deployApply = async (
    sql_li,
    req_li,
    skip_sql,
    pg_dsn,
    admin_url,
    admin_token,
    sql_exec = defaultPsqlExec,
    deploy_post = defaultDeployPost
  ) => {
    if (!admin_url) throw Error('Missing admin_url')
    if (!admin_token) throw Error('Missing admin_token')
    if (!skip_sql) {
      if (!pg_dsn) throw Error('Missing pg_dsn')
      await sql_exec(pg_dsn, sql_li)
    }
    const result_li = []
    for (const req of req_li)
      result_li.push(await deploy_post(admin_url, admin_token, req))
    return result_li
  },
  // Rollback only touches schedule and wakeup triggers, so it never needs the
  // worker bundles or their secret environment.
  rollbackApply = async (sql_li, pg_dsn, sql_exec = defaultPsqlExec) => {
    if (!pg_dsn) throw Error('Missing pg_dsn')
    await sql_exec(pg_dsn, sql_li)
  },
  rollbackRun = async (
    sql_dir,
    dry_run,
    pg_dsn,
    sql_exec = defaultPsqlExec
  ) => {
    const sql_li = await sqlBundleRead(sql_dir, SQL_ROLLBACK_FILE_LI)
    if (!dry_run) await rollbackApply(sql_li, pg_dsn, sql_exec)
    return rollbackSummaryFormat(sql_li, dry_run)
  }
