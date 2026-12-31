// Disposable single-container smoke test verifying HTTP health, S3 auth, SQL, and persistence.

import { strict as assert } from 'node:assert'
import { mkdtempSync, readdirSync, rmSync } from 'node:fs'
import { createConnection } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import {
  BUILD_DIR,
  CMD_CODE,
  CMD_ERR,
  CMD_OUT,
  cmdCapture,
  cmdRun,
  dockerCmd,
  httpWait
} from './cmd.js'

const hostEndpoint = (ctx, container, containerPort) => {
  const res = cmdCapture(
    [...dockerCmd(ctx), 'port', container, containerPort + '/tcp'],
    BUILD_DIR
  )
  assert.equal(res[CMD_CODE], 0, res[CMD_ERR])
  const line = res[CMD_OUT].split(/\r?\n/)
    .map((s) => s.trim())
    .find((s) => s.startsWith('127.0.0.1:'))
  assert.ok(
    line,
    'Expected IPv4 loopback port mapping for ' +
      containerPort +
      ', got: ' +
      res[CMD_OUT]
  )
  return line
}

const checkValkey = async (addr) => {
  const idx = addr.lastIndexOf(':')
  const host = addr.slice(0, idx)
  const port = Number(addr.slice(idx + 1))
  const reply = await new Promise((resolve, reject) => {
    const sock = createConnection({ host, port })
    let buf = ''
    const timer = setTimeout(() => {
      sock.destroy(new Error('Valkey PING timeout on ' + addr))
    }, 5000)
    const done = (err, val) => {
      clearTimeout(timer)
      sock.destroy()
      if (err) reject(err)
      else resolve(val)
    }
    sock.on('error', (err) => done(err))
    sock.on('connect', () => {
      sock.write('*1\r\n$4\r\nPING\r\n')
    })
    sock.on('data', (chunk) => {
      buf += chunk.toString('utf8')
      if (buf.includes('\r\n')) done(null, buf.trim())
    })
  })
  assert.match(
    reply,
    /^(\+PONG|-NOAUTH)/,
    'Expected Valkey RESP +PONG or -NOAUTH reply, got: ' + reply
  )
}

const checkEndpoints = async (ctx, container) => {
  const adminAddr = hostEndpoint(ctx, container, '9187')
  const s3Addr = hostEndpoint(ctx, container, '9000')
  const valkeyAddr = hostEndpoint(ctx, container, '6379')
  await httpWait(
    'http://' + adminAddr + '/healthz',
    120,
    container + ' /healthz'
  )
  const s3 = await fetch('http://' + s3Addr + '/', {
    signal: AbortSignal.timeout(5000)
  })
  assert.equal(
    s3.status,
    403,
    'Expected S3 anonymous GET / to return 403, got ' + s3.status
  )
  const body = await s3.text()
  assert.match(body, /<Code>AccessDenied<\/Code>/)
  await checkValkey(valkeyAddr)
}

const anyQuery = (ctx, container, password, sql) => {
  const res = cmdCapture(
    [
      ...dockerCmd(ctx),
      'exec',
      '-e',
      'PGPASSWORD',
      container,
      '/usr/local/bin/anydb',
      '--host',
      '127.0.0.1',
      '--port',
      '5432',
      '--no-tls',
      '--user',
      'anydb',
      '--database',
      'anydb',
      '--format',
      'csv',
      'shell',
      '-c',
      sql
    ],
    BUILD_DIR,
    { ...process.env, PGPASSWORD: password }
  )
  assert.equal(res[CMD_CODE], 0, res[CMD_ERR] || res[CMD_OUT])
  return res[CMD_OUT].trim()
}

export const smokeAnydb = async (image, { ctx = '' } = {}) => {
  const dir = mkdtempSync(join(tmpdir(), 'anydb-smoke-'))
  const name = 'anydb-smoke-' + crypto.randomUUID().slice(0, 8)
  const password = crypto.randomUUID()
  const objectDir = join(dir, 'obj-core-0', 'segments')
  const uid = process.getuid() + ':' + process.getgid()

  try {
    await cmdRun(
      [
        ...dockerCmd(ctx),
        'run',
        '-d',
        '--name',
        name,
        '--user',
        uid,
        '-e',
        'ANYDB_POSTGRESQL_PASSWORD=' + password,
        '-p',
        '127.0.0.1:0:5432',
        '-p',
        '127.0.0.1:0:6379',
        '-p',
        '127.0.0.1:0:9000',
        '-p',
        '127.0.0.1:0:9187',
        '-v',
        dir + ':/var/lib/anydb',
        image
      ],
      BUILD_DIR,
      'smoke start ' + name
    )

    await checkEndpoints(ctx, name)
    anyQuery(ctx, name, password, 'CREATE TABLE check_obj (id int PRIMARY KEY)')
    anyQuery(ctx, name, password, 'INSERT INTO check_obj VALUES (42)')
    assert.ok(
      readdirSync(objectDir).length > 0,
      'Expected object storage segments in ' + objectDir
    )

    await cmdRun(
      [...dockerCmd(ctx), 'stop', '-t', '15', name],
      BUILD_DIR,
      'smoke stop ' + name
    )
    await cmdRun(
      [...dockerCmd(ctx), 'start', name],
      BUILD_DIR,
      'smoke restart ' + name
    )

    await checkEndpoints(ctx, name)
    const out = anyQuery(ctx, name, password, 'SELECT id FROM check_obj')
    const last = out.split(/\r?\n/).filter(Boolean).at(-1)
    assert.equal(last, '42', 'Expected persisted row 42, got: ' + out)
    console.log('Smoke test passed for ' + image)
  } finally {
    cmdCapture([...dockerCmd(ctx), 'rm', '-f', name], BUILD_DIR)
    rmSync(dir, { recursive: true, force: true })
  }
}
