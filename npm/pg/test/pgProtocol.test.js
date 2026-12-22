import { describe, expect, test } from 'bun:test'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { execFileSync } from 'node:child_process'

import {
  dataRowDecode,
  describeEncode,
  errorFieldDecode,
  errorFieldMap,
  frameExtract,
  rowDescriptionDecode,
  startupEncode,
  syncEncode,
  bindEncode,
  parseEncode,
  executeEncode
} from '../pgWire.js'
import {
  md5PasswordCreate,
  scramFirstCreate,
  scramContinue,
  scramNonceCreate,
  scramVerify
} from '../pgAuth.js'
import {
  valDecode,
  paramEncode,
  OID_BYTEA,
  OID_INT4,
  OID_INT8,
  OID_FLOAT8,
  OID_TEXT,
  FMT_BINARY,
  FMT_TEXT
} from '../pgType.js'
import {
  base64Dec,
  base64Enc,
  byteConcat,
  cstringEnc,
  hexEnc,
  utf8Dec,
  utf8Enc
} from '../pgUtil.js'
import {
  pgConnOpen,
  PG_OPT_HOST,
  PG_OPT_PORT,
  PG_OPT_USER,
  PG_OPT_PASSWORD,
  PG_OPT_DATABASE,
  PG_OPT_SSL,
  PG_OPT_CA,
  SSL_REQUIRE,
  CONN_EXTENDED,
  CONN_SIMPLE,
  CONN_BATCH,
  CONN_CLOSE
} from '../pgConn.js'
import { sockNodeConnect } from '../sockNode.js'
import {
  FS_AUTH_SCRAM,
  FS_AUTH_MD5,
  FS_AUTH_CLEARTEXT,
  FS_AUTH_OK,
  FS_AUTH_GSS,
  FS_SSL_REQUIRED,
  FS_SEND_SPLIT,
  FS_FAIL_SQL,
  fakePgServerStart
} from './fakePgServer.js'

const localConnOpen = (server, ssl_mode = 0) =>
  pgConnOpen(sockNodeConnect, [
    [PG_OPT_HOST, '127.0.0.1'],
    [PG_OPT_PORT, server.port],
    [PG_OPT_USER, 'postgres'],
    [PG_OPT_PASSWORD, 'secret'],
    [PG_OPT_DATABASE, 'app'],
    [PG_OPT_SSL, ssl_mode]
  ])

// One-day self-signed certificate for CN=localhost: the key, the certificate
// and a cleanup callback for the temporary directory.
const selfSignedCertCreate = () => {
  const dir = mkdtempSync(join(tmpdir(), 'anydb-pg-tls-'))
  execFileSync(
    'openssl',
    [
      'req',
      '-x509',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-keyout',
      join(dir, 'key.pem'),
      '-out',
      join(dir, 'cert.pem'),
      '-days',
      '1',
      '-subj',
      '/CN=localhost'
    ],
    { stdio: 'ignore' }
  )
  return [
    readFileSync(join(dir, 'key.pem'), 'utf8'),
    readFileSync(join(dir, 'cert.pem'), 'utf8'),
    () => rmSync(dir, { recursive: true, force: true })
  ]
}

const tlsConnOpen = (server, host, ca = undefined) =>
  pgConnOpen(sockNodeConnect, [
    [PG_OPT_HOST, host],
    [PG_OPT_PORT, server.port],
    [PG_OPT_USER, 'postgres'],
    [PG_OPT_PASSWORD, 'secret'],
    [PG_OPT_SSL, SSL_REQUIRE],
    ...(ca === undefined ? [] : [[PG_OPT_CA, ca]])
  ])

test('number parameters bind as int4, then int8 up to the safe range, then float8', () => {
  const bind = (val) => {
      const [oid, fmt, bytes] = paramEncode(val)
      return [oid, fmt, bytes === null ? null : utf8Dec.decode(bytes)]
    },
    edge_li = [
      [0, OID_INT4, '0'],
      [2147483647, OID_INT4, '2147483647'],
      [-2147483648, OID_INT4, '-2147483648'],
      [2147483648, OID_INT8, '2147483648'],
      [-2147483649, OID_INT8, '-2147483649'],
      [9007199254740991, OID_INT8, '9007199254740991'],
      [-9007199254740991, OID_INT8, '-9007199254740991'],
      [9007199254740992, OID_FLOAT8, '9007199254740992'],
      [1.5, OID_FLOAT8, '1.5'],
      [1e21, OID_FLOAT8, '1e+21']
    ]
  edge_li.forEach(([val, oid, text]) =>
    expect(bind(val)).toEqual([oid, FMT_TEXT, text])
  )
})

test('integers past int4 travel as int8 parameter OIDs on the wire', async () => {
  const server = await fakePgServerStart([FS_AUTH_SCRAM])
  try {
    const conn = await localConnOpen(server)
    await conn[CONN_EXTENDED]('SELECT $1, $2, $3', [1, 2147483648, 2.5])
    const parse_entry = server.log_li
        .filter((item) => item[0] === 'parse')
        .pop(),
      bind_entry = server.log_li.filter((item) => item[0] === 'bind').pop()
    expect(parse_entry[2]).toEqual([OID_INT4, OID_INT8, OID_FLOAT8])
    expect(bind_entry[2]).toEqual(
      ['1', '2147483648', '2.5'].map((text) => hexEnc(utf8Enc.encode(text)))
    )
    await conn[CONN_CLOSE]()
  } finally {
    await server.close()
  }
})

test('a rejected authentication method fails the handshake and closes the socket', async () => {
  const server = await fakePgServerStart([FS_AUTH_GSS])
  try {
    await expect(localConnOpen(server)).rejects.toThrow(
      'unsupported authentication method'
    )
    expect(await server.connClosedWait()).toBe(true)
  } finally {
    await server.close()
  }
})

test('a refused TLS requirement fails the handshake and closes the socket', async () => {
  const server = await fakePgServerStart([FS_AUTH_OK])
  try {
    await expect(localConnOpen(server, SSL_REQUIRE)).rejects.toThrow(
      'postgres server refused TLS'
    )
    expect(await server.connClosedWait()).toBe(true)
  } finally {
    await server.close()
  }
})

test('MD5, base64, SCRAM helpers and type codecs match PostgreSQL semantics', async () => {
  expect(
    md5PasswordCreate('postgres', 'secret', new Uint8Array([9, 8, 7, 6]))
  ).toBe(
    'md5' +
      (await import('../pgUtil.js')).md5Hex(
        byteConcat([
          utf8Enc.encode(
            (await import('../pgUtil.js')).md5Hex('secretpostgres')
          ),
          new Uint8Array([9, 8, 7, 6])
        ])
      )
  )
  expect(base64Enc(utf8Enc.encode('n,,'))).toBe('biws')
  expect(base64Dec('biws').length).toBe(3)
  expect(valDecode(OID_INT4, FMT_TEXT, utf8Enc.encode('42'))).toBe(42)
  expect(
    valDecode(OID_BYTEA, FMT_BINARY, new Uint8Array([0, 255, 16]))
  ).toEqual(new Uint8Array([0, 255, 16]))
  expect(valDecode(OID_BYTEA, FMT_TEXT, utf8Enc.encode('\\x00ff10'))).toEqual(
    new Uint8Array([0, 255, 16])
  )
  expect(paramEncode(new Uint8Array([1, 2]))).toEqual([
    17,
    FMT_BINARY,
    new Uint8Array([1, 2])
  ])
  expect(paramEncode(null)).toEqual([0, FMT_TEXT, null])
  expect(parseEncode('', 'select $1', [OID_TEXT])[0]).toBe(80)
  expect(bindEncode('', '', [1], [new Uint8Array([1, 2])], [0])[0]).toBe(66)
  expect(describeEncode(80, '')[0]).toBe(68)
  expect(executeEncode('', 0)[0]).toBe(69)
  expect(syncEncode()[0]).toBe(83)
})

test('frame extraction handles fragmented and coalesced backend frames', () => {
  const msg1 = byteConcat([
      new Uint8Array([68]),
      new Uint8Array([0, 0, 0, 10]),
      new Uint8Array([0, 1, 0, 0, 0, 0])
    ]),
    msg2 = byteConcat([
      new Uint8Array([90]),
      new Uint8Array([0, 0, 0, 5]),
      new Uint8Array([73])
    ]),
    all = byteConcat([msg1, msg2])
  let carry = new Uint8Array(0),
    out = []
  for (let i = 0; i < all.length; ++i) {
    const [part, rest] = frameExtract(carry, all.subarray(i, i + 1))
    carry = rest
    out.push(...part)
  }
  expect(out.length).toBe(2)
  expect(dataRowDecode(out[0][1]).length).toBe(1)
  expect(
    rowDescriptionDecode(
      byteConcat([
        new Uint8Array([0, 1]),
        cstringEnc('x'),
        new Uint8Array([0, 0, 0, 0, 0, 0, 0, 0, 23, 0, 0, 0, 0, 0, 0, 0, 0, 0])
      ])
    )[0][0]
  ).toBe('x')
  const [a, b] = frameExtract(new Uint8Array(0), all)
  expect(a.length).toBe(2)
  expect(b.length).toBe(0)
})

test('SCRAM-SHA-256 client and server-side math agree', async () => {
  const nonce = scramNonceCreate(),
    [bare, full] = scramFirstCreate(nonce),
    salt = new Uint8Array([1, 2, 3, 4]),
    server_first = 'r=' + nonce + 'server,s=' + base64Enc(salt) + ',i=4096'
  expect(full.startsWith('n,,n=*,r=')).toBe(true)
  const [client_final, sig] = await scramContinue(
    'secret',
    bare,
    server_first,
    'n,,',
    nonce
  )
  expect(client_final.includes('c=biws')).toBe(true)
  expect(sig.length > 0).toBe(true)
  scramVerify('v=' + sig, sig)
  expect(() => scramVerify('v=bad', sig)).toThrow()
})

test('connection performs SCRAM auth, binary bytea query, batch rollback, and close', async () => {
  const server = await fakePgServerStart([FS_AUTH_SCRAM, FS_SEND_SPLIT])
  const conn = await pgConnOpen(sockNodeConnect, [
    [PG_OPT_HOST, '127.0.0.1'],
    [PG_OPT_PORT, server.port],
    [PG_OPT_USER, 'postgres'],
    [PG_OPT_PASSWORD, 'secret'],
    [PG_OPT_DATABASE, 'app'],
    [PG_OPT_SSL, 0]
  ])
  const res = await conn[CONN_EXTENDED](
    'SELECT $1::text AS echo, $2::bytea AS bin',
    ['hello', new Uint8Array([0, 1, 255])]
  )
  expect(res[1].length).toBe(1)
  expect(res[1][0][0]).toBe('echo')
  expect(res[1][0][1]).toEqual(new Uint8Array([0, 1, 255]))
  expect(res[2]).toContain('SELECT')
  const bind_entry = server.log_li.filter((item) => item[0] === 'bind').pop()
  expect(bind_entry[1]).toEqual([0, 1])
  expect(bind_entry[2][1]).toBe('0001ff')
  await expect(
    conn[CONN_BATCH]([
      ['INSERT INTO t VALUES ($1)', [1]],
      ['UPDATE t SET v = 2 FAIL', []]
    ])
  ).rejects.toThrow('duplicate key value')
  expect(
    server.log_li.filter((item) => item[0] === 'query').map((item) => item[1])
  ).toEqual(['STARTUP', 'BEGIN', 'ROLLBACK'].filter((x) => x !== 'STARTUP'))
  const simple = await conn[CONN_SIMPLE]('SELECT 1')
  expect(simple.length).toBe(1)
  await conn[CONN_CLOSE]()
  await server.close()
})

test('MD5 and cleartext auth paths are accepted', async () => {
  for (const flag of [FS_AUTH_MD5, FS_AUTH_CLEARTEXT]) {
    const server = await fakePgServerStart([flag])
    const conn = await pgConnOpen(sockNodeConnect, [
      [PG_OPT_HOST, '127.0.0.1'],
      [PG_OPT_PORT, server.port],
      [PG_OPT_USER, 'postgres'],
      [PG_OPT_PASSWORD, 'secret'],
      [PG_OPT_SSL, 0]
    ])
    expect(typeof conn[CONN_EXTENDED]).toBe('function')
    await conn[CONN_CLOSE]()
    await server.close()
    if (flag === FS_AUTH_MD5)
      expect(server.log_li.some((item) => item[0] === 'md5')).toBe(true)
    else expect(server.log_li.some((item) => item[0] === 'clear')).toBe(true)
  }
})

test('STARTTLS upgrades the socket before StartupMessage', async () => {
  const [key, cert, cleanup] = selfSignedCertCreate()
  try {
    const server = await fakePgServerStart([
      FS_SSL_REQUIRED,
      ['key', key],
      ['cert', cert]
    ])
    const conn = await tlsConnOpen(server, 'localhost', cert)
    expect(server.log_li[0][0]).toBe('startup')
    await conn[CONN_CLOSE]()
    await server.close()
  } finally {
    cleanup()
  }
})

test('a failed STARTTLS upgrade fails the handshake promptly', async () => {
  const [key, cert, cleanup] = selfSignedCertCreate()
  try {
    const server = await fakePgServerStart([
      FS_SSL_REQUIRED,
      ['key', key],
      ['cert', cert]
    ])
    // The certificate only covers localhost, so trusting it while dialling the
    // loopback address fails name verification after the server said yes.
    await expect(tlsConnOpen(server, '127.0.0.1', cert)).rejects.toThrow(
      'socket connect failed'
    )
    expect(await server.connClosedWait()).toBe(true)
    await server.close()
  } finally {
    cleanup()
  }
})
