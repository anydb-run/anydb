// Local PostgreSQL v3 replay server used by protocol and client tests.

import { createServer } from 'node:net'
import { TLSSocket, createSecureContext } from 'node:tls'
import { randomBytes } from 'node:crypto'

import {
  AUTH_MD5,
  AUTH_OK,
  AUTH_SASL,
  AUTH_SASL_CONTINUE,
  AUTH_SASL_FINAL,
  AUTH_CLEARTEXT,
  MSG_BIND,
  MSG_DESCRIBE,
  MSG_EXECUTE,
  MSG_PARSE,
  MSG_PASSWORD,
  MSG_QUERY,
  MSG_SYNC,
  MSG_TERMINATE,
  frameBuild,
  frameExtract,
  errorFieldDecode
} from '../pgWire.js'
import { hmacSha256, pbkdf2Sha256, sha256Bytes } from '../pgAuth.js'
import {
  base64Dec,
  base64Enc,
  byteConcat,
  cstringDec,
  cstringEnc,
  hexEnc,
  int16Dec,
  int16Enc,
  int32Dec,
  int32Enc,
  utf8Dec,
  utf8Enc,
  xorByte
} from '../pgUtil.js'

export const FS_BACKEND = 0,
  FS_AUTH_OK = 1,
  FS_AUTH_MD5 = 2,
  FS_AUTH_CLEARTEXT = 3,
  FS_AUTH_SCRAM = 4,
  FS_SSL_REQUIRED = 5,
  FS_SEND_SPLIT = 6,
  FS_FAIL_SQL = 7,
  FS_AUTH_GSS = 8

// AuthenticationGSS: offered alone so the client must reject it while the
// server keeps its side of the connection open.
const AUTH_GSS = 7

const authMessageBuild = (code, extra) =>
  frameBuild(0x52, byteConcat([int32Enc(code), extra || new Uint8Array(0)]))

const msgSimple = (type, body) => frameBuild(type, body || new Uint8Array(0))

const errorResponseBuild = (code, message) => {
  const body = byteConcat([
    new Uint8Array([0x53]),
    cstringEnc('ERROR'),
    new Uint8Array([0x43]),
    cstringEnc(code),
    new Uint8Array([0x4d]),
    cstringEnc(message),
    new Uint8Array(1)
  ])
  return msgSimple(0x45, body)
}

const rowDescBuild = (col_li) => {
  const part_li = [int16Enc(col_li.length)]
  for (let i = 0; i < col_li.length; ++i) {
    const [name, oid] = col_li[i]
    part_li.push(
      cstringEnc(name),
      int32Enc(0),
      int16Enc(0),
      int32Enc(oid),
      int16Enc(-1),
      int32Enc(-1),
      int16Enc(0)
    )
  }
  return msgSimple(0x54, byteConcat(part_li))
}

const dataRowBuild = (val_li) => {
  const part_li = [int16Enc(val_li.length)]
  for (let i = 0; i < val_li.length; ++i) {
    const val = val_li[i]
    if (val === null) part_li.push(int32Enc(-1))
    else part_li.push(int32Enc(val.length), val)
  }
  return msgSimple(0x44, byteConcat(part_li))
}

const commandBuild = (tag) => msgSimple(0x43, cstringEnc(tag))

const readyBuild = () => msgSimple(0x5a, new Uint8Array([0x49]))

const parseStartup = (body) => {
  const out = []
  let off = 8
  while (off < body.length - 1) {
    const [key, next] = cstringDec(body, off)
    if (!key) break
    const [val, next2] = cstringDec(body, next)
    out.push([key, val])
    off = next2
  }
  return out
}

const parseBind = (body) => {
  let off = 0
  const [, off1] = cstringDec(body, off)
  const [, off2] = cstringDec(body, off1)
  off = off2
  const fmt_cnt = int16Dec(body, off)
  off += 2
  const fmt_li = []
  for (let i = 0; i < fmt_cnt; ++i) {
    fmt_li.push(int16Dec(body, off))
    off += 2
  }
  const val_cnt = int16Dec(body, off)
  off += 2
  const val_li = []
  for (let i = 0; i < val_cnt; ++i) {
    const len = int32Dec(body, off)
    off += 4
    if (len < 0) {
      val_li.push(null)
    } else {
      val_li.push(body.slice(off, off + len))
      off += len
    }
  }
  return [fmt_li, val_li]
}

const parseMessage = (body) => {
  let off = 0
  const [name, off1] = cstringDec(body, off)
  const [sql, off2] = cstringDec(body, off1)
  const oid_cnt = int16Dec(body, off2)
  off = off2 + 2
  const oid_li = []
  for (let i = 0; i < oid_cnt; ++i) {
    oid_li.push(int32Dec(body, off))
    off += 4
  }
  return [name, sql, oid_li]
}

const scramServerStart = async (client_first, password) => {
  const bare = client_first.slice(3),
    nonce = bare.slice(bare.indexOf('r=') + 2),
    salt = randomBytes(16),
    server_nonce = nonce + base64Enc(randomBytes(9)),
    iter = 4096,
    server_first = 'r=' + server_nonce + ',s=' + base64Enc(salt) + ',i=' + iter
  return [bare, server_first, salt, iter, password]
}

const scramServerFinish = async (ctx, client_final) => {
  const [bare, server_first, salt, iter, password] = ctx,
    proof_idx = client_final.lastIndexOf(',p='),
    without_proof = client_final.slice(0, proof_idx),
    proof_b64 = client_final.slice(proof_idx + 3),
    salted = await pbkdf2Sha256(password, salt, iter),
    client_key = await hmacSha256(salted, 'Client Key'),
    stored_key = await sha256Bytes(client_key),
    auth_msg = bare + ',' + server_first + ',' + without_proof,
    client_sig = await hmacSha256(stored_key, auth_msg),
    expected = base64Enc(xorByte(client_key, client_sig))
  if (proof_b64 !== expected) throw new Error('SCRAM proof mismatch')
  const server_key = await hmacSha256(salted, 'Server Key'),
    server_sig = base64Enc(await hmacSha256(server_key, auth_msg))
  return 'v=' + server_sig
}

export const fakePgServerStart = async (opt_li = [], password = 'secret') => {
  const flag = new Set(opt_li),
    log_li = [],
    conn_li = []
  let tls_opt = null
  if (flag.has(FS_SSL_REQUIRED)) {
    const key_li = opt_li.find((item) => item[0] === 'key')
    const cert_li = opt_li.find((item) => item[0] === 'cert')
    tls_opt = createSecureContext({ key: key_li[1], cert: cert_li[1] })
  }
  const server = createServer((socket) => {
    conn_li.push(socket)
    let carry = new Uint8Array(0),
      msg_li = [],
      upgraded = false,
      cur_sql = '',
      cur_oid_li = [],
      tx_log_li = []
    const send = (bytes) => {
      if (flag.has(FS_SEND_SPLIT)) {
        for (let i = 0; i < bytes.length; ++i) {
          socket.write(bytes.subarray(i, i + 1))
        }
      } else {
        socket.write(bytes)
      }
    }
    const state = {
      send,
      socket,
      log_li,
      tx_log_li,
      get_upgraded: () => upgraded
    }
    const readFrame = async () => {
      while (msg_li.length === 0) {
        const chunk = await new Promise((resolve) => {
          const on_data = (data) => {
            socket.off('data', on_data)
            resolve(
              new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
            )
          }
          socket.once('data', on_data)
        })
        const [out, rest] = frameExtract(carry, chunk)
        carry = rest
        for (let i = 0; i < out.length; ++i) msg_li.push(out[i])
      }
      return msg_li.shift()
    }
    const startup = async () => {
      const chunk = await new Promise((resolve) => {
        const on_data = (data) => {
          socket.off('data', on_data)
          resolve(new Uint8Array(data.buffer, data.byteOffset, data.byteLength))
        }
        socket.once('data', on_data)
      })
      let buf = chunk
      while (buf.length < 4) {
        const next = await new Promise((resolve) =>
          socket.once('data', (d) =>
            resolve(new Uint8Array(d.buffer, d.byteOffset, d.byteLength))
          )
        )
        buf = byteConcat([buf, next])
      }
      const len = int32Dec(buf, 0)
      while (buf.length < len) {
        const next = await new Promise((resolve) =>
          socket.once('data', (d) =>
            resolve(new Uint8Array(d.buffer, d.byteOffset, d.byteLength))
          )
        )
        buf = byteConcat([buf, next])
      }
      const body = buf.subarray(0, len)
      carry = buf.subarray(len)
      return body
    }
    const run = async () => {
      let body = await startup()
      let code = int32Dec(body, 4)
      if (code === 80877103) {
        if (!tls_opt) {
          socket.write('N')
          body = await startup()
          code = int32Dec(body, 4)
        } else {
          socket.write('S')
          socket.removeAllListeners('data')
          const tls_sock = new TLSSocket(socket, {
            isServer: true,
            secureContext: tls_opt
          })
          await new Promise((resolve, reject) => {
            tls_sock.once('secure', resolve)
            tls_sock.once('error', reject)
          })
          upgraded = true
          socket = tls_sock
          state.socket = tls_sock
          body = await startup()
          code = int32Dec(body, 4)
        }
      }
      if (code !== 196608) throw new Error('bad startup protocol ' + code)
      const param_li = parseStartup(body)
      log_li.push(['startup', param_li])
      if (flag.has(FS_SSL_REQUIRED) && !upgraded) {
        send(errorResponseBuild('28000', 'TLS required'))
        socket.end()
        return
      }
      if (flag.has(FS_AUTH_SCRAM)) {
        send(
          authMessageBuild(
            AUTH_SASL,
            byteConcat([cstringEnc('SCRAM-SHA-256'), new Uint8Array(1)])
          )
        )
        let [type, msg_body] = await readFrame()
        if (type !== MSG_PASSWORD) throw new Error('expected SASL initial')
        const [mech, off] = cstringDec(msg_body, 0)
        const len = int32Dec(msg_body, off)
        const client_first = utf8Dec.decode(
          msg_body.subarray(off + 4, off + 4 + len)
        )
        const ctx = await scramServerStart(client_first, password)
        send(authMessageBuild(AUTH_SASL_CONTINUE, utf8Enc.encode(ctx[1])))
        ;[type, msg_body] = await readFrame()
        if (type !== MSG_PASSWORD) throw new Error('expected SASL response')
        const server_final = await scramServerFinish(
          ctx,
          utf8Dec.decode(msg_body)
        )
        send(authMessageBuild(AUTH_SASL_FINAL, utf8Enc.encode(server_final)))
        send(authMessageBuild(AUTH_OK))
      } else if (flag.has(FS_AUTH_MD5)) {
        const salt = new Uint8Array([9, 8, 7, 6])
        send(authMessageBuild(AUTH_MD5, salt))
        const [type, msg_body] = await readFrame()
        if (type !== MSG_PASSWORD) throw new Error('expected md5 password')
        log_li.push(['md5', cstringDec(msg_body, 0)[0]])
        send(authMessageBuild(AUTH_OK))
      } else if (flag.has(FS_AUTH_CLEARTEXT)) {
        send(authMessageBuild(AUTH_CLEARTEXT))
        const [type, msg_body] = await readFrame()
        if (type !== MSG_PASSWORD) throw new Error('expected clear password')
        log_li.push(['clear', cstringDec(msg_body, 0)[0]])
        send(authMessageBuild(AUTH_OK))
      } else if (flag.has(FS_AUTH_GSS)) {
        send(authMessageBuild(AUTH_GSS))
        await new Promise((resolve) => socket.once('close', resolve))
        return
      } else {
        send(authMessageBuild(AUTH_OK))
      }
      send(
        msgSimple(
          0x53,
          byteConcat([
            cstringEnc('server_version'),
            cstringEnc('16.0'),
            new Uint8Array(1)
          ])
        )
      )
      send(msgSimple(0x4b, byteConcat([int32Enc(1234), int32Enc(5678)])))
      send(readyBuild())

      const loop = async () => {
        const [type, msg_body] = await readFrame()
        if (type === MSG_PARSE) {
          const [name, sql, oid_li] = parseMessage(msg_body)
          cur_sql = sql
          cur_oid_li = oid_li
          log_li.push(['parse', sql, oid_li])
          send(msgSimple(0x31))
        } else if (type === MSG_BIND) {
          const [fmt_li, val_li] = parseBind(msg_body)
          log_li.push([
            'bind',
            fmt_li,
            val_li.map((v) => (v ? hexEnc(v) : null))
          ])
        } else if (type === MSG_DESCRIBE) {
          if (cur_sql.includes('FAIL')) {
            // handled at execute
          }
        } else if (type === MSG_EXECUTE) {
          if (cur_sql.includes('FAIL')) {
            send(errorResponseBuild('23505', 'duplicate key value'))
            send(readyBuild())
          } else if (cur_sql.toLowerCase().startsWith('select')) {
            const bind_item = log_li.filter((item) => item[0] === 'bind').pop()
            const val_li = bind_item ? bind_item[2] : []
            const echo =
              val_li[0] === null || val_li[0] === undefined
                ? null
                : utf8Enc.encode('echo')
            const bin_hex = val_li[1] || ''
            const bin = bin_hex ? utf8Enc.encode('\\x' + bin_hex) : null
            send(msgSimple(0x32))
            send(
              rowDescBuild([
                ['echo', 25],
                ['bin', 17]
              ])
            )
            send(dataRowBuild([echo, bin]))
            send(commandBuild('SELECT 1'))
            send(readyBuild())
          } else {
            send(msgSimple(0x32))
            send(msgSimple(0x6e))
            send(
              commandBuild(
                cur_sql.toLowerCase().startsWith('insert')
                  ? 'INSERT 0 1'
                  : 'UPDATE 1'
              )
            )
            send(readyBuild())
          }
        } else if (type === MSG_SYNC) {
          // responses are sent at execute in this replay server
        } else if (type === MSG_QUERY) {
          const [sql] = cstringDec(msg_body, 0)
          log_li.push(['query', sql])
          const upper = sql.trim().toUpperCase()
          tx_log_li.push(upper)
          if (upper.startsWith('SELECT')) {
            send(rowDescBuild([['one', 23]]))
            send(dataRowBuild([utf8Enc.encode('1')]))
            send(commandBuild('SELECT 1'))
          } else {
            send(
              commandBuild(upper.split(' ')[0] + (upper === 'EMPTY' ? '' : ''))
            )
          }
          send(readyBuild())
        } else if (type === MSG_TERMINATE) {
          socket.end()
          return
        } else if (type === 0x58) {
          return
        }
        return loop()
      }
      await loop()
    }
    run().catch((err) => {
      log_li.push(['error', String(err)])
      socket.destroy()
    })
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const port = server.address().port
  return {
    port,
    log_li,
    tx_log_li: () => (conn_li.length ? null : null),
    // Resolves true once every accepted client connection has gone away, or
    // false after `timeoutMs` when the client is still holding one open.
    connClosedWait: (timeoutMs = 2000) =>
      new Promise((resolve) => {
        const open_li = conn_li.filter((sock) => !sock.destroyed)
        if (open_li.length === 0) return resolve(true)
        const on_close = () => {
            if (!open_li.every((sock) => sock.destroyed)) return
            clearTimeout(timer)
            resolve(true)
          },
          timer = setTimeout(() => {
            open_li.forEach((sock) => sock.off('close', on_close))
            resolve(false)
          }, timeoutMs)
        open_li.forEach((sock) => sock.once('close', on_close))
      }),
    close: () =>
      new Promise((resolve) => {
        for (const sock of conn_li) sock.destroy()
        server.close(() => resolve())
      })
  }
}

export { randomBytes }
