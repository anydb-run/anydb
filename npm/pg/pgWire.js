// PostgreSQL Wire Protocol v3 frame encoding and streaming decoding.

import { ERR_LIMIT, ERR_PROTOCOL, pgErr } from './pgErr.js'
import {
  byteConcat,
  cstringDec,
  cstringEnc,
  int16Dec,
  int16Enc,
  int32Dec,
  int32Enc,
  utf8Dec,
  utf8Enc
} from './pgUtil.js'

export const PROTOCOL_V3 = 196608,
  SSL_REQUEST_CODE = 80877103,
  CANCEL_REQUEST_CODE = 80877102,
  MAX_FRAME_BYTE = 64 * 1024 * 1024,
  MSG_AUTHENTICATION = 82,
  MSG_PARAMETER_STATUS = 83,
  MSG_BACKEND_KEY_DATA = 75,
  MSG_READY_FOR_QUERY = 90,
  MSG_ROW_DESCRIPTION = 84,
  MSG_DATA_ROW = 68,
  MSG_COMMAND_COMPLETE = 67,
  MSG_ERROR_RESPONSE = 69,
  MSG_NOTICE_RESPONSE = 78,
  MSG_PARSE_COMPLETE = 49,
  MSG_BIND_COMPLETE = 50,
  MSG_CLOSE_COMPLETE = 51,
  MSG_NO_DATA = 110,
  MSG_EMPTY_QUERY_RESPONSE = 73,
  MSG_PORTAL_SUSPENDED = 115,
  MSG_NOTIFICATION_RESPONSE = 65,
  MSG_QUERY = 81,
  MSG_PARSE = 80,
  MSG_BIND = 66,
  MSG_DESCRIBE = 68,
  MSG_EXECUTE = 69,
  MSG_SYNC = 83,
  MSG_FLUSH = 72,
  MSG_CLOSE = 67,
  MSG_TERMINATE = 88,
  MSG_PASSWORD = 112,
  AUTH_OK = 0,
  AUTH_CLEARTEXT = 3,
  AUTH_MD5 = 5,
  AUTH_SASL = 10,
  AUTH_SASL_CONTINUE = 11,
  AUTH_SASL_FINAL = 12,
  DESCRIBE_STATEMENT = 83,
  DESCRIBE_PORTAL = 80,
  TX_IDLE = 0x49,
  TX_IN_TX = 0x54,
  TX_FAILED = 0x45

export const frameBuild = (type_byte, payload) => {
  const len = payload.length + 4
  if (len > MAX_FRAME_BYTE) throw pgErr(ERR_LIMIT, 'frame exceeds maximum size')
  const out = new Uint8Array(1 + len)
  out[0] = type_byte
  new DataView(out.buffer).setInt32(1, len)
  out.set(payload, 5)
  return out
}

export const startupEncode = (param_li) => {
  const part_li = []
  for (let i = 0; i < param_li.length; ++i) {
    const [key, val] = param_li[i]
    if (val === undefined || val === null || val === '') continue
    part_li.push(cstringEnc(String(key)), cstringEnc(String(val)))
  }
  const body = byteConcat([
    int32Enc(PROTOCOL_V3),
    ...part_li,
    new Uint8Array(1)
  ])
  return byteConcat([int32Enc(body.length + 4), body])
}

export const sslRequestEncode = () =>
  byteConcat([int32Enc(8), int32Enc(SSL_REQUEST_CODE)])

export const cancelRequestEncode = (pid, secret) =>
  byteConcat([
    int32Enc(16),
    int32Enc(CANCEL_REQUEST_CODE),
    int32Enc(pid),
    int32Enc(secret)
  ])

export const queryEncode = (sql) =>
  frameBuild(MSG_QUERY, byteConcat([cstringEnc(sql)]))

export const parseEncode = (name, sql, oid_li = []) => {
  const part_li = [cstringEnc(name), cstringEnc(sql), int16Enc(oid_li.length)]
  for (let i = 0; i < oid_li.length; ++i) part_li.push(int32Enc(oid_li[i] | 0))
  return frameBuild(MSG_PARSE, byteConcat(part_li))
}

export const bindEncode = (
  portal,
  stmt,
  fmt_li,
  val_li,
  result_fmt_li = []
) => {
  const part_li = [
    cstringEnc(portal),
    cstringEnc(stmt),
    int16Enc(fmt_li.length)
  ]
  for (let i = 0; i < fmt_li.length; ++i) part_li.push(int16Enc(fmt_li[i]))
  part_li.push(int16Enc(val_li.length))
  for (let i = 0; i < val_li.length; ++i) {
    const val = val_li[i]
    if (val === null || val === undefined) {
      part_li.push(int32Enc(-1))
    } else {
      part_li.push(int32Enc(val.length), val)
    }
  }
  part_li.push(int16Enc(result_fmt_li.length))
  for (let i = 0; i < result_fmt_li.length; ++i)
    part_li.push(int16Enc(result_fmt_li[i]))
  return frameBuild(MSG_BIND, byteConcat(part_li))
}

export const describeEncode = (kind, name) =>
  frameBuild(
    MSG_DESCRIBE,
    byteConcat([new Uint8Array([kind]), cstringEnc(name)])
  )

export const executeEncode = (portal, max_row = 0) =>
  frameBuild(MSG_EXECUTE, byteConcat([cstringEnc(portal), int32Enc(max_row)]))

export const closeEncode = (kind, name) =>
  frameBuild(MSG_CLOSE, byteConcat([new Uint8Array([kind]), cstringEnc(name)]))

export const syncEncode = () => frameBuild(MSG_SYNC, new Uint8Array(0))

export const flushEncode = () => frameBuild(MSG_FLUSH, new Uint8Array(0))

export const terminateEncode = () =>
  frameBuild(MSG_TERMINATE, new Uint8Array(0))

export const passwordEncode = (password) =>
  frameBuild(MSG_PASSWORD, cstringEnc(String(password)))

export const saslInitialEncode = (mech, data) => {
  const body = utf8Enc.encode(data)
  return frameBuild(
    MSG_PASSWORD,
    byteConcat([cstringEnc(mech), int32Enc(body.length), body])
  )
}

export const saslResponseEncode = (data) =>
  frameBuild(MSG_PASSWORD, utf8Enc.encode(data))

export const frameExtract = (carry, chunk) => {
  const all = carry.length === 0 ? chunk : byteConcat([carry, chunk]),
    view = new DataView(all.buffer, all.byteOffset, all.byteLength),
    msg_li = []
  let off = 0
  while (all.length - off >= 5) {
    const type = all[off],
      len = view.getInt32(off + 1)
    if (len < 4 || len > MAX_FRAME_BYTE)
      throw pgErr(ERR_PROTOCOL, 'invalid backend frame length ' + len)
    if (all.length - off < 1 + len) break
    msg_li.push([type, all.subarray(off + 5, off + 1 + len)])
    off += 1 + len
  }
  return [msg_li, all.subarray(off)]
}

export const authDecode = (body) => {
  const code = int32Dec(body, 0)
  if (code === AUTH_SASL) {
    const mech_li = []
    let off = 4
    while (off < body.length && body[off] !== 0) {
      const [mech, next] = cstringDec(body, off)
      mech_li.push(mech)
      off = next
    }
    return [code, mech_li]
  }
  if (code === AUTH_MD5) return [code, body.slice(4, 8)]
  if (code === AUTH_SASL_CONTINUE || code === AUTH_SASL_FINAL)
    return [code, body.subarray(4)]
  return [code]
}

export const errorFieldDecode = (body) => {
  const field_li = []
  let off = 0
  while (off < body.length) {
    const code = body[off]
    if (code === 0) break
    const [val, next] = cstringDec(body, off + 1)
    field_li.push([String.fromCharCode(code), val])
    off = next
  }
  return field_li
}

export const rowDescriptionDecode = (body) => {
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength),
    cnt = view.getInt16(0),
    col_li = []
  let off = 2
  for (let i = 0; i < cnt; ++i) {
    const [name, next] = cstringDec(body, off)
    const base = next
    col_li.push([
      name,
      view.getInt32(base),
      view.getInt16(base + 4),
      view.getInt32(base + 6),
      view.getInt16(base + 10),
      view.getInt32(base + 12),
      view.getInt16(base + 16)
    ])
    off = base + 18
  }
  return col_li
}

export const dataRowDecode = (body) => {
  const view = new DataView(body.buffer, body.byteOffset, body.byteLength),
    cnt = view.getInt16(0),
    val_li = []
  let off = 2
  for (let i = 0; i < cnt; ++i) {
    const len = view.getInt32(off)
    off += 4
    if (len < 0) {
      val_li.push(null)
    } else {
      val_li.push(body.slice(off, off + len))
      off += len
    }
  }
  return val_li
}

export const commandCompleteDecode = (body) => cstringDec(body, 0)[0]

export const cmdTagParse = (tag) => {
  const part_li = tag.trim().split(' ')
  let idx = part_li.length - 1,
    cnt = 0,
    oid = null
  if (idx >= 1 && /^\d+$/.test(part_li[idx])) {
    cnt = Number.parseInt(part_li[idx], 10)
    if (idx >= 2 && /^\d+$/.test(part_li[idx - 1])) {
      oid = Number.parseInt(part_li[idx - 1], 10)
      --idx
    }
    --idx
  }
  const cmd = part_li.slice(0, idx + 1).join(' ') || tag.trim()
  return [cmd, cnt, oid]
}

export const parameterStatusDecode = (body) => {
  const [name, off] = cstringDec(body, 0),
    [val] = cstringDec(body, off)
  return [name, val]
}

export const backendKeyDataDecode = (body) => [
  int32Dec(body, 0),
  int32Dec(body, 4)
]

export const readyForQueryDecode = (body) => body[0]

export const errorFieldMap = (field_li, default_code = null) => {
  const out = []
  for (let i = 0; i < field_li.length; ++i) {
    const [kind, val] = field_li[i]
    if (kind === 'S') out.push(['severity', val])
    else if (kind === 'V') out.push(['severity', val])
    else if (kind === 'C') out.push(['sqlState', val])
    else if (kind === 'M') out.push(['message', val])
    else if (kind === 'D') out.push(['detail', val])
    else if (kind === 'H') out.push(['hint', val])
    else if (kind === 'P') out.push(['position', val])
    else if (kind === 's') out.push(['schema', val])
    else if (kind === 't') out.push(['table', val])
    else if (kind === 'c') out.push(['column', val])
    else if (kind === 'd') out.push(['dataType', val])
    else if (kind === 'n') out.push(['constraint', val])
    else if (kind === 'F') out.push(['file', val])
    else if (kind === 'L') out.push(['line', val])
    else if (kind === 'R') out.push(['routine', val])
  }
  if (!out.some((pair) => pair[0] === 'message'))
    out.push(['message', default_code ?? 'postgres error'])
  return out
}

export const noticeTextDecode = (body) => {
  let text = ''
  for (let i = 0; i < body.length; ++i)
    if (body[i] >= 32) text += String.fromCharCode(body[i])
  return utf8Dec.decode(utf8Enc.encode(text))
}
