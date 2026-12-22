// PostgreSQL OID parameter serialization and result decoding.

import { ERR_TYPE, pgErr } from './pgErr.js'
import { hexDec, hexEnc, utf8Dec, utf8Enc } from './pgUtil.js'

export const OID_UNKNOWN = 0,
  OID_BOOL = 16,
  OID_BYTEA = 17,
  OID_INT8 = 20,
  OID_INT2 = 21,
  OID_INT4 = 23,
  OID_TEXT = 25,
  OID_JSON = 114,
  OID_FLOAT4 = 700,
  OID_FLOAT8 = 701,
  OID_VARCHAR = 1043,
  OID_DATE = 1082,
  OID_TIMESTAMP = 1114,
  OID_TIMESTAMPTZ = 1184,
  OID_NUMERIC = 1700,
  OID_UUID = 2950,
  OID_JSONB = 3802,
  FMT_TEXT = 0,
  FMT_BINARY = 1,
  INT4_MIN = -2147483648,
  INT4_MAX = 2147483647

// A JS number binds as int4 while it fits, so the server keeps resolving
// int-typed functions and index comparisons the same way; larger integers stay
// integers as int8 up to the safe range instead of degrading to float8.
const numberOid = (val) => {
  if (!Number.isInteger(val)) return OID_FLOAT8
  if (val >= INT4_MIN && val <= INT4_MAX) return OID_INT4
  return Number.isSafeInteger(val) ? OID_INT8 : OID_FLOAT8
}

export const paramEncode = (val, oid_hint = OID_UNKNOWN) => {
  if (val === null || val === undefined) return [oid_hint, FMT_TEXT, null]
  if (val instanceof Uint8Array)
    return [oid_hint === OID_UNKNOWN ? OID_BYTEA : oid_hint, FMT_BINARY, val]
  if (val instanceof ArrayBuffer)
    return [
      oid_hint === OID_UNKNOWN ? OID_BYTEA : oid_hint,
      FMT_BINARY,
      new Uint8Array(val)
    ]
  if (typeof val === 'boolean')
    return [OID_BOOL, FMT_TEXT, utf8Enc.encode(val ? 't' : 'f')]
  if (typeof val === 'bigint')
    return [OID_INT8, FMT_TEXT, utf8Enc.encode(val.toString())]
  if (typeof val === 'number') {
    if (Number.isNaN(val)) return [OID_FLOAT8, FMT_TEXT, utf8Enc.encode('NaN')]
    if (!Number.isFinite(val))
      return [
        OID_FLOAT8,
        FMT_TEXT,
        utf8Enc.encode(val > 0 ? 'Infinity' : '-Infinity')
      ]
    return [numberOid(val), FMT_TEXT, utf8Enc.encode(String(val))]
  }
  if (val instanceof Date)
    return [OID_TIMESTAMPTZ, FMT_TEXT, utf8Enc.encode(val.toISOString())]
  if (typeof val === 'string') return [oid_hint, FMT_TEXT, utf8Enc.encode(val)]
  if (typeof val === 'object') {
    const oid = oid_hint === OID_UNKNOWN ? OID_JSONB : oid_hint
    return [oid, FMT_TEXT, utf8Enc.encode(JSON.stringify(val))]
  }
  throw pgErr(ERR_TYPE, 'unsupported parameter type ' + typeof val)
}

const byteaTextDecode = (text) => {
  if (text.startsWith('\\x')) return hexDec(text.slice(2))
  const out = []
  for (let i = 0; i < text.length; ++i) {
    if (text[i] !== '\\') {
      out.push(text.charCodeAt(i) & 255)
      continue
    }
    if (text[i + 1] === '\\') {
      out.push(92)
      ++i
    } else if (text[i + 1] === 'x') {
      const val = Number.parseInt(text.slice(i + 2, i + 4), 16)
      if (Number.isNaN(val)) throw pgErr(ERR_TYPE, 'invalid bytea escape')
      out.push(val)
      i += 3
    } else {
      const val = Number.parseInt(text.slice(i + 1, i + 4), 8)
      if (Number.isNaN(val)) throw pgErr(ERR_TYPE, 'invalid bytea octal escape')
      out.push(val)
      i += 3
    }
  }
  return new Uint8Array(out)
}

const int8Decode = (text) => {
  const big = BigInt(text.trim())
  return big <= 9007199254740991n && big >= -9007199254740991n
    ? Number(big)
    : big.toString()
}

export const valDecode = (oid, fmt, bytes) => {
  if (bytes === null || bytes === undefined) return null
  if (fmt === FMT_BINARY) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    if (oid === OID_BOOL) return bytes[0] !== 0
    if (oid === OID_INT2) return view.getInt16(0)
    if (oid === OID_INT4) return view.getInt32(0)
    if (oid === OID_INT8) {
      const big = view.getBigInt64(0)
      return big <= 9007199254740991n && big >= -9007199254740991n
        ? Number(big)
        : big.toString()
    }
    if (oid === OID_FLOAT4) return view.getFloat32(0)
    if (oid === OID_FLOAT8) return view.getFloat64(0)
    if (oid === OID_BYTEA) return bytes.slice()
    if (oid === OID_UUID) {
      const hex = hexEnc(bytes),
        parts = [
          hex.slice(0, 8),
          hex.slice(8, 12),
          hex.slice(12, 16),
          hex.slice(16, 20),
          hex.slice(20)
        ]
      return parts.join('-')
    }
    if (oid === OID_JSON || oid === OID_JSONB)
      return JSON.parse(utf8Dec.decode(bytes))
    return utf8Dec.decode(bytes)
  }
  const text = utf8Dec.decode(bytes)
  if (oid === OID_BOOL) return text === 't' || text === 'true' || text === '1'
  if (oid === OID_INT2 || oid === OID_INT4) return Number.parseInt(text, 10)
  if (oid === OID_INT8) return int8Decode(text)
  if (oid === OID_FLOAT4 || oid === OID_FLOAT8) {
    if (text === 'NaN') return Number.NaN
    if (text === 'Infinity') return Number.POSITIVE_INFINITY
    if (text === '-Infinity') return Number.NEGATIVE_INFINITY
    return Number(text)
  }
  if (oid === OID_NUMERIC) return text.trim()
  if (oid === OID_BYTEA) return byteaTextDecode(text)
  if (oid === OID_JSON || oid === OID_JSONB) return JSON.parse(text)
  if (
    oid === OID_DATE ||
    oid === OID_TIMESTAMP ||
    oid === OID_TIMESTAMPTZ ||
    oid === OID_UUID ||
    oid === OID_TEXT ||
    oid === OID_VARCHAR
  )
    return text
  return text
}

export const rowDecode = (col_li, val_li) => {
  if (col_li.length !== val_li.length)
    throw pgErr(ERR_TYPE, 'row column count mismatch')
  const out = []
  for (let i = 0; i < col_li.length; ++i) {
    const col = col_li[i]
    out.push(valDecode(col[3], col[6], val_li[i]))
  }
  return out
}
