// Byte, text, base64, hex, MD5, and option helpers shared by PG modules.

import { ERR_PROTOCOL, pgErr } from './pgErr.js'

export const utf8Enc = new TextEncoder(),
  utf8Dec = new TextDecoder()

export const optGet = (opt_li, key, fallback) => {
  if (!opt_li) return fallback
  for (let i = 0; i < opt_li.length; ++i) {
    if (opt_li[i][0] === key) return opt_li[i][1]
  }
  return fallback
}

export const byteConcat = (part_li) => {
  let total = 0
  for (let i = 0; i < part_li.length; ++i) total += part_li[i].length
  const out = new Uint8Array(total)
  let off = 0
  for (let i = 0; i < part_li.length; ++i) {
    const part = part_li[i]
    out.set(part, off)
    off += part.length
  }
  return out
}

export const int16Enc = (val) => {
  const out = new Uint8Array(2)
  new DataView(out.buffer).setInt16(0, val)
  return out
}

export const int32Enc = (val) => {
  const out = new Uint8Array(4)
  new DataView(out.buffer).setInt32(0, val)
  return out
}

export const int16Dec = (bytes, off) =>
  new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getInt16(off)

export const int32Dec = (bytes, off) =>
  new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getInt32(off)

export const cstringEnc = (text) => {
  if (text.includes('\0')) throw pgErr(ERR_PROTOCOL, 'string contains NUL byte')
  const body = utf8Enc.encode(text),
    out = new Uint8Array(body.length + 1)
  out.set(body)
  return out
}

export const cstringDec = (bytes, off = 0) => {
  let end = off
  while (end < bytes.length && bytes[end] !== 0) ++end
  if (end >= bytes.length) throw pgErr(ERR_PROTOCOL, 'unterminated cstring')
  return [utf8Dec.decode(bytes.subarray(off, end)), end + 1]
}

export const base64Enc = (bytes) => {
  let bin = ''
  for (let i = 0; i < bytes.length; ++i) bin += String.fromCharCode(bytes[i])
  return btoa(bin)
}

export const base64Dec = (text) => {
  const bin = atob(text),
    out = new Uint8Array(bin.length)
  for (let i = 0; i < bin.length; ++i) out[i] = bin.charCodeAt(i)
  return out
}

const hex_digit = '0123456789abcdef'

export const hexEnc = (bytes) => {
  let out = ''
  for (let i = 0; i < bytes.length; ++i) {
    const val = bytes[i]
    out += hex_digit[val >> 4] + hex_digit[val & 15]
  }
  return out
}

export const hexDec = (text) => {
  if (text.length % 2 !== 0) throw pgErr(ERR_PROTOCOL, 'odd hex length')
  const out = new Uint8Array(text.length / 2)
  for (let i = 0; i < out.length; ++i) {
    const val = Number.parseInt(text.slice(i * 2, i * 2 + 2), 16)
    if (Number.isNaN(val)) throw pgErr(ERR_PROTOCOL, 'invalid hex digit')
    out[i] = val
  }
  return out
}

const md5_shift = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5,
    9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11,
    16, 23, 4, 11, 16, 23, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10,
    15, 21
  ],
  md5_k = new Uint32Array(64)

for (let i = 0; i < 64; ++i) {
  md5_k[i] = Math.floor(Math.abs(Math.sin(i + 1)) * 4294967296) >>> 0
}

export const md5Byte = (input) => {
  const bytes =
      input instanceof Uint8Array ? input : utf8Enc.encode(String(input)),
    pad_len = Math.ceil((bytes.length + 9) / 64) * 64,
    buf = new Uint8Array(pad_len),
    view = new DataView(buf.buffer)
  buf.set(bytes)
  buf[bytes.length] = 0x80
  const bit_lo = (bytes.length * 8) >>> 0,
    bit_hi = Math.floor((bytes.length * 8) / 4294967296) >>> 0
  view.setUint32(pad_len - 8, bit_lo, true)
  view.setUint32(pad_len - 4, bit_hi, true)
  let a0 = 0x67452301,
    b0 = 0xefcdab89,
    c0 = 0x98badcfe,
    d0 = 0x10325476
  for (let off = 0; off < pad_len; off += 64) {
    const word_li = new Uint32Array(16)
    for (let i = 0; i < 16; ++i) word_li[i] = view.getUint32(off + i * 4, true)
    let a = a0,
      b = b0,
      c = c0,
      d = d0
    for (let i = 0; i < 64; ++i) {
      let func, idx
      if (i < 16) {
        func = (b & c) | (~b & d)
        idx = i
      } else if (i < 32) {
        func = (d & b) | (~d & c)
        idx = (5 * i + 1) % 16
      } else if (i < 48) {
        func = b ^ c ^ d
        idx = (3 * i + 5) % 16
      } else {
        func = c ^ (b | ~d)
        idx = (7 * i) % 16
      }
      const tmp = d
      d = c
      c = b
      const sum = (a + func + md5_k[i] + word_li[idx]) >>> 0,
        rot = md5_shift[i]
      b = (b + (((sum << rot) | (sum >>> (32 - rot))) >>> 0)) >>> 0
      a = tmp
    }
    a0 = (a0 + a) >>> 0
    b0 = (b0 + b) >>> 0
    c0 = (c0 + c) >>> 0
    d0 = (d0 + d) >>> 0
  }
  const out = new Uint8Array(16),
    out_view = new DataView(out.buffer)
  out_view.setUint32(0, a0, true)
  out_view.setUint32(4, b0, true)
  out_view.setUint32(8, c0, true)
  out_view.setUint32(12, d0, true)
  return out
}

export const md5Hex = (input) => hexEnc(md5Byte(input))

export const xorByte = (left, right) => {
  if (left.length !== right.length)
    throw pgErr(ERR_PROTOCOL, 'xor length mismatch')
  const out = new Uint8Array(left.length)
  for (let i = 0; i < left.length; ++i) out[i] = left[i] ^ right[i]
  return out
}

export const optSet = (opt_li, key, val) => {
  const out = []
  for (let i = 0; i < opt_li.length; ++i) {
    if (opt_li[i][0] !== key) out.push(opt_li[i])
  }
  out.push([key, val])
  return out
}
