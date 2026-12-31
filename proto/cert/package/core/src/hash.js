import { hex, utf8 } from './encoding.js'

const subtle = crypto.subtle

export const sha256Bytes = async (bytes) =>
    new Uint8Array(await subtle.digest('SHA-256', bytes)),
  sha256Hex = async (data) =>
    hex(await sha256Bytes(typeof data === 'string' ? utf8(data) : data)),
  hmacBytes = async (key_bytes, data_bytes) => {
    const key = await subtle.importKey(
        'raw',
        key_bytes,
        { name: 'HMAC', hash: 'SHA-256' },
        false,
        ['sign']
      ),
      sig = await subtle.sign('HMAC', key, data_bytes)
    return new Uint8Array(sig)
  },
  hmacHex = async (secret, msg) =>
    hex(
      await hmacBytes(
        typeof secret === 'string' ? utf8(secret) : secret,
        typeof msg === 'string' ? utf8(msg) : msg
      )
    ),
  sha256B64u = async (data) => {
    const bytes = await sha256Bytes(
      typeof data === 'string' ? utf8(data) : data
    )
    return btoa(String.fromCharCode(...bytes))
      .replaceAll('+', '-')
      .replaceAll('/', '_')
      .replace(/=+$/, '')
  }
