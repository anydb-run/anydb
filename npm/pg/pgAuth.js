// SCRAM-SHA-256, MD5, and cleartext authentication helpers.

import { ERR_AUTH, pgErr } from './pgErr.js'
import {
  base64Dec,
  base64Enc,
  byteConcat,
  md5Hex,
  utf8Enc,
  xorByte
} from './pgUtil.js'

const subtleGet = () => globalThis.crypto.subtle

export const sha256Bytes = async (bytes) =>
  new Uint8Array(await subtleGet().digest('SHA-256', bytes))

export const hmacSha256 = async (key_bytes, text) => {
  const key = await subtleGet().importKey(
      'raw',
      key_bytes,
      { name: 'HMAC', hash: 'SHA-256' },
      false,
      ['sign']
    ),
    sig = await subtleGet().sign('HMAC', key, utf8Enc.encode(text))
  return new Uint8Array(sig)
}

export const pbkdf2Sha256 = async (password, salt, iter) => {
  const key = await subtleGet().importKey(
      'raw',
      utf8Enc.encode(password),
      'PBKDF2',
      false,
      ['deriveBits']
    ),
    bits = await subtleGet().deriveBits(
      { name: 'PBKDF2', salt, iterations: iter, hash: 'SHA-256' },
      key,
      256
    )
  return new Uint8Array(bits)
}

export const scramNonceCreate = () => {
  const raw = new Uint8Array(18)
  globalThis.crypto.getRandomValues(raw)
  return base64Enc(raw)
}

export const scramAttrGet = (text, key) => {
  const item_li = text.split(',')
  for (let i = 0; i < item_li.length; ++i) {
    const item = item_li[i]
    if (item.startsWith(key + '=')) return item.slice(key.length + 1)
  }
  return null
}

export const scramFirstBare = (nonce) => 'n=*,r=' + nonce

export const scramFirstCreate = (nonce, header = 'n,,') => {
  const bare = scramFirstBare(nonce)
  return [bare, header + bare]
}

export const scramContinue = async (
  password,
  bare,
  server_first,
  header = 'n,,',
  expected_nonce = ''
) => {
  const server_nonce = scramAttrGet(server_first, 'r'),
    salt_b64 = scramAttrGet(server_first, 's'),
    iter_text = scramAttrGet(server_first, 'i')
  if (!server_nonce || !salt_b64 || !iter_text)
    throw pgErr(ERR_AUTH, 'malformed SCRAM server-first message')
  if (expected_nonce && !server_nonce.startsWith(expected_nonce))
    throw pgErr(ERR_AUTH, 'SCRAM server nonce does not extend client nonce')
  const iter = Number.parseInt(iter_text, 10)
  if (!Number.isInteger(iter) || iter <= 0)
    throw pgErr(ERR_AUTH, 'invalid SCRAM iteration count')
  const salted = await pbkdf2Sha256(password, base64Dec(salt_b64), iter),
    client_key = await hmacSha256(salted, 'Client Key'),
    stored_key = await sha256Bytes(client_key),
    channel = base64Enc(utf8Enc.encode(header)),
    without_proof = 'c=' + channel + ',r=' + server_nonce,
    auth_msg = bare + ',' + server_first + ',' + without_proof,
    client_sig = await hmacSha256(stored_key, auth_msg),
    proof = base64Enc(xorByte(client_key, client_sig)),
    server_key = await hmacSha256(salted, 'Server Key'),
    server_sig = base64Enc(await hmacSha256(server_key, auth_msg))
  return [without_proof + ',p=' + proof, server_sig]
}

export const scramVerify = (server_final, expected_sig) => {
  const got = scramAttrGet(server_final, 'v')
  if (!got || !expected_sig)
    throw pgErr(ERR_AUTH, 'missing SCRAM server signature')
  let diff = got.length ^ expected_sig.length
  const len = Math.max(got.length, expected_sig.length)
  for (let i = 0; i < len; ++i) {
    const left = i < got.length ? got.charCodeAt(i) : 0,
      right = i < expected_sig.length ? expected_sig.charCodeAt(i) : 0
    diff |= left ^ right
  }
  if (diff !== 0) throw pgErr(ERR_AUTH, 'SCRAM server signature mismatch')
}

export const md5PasswordCreate = (user, password, salt) => {
  const inner = utf8Enc.encode(md5Hex(password + user))
  return 'md5' + md5Hex(byteConcat([inner, salt]))
}

export const cleartextPasswordGet = (password) => String(password)
