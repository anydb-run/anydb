import { pemFirst, pemToDer, hex, textDecode } from './encoding.js'
import { DER_END, DER_START, DER_TAG, derChildLi, derRead } from './der.js'

const parseTimeNode = (der, node) => {
  const tag = node[DER_TAG],
    text = textDecode(der.subarray(node[DER_START], node[DER_END]))
  if (tag === 0x17) {
    const yy = Number(text.slice(0, 2)),
      year = yy >= 50 ? 1900 + yy : 2000 + yy
    return Date.UTC(
      year,
      Number(text.slice(2, 4)) - 1,
      Number(text.slice(4, 6)),
      Number(text.slice(6, 8)),
      Number(text.slice(8, 10)),
      Number(text.slice(10, 12))
    )
  }
  if (tag === 0x18) {
    return Date.UTC(
      Number(text.slice(0, 4)),
      Number(text.slice(4, 6)) - 1,
      Number(text.slice(6, 8)),
      Number(text.slice(8, 10)),
      Number(text.slice(10, 12)),
      Number(text.slice(12, 14))
    )
  }
  throw Error('Unsupported X.509 time tag: ' + tag)
}

export const CERT_START_MS = 0,
  CERT_END_MS = 1,
  certValidity = (pem_chain) => {
    const der = pemToDer(pemFirst(pem_chain)),
      cert = derRead(der, 0),
      tbs = derChildLi(der, cert[DER_START], cert[DER_END])[0],
      field_li = derChildLi(der, tbs[DER_START], tbs[DER_END]),
      offset = field_li[0][DER_TAG] === 0xa0 ? 1 : 0,
      validity = field_li[offset + 3],
      [not_before, not_after] = derChildLi(
        der,
        validity[DER_START],
        validity[DER_END]
      )
    return [parseTimeNode(der, not_before), parseTimeNode(der, not_after)]
  },
  certFingerprint = async (pem_chain) => {
    const der = pemToDer(pemFirst(pem_chain)),
      digest = new Uint8Array(await crypto.subtle.digest('SHA-256', der))
    return hex(digest)
  }
