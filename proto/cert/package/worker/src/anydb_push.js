import { domainClean } from '@anydb/cert-core/domain'
import { sqlRows } from '@anydb/cert-store-sql/db'

const resultParse = (raw, host_norm) => {
    let result = raw
    if (typeof raw === 'string') {
      try {
        result = JSON.parse(raw)
      } catch {
        console.error('AnyDB tls-cert push invalid JSON host=' + host_norm)
        throw Error('AnyDB tls-cert upsert returned invalid JSON')
      }
    }
    if (!result || typeof result !== 'object' || Array.isArray(result)) {
      console.error('AnyDB tls-cert push invalid result host=' + host_norm)
      throw Error('AnyDB tls-cert upsert returned invalid result')
    }
    return result
  },
  errMsgSanitize = (msg, key_pem) => {
    const clean = String(msg ?? '').trim().slice(0, 200),
      secret = String(key_pem ?? '').trim()
    if (!clean) return ''
    if (
      (secret && clean.includes(secret)) ||
      clean.toUpperCase().includes('PRIVATE KEY')
    )
      return '[redacted]'
    return clean
  }

// Push a renewed or newly issued certificate to AnyDB through the OPS SQL connection.
export const anydbTlsPush = async (db, domain, crt_pem, key_pem) => {
  if (!db) throw Error('Missing OPS database binding')
  const host_norm = domainClean(domain)
  if (!host_norm) throw Error('Invalid certificate host')
  if (
    typeof crt_pem !== 'string' ||
    !crt_pem.trim() ||
    typeof key_pem !== 'string' ||
    !key_pem.trim()
  )
    throw Error('Missing certificate PEM or private key')
  let raw
  try {
    const rows = await sqlRows(
      db,
      'SELECT anydb.tls_cert_set($1, $2, $3)',
      [host_norm, crt_pem, key_pem]
    )
    raw = rows?.[0]?.[0]
  } catch (err) {
    const safe_detail =
        errMsgSanitize(err?.message ?? err, key_pem) || 'database error',
      err_detail = safe_detail
    console.error(
      'AnyDB tls-cert push failed host=' +
        host_norm +
        ' err=' +
        err_detail
    )
    throw Error('AnyDB tls-cert upsert failed: ' + err_detail)
  }
  const body = resultParse(raw, host_norm)
  if (body.ok !== true) {
    const safe_detail =
        errMsgSanitize(body.error, key_pem) || 'invalid result',
      err_detail = safe_detail
    console.error(
      'AnyDB tls-cert push failed host=' +
        host_norm +
        ' err=' +
        err_detail
    )
    throw Error('AnyDB tls-cert upsert failed: ' + err_detail)
  }
  if (
    body.host_norm !== undefined &&
    domainClean(body.host_norm) !== host_norm
  ) {
    console.error('AnyDB tls-cert push host mismatch host=' + host_norm)
    throw Error('AnyDB tls-cert upsert host mismatch')
  }
  return body
}
