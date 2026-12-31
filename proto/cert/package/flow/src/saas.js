import {
  HOST,
  SSL,
  encode,
  uuidKey,
  uuidText
} from '@anydb/cert-cdn-cloudflare/code'
import {
  CF_BATCH,
  CF_INVALID_ERROR,
  CF_PROVIDER_ERROR,
  INT_MAX
} from './constant.js'

const minuteValid = (value) =>
    value == null || (Number.isInteger(value) && Math.abs(value) <= INT_MAX),
  check = async (provider, min, [id, domain, zone, uuid, last]) => {
    let stage = CF_PROVIDER_ERROR
    try {
      const previous = uuid ? uuidText(uuid) : null,
        [, [remote, host, ssl, expire, next, validation], owner] =
          await provider(domain, zone)(domain, min, previous, last)
      stage = CF_INVALID_ERROR
      if (
        (owner != null &&
          (typeof owner !== 'string' ||
            owner.length > 255 ||
            owner.includes('\0'))) ||
        !minuteValid(expire) ||
        !minuteValid(validation) ||
        !minuteValid(next) ||
        !(next > min)
      )
        throw Error('Invalid hostname state')
      return [
        id,
        0,
        uuidKey(remote),
        encode(HOST, host),
        encode(SSL, ssl),
        expire,
        next,
        validation,
        owner || null
      ]
    } catch (err) {
      const code = Number(err?.apiCode ?? err?.status)
      return [
        id,
        Number.isInteger(code) && code > 0 && code <= INT_MAX ? code : stage
      ]
    }
  }

export const saasTick = async (min, lease, rows, provider_for, finish) => {
  if (!rows?.length) return []
  const results = await Promise.all(
    rows.slice(0, CF_BATCH).map((row) => check(provider_for, min, row))
  )
  await finish(min, lease, results)
  return results
}
