import esaSite from './esaSite.js'
import list, { normalize } from './esaList.js'

const READY = ['OK', 'Expiring'],
  FP_RE = /^[a-f0-9]{64}$/

export default async (call, now_ms, domain) => {
  const { SiteId, Status } = await esaSite(call, domain)
  if (Status !== 'active') throw Error('ESA site inactive')
  const name = 'ops-' + domain,
    wildcard = '*.' + domain,
    eligible = ([id, fp, label, status, names, , end]) =>
      id &&
      label === name &&
      status === 'Expired' &&
      end > 0 &&
      end <= now_ms &&
      FP_RE.test(fp) &&
      names.includes(domain) &&
      names.includes(wildcard) &&
      names.every((host) => host === domain || host === wildcard),
    detail = async (id) => {
      const { SiteId: site, Result } = await call(
        'GetCertificate',
        [
          ['SiteId', SiteId],
          ['Id', id]
        ],
        'POST'
      )
      if (String(site) !== String(SiteId) || String(Result?.Id) !== String(id))
        throw Error('ESA certificate changed')
      return normalize(Result)
    },
    ready = ([id, fp, label, status, names, start, end]) =>
      READY.includes(status) &&
      id &&
      label === name &&
      FP_RE.test(fp) &&
      start > 0 &&
      start <= now_ms &&
      end > now_ms &&
      names.includes(domain) &&
      names.includes(wildcard)
  let current,
    ready_count = 0
  const candidates = [],
    limit = 10
  for await (const page of list(call, SiteId)) {
    for (const row of page) {
      if (ready(row)) {
        current = row
        ++ready_count
      }
      if (candidates.length < limit && eligible(row)) candidates.push(row)
    }
  }
  if (ready_count > 1) throw Error('Ambiguous ESA certificate')
  if (!current || !candidates.length) return [0, candidates.length]
  const replacement = await detail(current[0])
  if (!ready(replacement) || replacement[1] !== current[1])
    return [0, candidates.length]
  let deleted = 0,
    kept = 0
  for (const [id, fp] of candidates) {
    if (String(id) === String(replacement[0]) || fp === replacement[1]) {
      ++kept
      continue
    }
    try {
      const candidate = await detail(id)
      if (!eligible(candidate) || candidate[1] !== fp) {
        ++kept
        continue
      }
      await call(
        'DeleteCertificate',
        [
          ['SiteId', SiteId],
          ['Id', id]
        ],
        'GET'
      )
      ++deleted
    } catch {
      ++kept
    }
  }
  return [deleted, kept]
}
