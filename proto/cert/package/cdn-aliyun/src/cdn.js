import { cdnOpen } from './api.js'
import cdnSync, { inventory } from './cdnSync.js'
import casClean from './casClean.js'

export const open = (ak, sk, fetch_impl = fetch) => {
  const call = cdnOpen(ak, sk, fetch_impl)
  let snapshot
  return [
    async (domain, crt, key, domains, now_ms) => {
      if (domains) snapshot ??= inventory(call, domains)
      return cdnSync(call, domain, crt, key, snapshot, now_ms)
    },
    async (_, domains) => casClean(call, domains)
  ]
}
