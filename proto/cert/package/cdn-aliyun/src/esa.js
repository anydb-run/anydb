import { esaOpen } from './api.js'
import esaSync from './esaSync.js'
import esaClean from './esaClean.js'

export const open = (ak, sk, fetch_impl = fetch) => {
  const call = esaOpen(ak, sk, fetch_impl)
  return [
    async (domain, crt, key) => esaSync(call, domain, crt, key),
    async (now_ms, domains) => {
      const out_li = []
      let first_err
      for (const domain of domains) {
        try {
          out_li.push(await esaClean(call, now_ms, domain))
        } catch (err) {
          first_err ??= err
          out_li.push([0, 0])
        }
      }
      if (first_err) throw first_err
      return out_li
    }
  ]
}
