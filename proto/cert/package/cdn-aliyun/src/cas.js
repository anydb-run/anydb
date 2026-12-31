import { cdnOpen } from './api.js'
import casClean from './casClean.js'

export const open = (ak, sk, fetch_impl = fetch) => {
  const call = cdnOpen(ak, sk, fetch_impl)
  return [async () => [0, 0, 0], async (_, domains) => casClean(call, domains)]
}
