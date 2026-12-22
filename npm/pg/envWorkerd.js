// workerd entry using in-process bindings first and cloudflare:sockets as fallback.

import { PG_OPT_SSL, pgConnOpen } from './pgConn.js'
import { pgErr, ERR_CONFIG } from './pgErr.js'
import { pgOptMerge, pgTargetOptResolve, SSL_MODE_PREFER } from './pgUrl.js'
import { d1WrapInProcess, d1WrapPg, isD1Binding } from './d1Wrap.js'

export const pgOpen = async (target, opt_li = []) => {
  if (isD1Binding(target)) return d1WrapInProcess(target)
  const resolved = pgTargetOptResolve(target, opt_li, SSL_MODE_PREFER),
    { sockCfConnect } = await import('./sockCf.js'),
    conn = await pgConnOpen(sockCfConnect, resolved)
  return d1WrapPg(conn)
}

export const pgEnv = async (env, binding = 'HYPERDRIVE', opt_li = []) => {
  const target = env?.[binding]
  if (!target) throw pgErr(ERR_CONFIG, 'missing binding: ' + binding)
  return await pgOpen(target, opt_li)
}

export const pgOpt = pgOptMerge

export { PG_OPT_SSL }

export default pgOpen
