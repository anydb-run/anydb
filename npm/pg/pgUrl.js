// PostgreSQL connection URL parsing shared by Node, Bun, and workerd entries.

import { pgErr, ERR_CONFIG } from './pgErr.js'
import {
  PG_OPT_APPLICATION,
  PG_OPT_DATABASE,
  PG_OPT_HOST,
  PG_OPT_PASSWORD,
  PG_OPT_PORT,
  PG_OPT_SSL,
  PG_OPT_USER,
  SSL_DISABLE,
  SSL_PREFER,
  SSL_REQUIRE
} from './pgConn.js'

export const SSL_MODE_DISABLE = SSL_DISABLE,
  SSL_MODE_PREFER = SSL_PREFER,
  SSL_MODE_REQUIRE = SSL_REQUIRE

const decodePart = (text) => {
  if (!text) return ''
  try {
    return decodeURIComponent(text)
  } catch {
    return text
  }
}

export const pgOptMerge = (base_li, opt_li) => {
  const out = base_li.map((pair) => [pair[0], pair[1]])
  for (let i = 0; i < opt_li.length; ++i) {
    const [key, val] = opt_li[i]
    const idx = out.findIndex((pair) => pair[0] === key)
    if (idx >= 0) out[idx][1] = val
    else out.push([key, val])
  }
  return out
}

export const pgUrlParse = (url_text, default_ssl = SSL_MODE_DISABLE) => {
  if (typeof url_text !== 'string' || url_text.length === 0)
    throw pgErr(ERR_CONFIG, 'invalid PostgreSQL connection URL')
  const url = new URL(url_text),
    scheme = url.protocol.slice(0, -1),
    ssl_param = (url.searchParams.get('sslmode') || '').toLowerCase(),
    host = url.hostname.replace(/^\[|\]$/g, ''),
    port = url.port ? Number(url.port) : 5432,
    user = decodePart(url.username) || 'postgres',
    password = decodePart(url.password),
    database = decodePart(url.pathname.slice(1)) || user,
    opt_li = [
      [PG_OPT_HOST, host],
      [PG_OPT_PORT, port],
      [PG_OPT_USER, user],
      [PG_OPT_PASSWORD, password],
      [PG_OPT_DATABASE, database]
    ]
  if (scheme !== 'postgres' && scheme !== 'postgresql')
    throw pgErr(ERR_CONFIG, 'unsupported URL scheme: ' + scheme)
  if (ssl_param === 'disable') opt_li.push([PG_OPT_SSL, SSL_MODE_DISABLE])
  else if (
    ssl_param === 'require' ||
    ssl_param === 'verify-ca' ||
    ssl_param === 'verify-full'
  )
    opt_li.push([PG_OPT_SSL, SSL_MODE_REQUIRE])
  else if (ssl_param === 'prefer' || ssl_param === 'allow')
    opt_li.push([PG_OPT_SSL, SSL_MODE_PREFER])
  else opt_li.push([PG_OPT_SSL, default_ssl])
  const app = url.searchParams.get('application_name')
  if (app) opt_li.push([PG_OPT_APPLICATION, app])
  return opt_li
}

export const pgTargetOptResolve = (
  target,
  opt_li,
  default_ssl = SSL_MODE_DISABLE
) => {
  if (typeof target === 'string')
    return pgOptMerge(pgUrlParse(target, default_ssl), opt_li)
  if (target && typeof target.connectionString === 'string')
    return pgOptMerge(pgUrlParse(target.connectionString, default_ssl), opt_li)
  if (target && (target.host || target.hostname)) {
    const out = [
      [PG_OPT_HOST, target.host || target.hostname],
      [PG_OPT_PORT, Number(target.port || 5432)],
      [PG_OPT_USER, target.user || target.username || 'postgres'],
      [PG_OPT_PASSWORD, target.password || ''],
      [PG_OPT_DATABASE, target.database || target.user || 'postgres']
    ]
    if (target.ssl === 'require' || target.ssl === true)
      out.push([PG_OPT_SSL, SSL_MODE_REQUIRE])
    else if (target.ssl === 'disable' || target.ssl === false)
      out.push([PG_OPT_SSL, SSL_MODE_DISABLE])
    else out.push([PG_OPT_SSL, default_ssl])
    return pgOptMerge(out, opt_li)
  }
  throw pgErr(ERR_CONFIG, 'invalid PostgreSQL connection target')
}
