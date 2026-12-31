import { dependencies, issueTick } from '@anydb/cert-flow/issue'
import { dnsTick } from '@anydb/cert-flow/dns'
import { cdnTick } from '@anydb/cert-flow/cdn'
import { saasTick } from '@anydb/cert-flow/saas'
import { pushTick } from '@anydb/cert-flow/push'
import { alertTick } from '@anydb/cert-flow/alert'
import { cleanupTick } from '@anydb/cert-flow/cleanup'
import { acmeFinish } from '@anydb/cert-store-sql/acme'
import { dnsOwn, dnsFinish } from '@anydb/cert-store-sql/dns'
import { cdnFinish } from '@anydb/cert-store-sql/cdn'
import { cfClaim, cfFinish } from '@anydb/cert-store-sql/saas'
import { pushClaim, pushFinish } from '@anydb/cert-store-sql/push'
import {
  alertClaim,
  alertFinish,
  cleanupClaim,
  errAdd
} from '@anydb/cert-store-sql/alert'
import { tickClaim } from '@anydb/cert-store-sql/tick'
import {
  CONF_ACME,
  CONF_ACCOUNT_JSON,
  CONF_SAAS_CONF,
  CONF_SAAS_LI,
  CONF_SITE_JSON,
  CTX_CDN_PROVIDER,
  CTX_DOMAIN_LI,
  CTX_OPEN_DNS,
  CTX_PROVIDER_FOR,
  CTX_TARGETS,
  configLoad,
  ctxBuild,
  vendorPush
} from './config.js'
import { tcpPush } from './connect.js'
import { anydbTlsPush } from './anydb_push.js'

const LEASE = 2,
  CF_LEASE = 5,
  BATCH = 4,
  ALERT_BATCH = 8,
  run = async (name, task) => {
    try {
      return await task()
    } catch (err) {
      console.error('Certificate ' + name + ' task failed', err)
      return null
    }
  },
  sendAlert = async (
    env,
    fetch_impl,
    id,
    module,
    biz_key,
    err_code,
    err_msg,
    retry,
    occurred_ts
  ) => {
    if (!env.ALERT_WEBHOOK_URL) throw Error('Missing ALERT_WEBHOOK_URL')
    const res = await fetch_impl(env.ALERT_WEBHOOK_URL, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      signal: AbortSignal.timeout(15000),
      body: JSON.stringify({
        id: String(id),
        module,
        biz_key,
        err_code,
        err_msg,
        retry,
        occurred_ts
      })
    })
    if (!res.ok) throw Error('Alert webhook failed: ' + res.status)
  },
  pushOne = async (
    env,
    db,
    config,
    fetch_impl,
    kind,
    endpoint,
    domain,
    crt_pem,
    key,
    config_err = null
  ) => {
    if (kind === 1) return tcpPush(endpoint, domain, crt_pem, key)
    if (kind === 2) {
      if (config_err) throw config_err
      return vendorPush(config, endpoint, domain, crt_pem, key, fetch_impl)
    }
    if (kind === 3)
      return anydbTlsPush(db, domain, crt_pem, key)
    throw Error('Unsupported push kind: ' + kind)
  },
  alertTask = async (env, db, min, rows, fetch_impl) => {
    if (!rows?.length) return []
    return alertTick(
      rows,
      (id, module, biz_key, err_code, err_msg, retry, occurred_ts) =>
        sendAlert(
          env,
          fetch_impl,
          id,
          module,
          biz_key,
          err_code,
          err_msg,
          retry,
          occurred_ts
        ),
      (m, lease, results) => alertFinish(db, m, lease, results),
      min,
      LEASE
    )
  },
  pushTask = async (
    env,
    db,
    min,
    rows,
    config,
    fetch_impl = fetch,
    config_err = null
  ) => {
    if (!rows?.length) return []
    return pushTick(
      rows,
      (kind, endpoint, domain, crt_pem, key) =>
        pushOne(
          env,
          db,
          config,
          fetch_impl,
          kind,
          endpoint,
          domain,
          crt_pem,
          key,
          config_err
        ),
      (m, lease, results) => pushFinish(db, m, lease, results),
      min,
      min + LEASE
    )
  },
  saasTask = async (db, min, saas_conf, provider_for) => {
    const rows = await cfClaim(db, min, min + CF_LEASE, BATCH, saas_conf)
    if (!rows.length) return []
    return saasTick(
      min,
      min + CF_LEASE,
      rows,
      provider_for,
      (m, lease, results) => cfFinish(db, m, lease, results)
    )
  },
  cleanupTask = async (now_ms, cdn_provider, config, bindings, on_fail) => {
    const site_li = config[2],
      groups = new Map()
    bindings?.forEach(([, , cdn_ids], index) => {
      const site = site_li[index]
      if (!site) return
      const [domain, , cdn_idx_li] = site
      cdn_ids.forEach((cdn_id, j) => {
        const idx = cdn_idx_li[j]
        if (idx === undefined) return
        if (!groups.has(idx)) groups.set(idx, new Set())
        groups.get(idx).add(domain)
      })
    })
    const task_li = []
    for (const [idx, domains] of groups) {
      const [provider, scope] = cdn_provider(idx)
      if (provider[1]) {
        for (const domain of domains) scope.add(domain)
        task_li.push([(t) => provider[1](t, scope)])
      }
    }
    return cleanupTick(now_ms, task_li, on_fail)
  }

export const scanRun = async (env, now_ms, fetch_impl = fetch) => {
  const db = env.OPS,
    config = configLoad(env),
    min = Math.floor(now_ms / 60000),
    [acme, dns, cdn, cf, push, alert, bindings, account_li] = await tickClaim(
      db,
      min,
      config[CONF_SAAS_LI].length > 0,
      config[CONF_ACCOUNT_JSON],
      config[CONF_SITE_JSON]
    ),
    ctx = ctxBuild(config, bindings, account_li, fetch_impl),
    tasks = []
  if (acme.length)
    tasks.push(
      run('issue', () => {
        const account = config[CONF_ACME]
        if (!account) throw Error('Missing ACME account')
        return issueTick(
          min,
          acme,
          ctx[CTX_DOMAIN_LI],
          dependencies(account, fetch_impl),
          (m, results) => acmeFinish(db, m, results)
        )
      })
    )
  if (dns.length)
    tasks.push(
      run('dns', () =>
        dnsTick(
          min,
          dns,
          ctx[CTX_OPEN_DNS],
          (m, groups) => dnsOwn(db, m, groups),
          (m, results) => dnsFinish(db, m, results)
        )
      )
    )
  if (cdn.length)
    tasks.push(
      run('cdn', () =>
        cdnTick(
          now_ms,
          min,
          min + LEASE,
          cdn,
          ctx[CTX_TARGETS],
          (m, lease, results) => cdnFinish(db, m, lease, results)
        )
      )
    )
  if (cf)
    tasks.push(
      run('saas', () =>
        saasTask(db, min, config[CONF_SAAS_CONF], ctx[CTX_PROVIDER_FOR])
      )
    )
  if (push.length)
    tasks.push(
      run('push', () => pushTask(env, db, min, push, config, fetch_impl))
    )
  if (alert.length)
    tasks.push(run('alert', () => alertTask(env, db, min, alert, fetch_impl)))
  if (min % 1440 === 17) {
    const day = Math.floor(min / 1440)
    tasks.push(
      run('cleanup', async () => {
        if (!(await cleanupClaim(db, day))) return
        return cleanupTask(
          now_ms,
          ctx[CTX_CDN_PROVIDER],
          config,
          bindings,
          (idx, err) =>
            errAdd(
              db,
              'cert.cleanup',
              day + ':' + idx,
              1,
              String(err?.message ?? err).slice(0, 500),
              0,
              min
            )
        )
      })
    )
  }
  await Promise.all(tasks)
  return [acme.length, dns.length, cdn.length, cf, push.length, alert.length]
}

export const pushRun = async (env, now_ms, fetch_impl = fetch) => {
  const db = env.OPS,
    min = Math.floor(now_ms / 60000),
    rows = await pushClaim(db, min, min + LEASE, BATCH)
  if (!rows.length) return []
  let config = null,
    config_err = null
  if (rows.some((row) => row[2] === 2)) {
    // Load CERT_CONFIG inside pushRun's fault loop so malformed config records retry/backoff via pushFinish.
    try {
      config = configLoad(env)
    } catch (err) {
      config_err = err
    }
  }
  return pushTask(env, db, min, rows, config, fetch_impl, config_err)
}

export const alertRun = async (env, now_ms, fetch_impl = fetch) => {
  const db = env.OPS,
    min = Math.floor(now_ms / 60000),
    rows = await alertClaim(db, min, LEASE, ALERT_BATCH)
  return alertTask(env, db, min, rows, fetch_impl)
}
