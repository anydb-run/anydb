import { domainClean } from '@anydb/cert-core/domain'
import { uuidKey } from '@anydb/cert-cdn-cloudflare/code'
import api from '@anydb/cert-cdn-cloudflare/api'
import { open as cfSaasOpen } from '@anydb/cert-cdn-cloudflare/saas'
import { open as aliyunCdnOpen } from '@anydb/cert-cdn-aliyun/cdn'
import { open as aliyunEsaOpen } from '@anydb/cert-cdn-aliyun/esa'
import { open as aliyunCasOpen } from '@anydb/cert-cdn-aliyun/cas'
import { SSL_HOST, SSL_SERVICE, SSL_VER, tc3Call } from '@anydb/cert-cdn-tencent/api'
import { open as tencentSslOpen, sslDeploy, sslUpload } from '@anydb/cert-cdn-tencent/ssl'
import { open as tencentTeoOpen } from '@anydb/cert-cdn-tencent/teo'
import { huaweiDnsOpen } from '@anydb/cert-dns-huawei/challenge'
import { aliyunDnsOpen } from '@anydb/cert-dns-aliyun/challenge'
import { tencentDnsOpen } from '@anydb/cert-dns-tencent/challenge'

export const CONF_ACCOUNT_JSON = 0,
  CONF_SITE_JSON = 1,
  CONF_SAAS_LI = 4,
  CONF_ACME = 5,
  CONF_SAAS_CONF = 6,
  CTX_CDN_PROVIDER = 3,
  CTX_TARGETS = 4,
  CTX_OPEN_DNS = 6,
  CTX_PROVIDER_FOR = 7,
  CTX_DOMAIN_LI = 8

const CONF_SITE_LI = 2,
  CONF_ACCOUNT_LI = 3,
  ACC_CLOUD = 0,
  ACC_SERVICE = 1,
  ACC_OWNER = 2,
  ACC_KEYS = 3,
  SAAS_ACCOUNT = 2

const providerCheck = (account, index) => {
  if (
    !Array.isArray(account) ||
    account.length < 4 ||
    typeof account[ACC_CLOUD] !== 'string' ||
    typeof account[ACC_SERVICE] !== 'string' ||
    typeof account[ACC_OWNER] !== 'string' ||
    !Array.isArray(account[ACC_KEYS]) ||
    account[ACC_KEYS].some((key) => typeof key !== 'string')
  )
    throw Error('Invalid certificate account at index ' + index)
}

const DNS_OPEN = {
    'aliyun/dns': aliyunDnsOpen,
    'huawei/dns': huaweiDnsOpen,
    'tencent/dns': tencentDnsOpen
  },
  dnsOpen = (account, fetch_impl) => {
    const [cloud, service, , keys] = account,
      open = DNS_OPEN[cloud + '/' + service]
    if (!open)
      throw Error('Unsupported DNS provider: ' + cloud + '/' + service)
    if (!keys[0] || !keys[1]) throw Error('Missing DNS credentials')
    return open(keys[0], keys[1], undefined, fetch_impl)
  },
  cdnOpen = (account, fetch_impl) => {
    const [cloud, service, , keys] = account
    if (cloud === 'aliyun') {
      if (!keys[0] || !keys[1]) throw Error('Missing CDN credentials')
      if (service === 'cdn') return aliyunCdnOpen(keys[0], keys[1], fetch_impl)
      if (service === 'esa') return aliyunEsaOpen(keys[0], keys[1], fetch_impl)
      if (service === 'cas') return aliyunCasOpen(keys[0], keys[1], fetch_impl)
    }
    if (cloud === 'tencent') {
      if (!keys[0] || !keys[1]) throw Error('Missing CDN credentials')
      if (service === 'teo') return tencentTeoOpen(keys[0], keys[1], fetch_impl)
      if (service === 'ssl') return tencentSslOpen(keys[0], keys[1], fetch_impl)
    }
    return null
  },
  pushTargetParse = (endpoint) => {
    const raw = String(endpoint ?? '').trim(),
      colon = raw.indexOf(':')
    if (colon <= 0) throw Error('Invalid vendor push endpoint')
    const head = raw.slice(0, colon),
      spec = raw.slice(colon + 1).trim(),
      part_li = head.split('/')
    if (part_li.length < 2 || part_li.length > 3 || !spec)
      throw Error('Invalid vendor push endpoint')
    const cloud = part_li[0].trim().toLowerCase(),
      service = part_li[1].trim().toLowerCase(),
      owner = part_li.length === 3 ? part_li[2].trim() : ''
    // Reject explicit multi-segment endpoints with an empty owner (`cloud/service/:...`).
    if (!cloud || !service || (part_li.length === 3 && !owner))
      throw Error('Invalid vendor push endpoint')
    return [cloud, service, owner, spec]
  },
  cfRequest = async (keys, path, method = 'GET', body, fetch_impl = fetch) => {
    if (!keys[0]) throw Error('Missing Cloudflare credentials')
    try {
      return await api(keys[0], path, method, body, fetch_impl)
    } catch (err) {
      if (!err?.accessDenied || !keys[2] || !keys[1]) throw err
      return api([keys[1], keys[2]], path, method, body, fetch_impl)
    }
  }

const configRaw = (env) => {
  if (!env.CERT_CONFIG) return [[], [], [], null]
  const conf = JSON.parse(env.CERT_CONFIG)
  if (!Array.isArray(conf)) throw Error('Invalid CERT_CONFIG')
  const accounts = conf[0] ?? [],
    sites = conf[1] ?? [],
    saas = conf[2] ?? [],
    acme = conf[3] ?? null
  if (!Array.isArray(accounts) || !Array.isArray(sites) || !Array.isArray(saas))
    throw Error('Invalid CERT_CONFIG')
  return [accounts, sites, saas, acme]
}

export const configLoad = (env) => {
    const [accounts, sites, saas, acme] = configRaw(env)
    accounts.forEach((account, index) => {
      providerCheck(account, index)
      account[ACC_CLOUD] = account[ACC_CLOUD].trim().toLowerCase()
      account[ACC_SERVICE] = account[ACC_SERVICE].trim().toLowerCase()
      account[ACC_OWNER] = account[ACC_OWNER].trim()
      if (!account[ACC_CLOUD] || !account[ACC_SERVICE] || !account[ACC_OWNER])
        throw Error('Invalid certificate account identity at index ' + index)
    })
    const account_json = accounts.map(([cloud, service, owner]) => [
        cloud,
        service,
        owner
      ]),
      site_li = sites.map((site) => {
        if (
          !Array.isArray(site) ||
          site.length < 3 ||
          typeof site[0] !== 'string' ||
          !Number.isInteger(site[1]) ||
          !Array.isArray(site[2])
        )
          throw Error('Invalid certificate site')
        const domain = domainClean(site[0])
        if (!domain) throw Error('Invalid certificate site domain')
        if (!accounts[site[1]]) throw Error('Invalid DNS account index')
        const cdn_li = [...new Set(site[2])]
        cdn_li.forEach((idx) => {
          if (!Number.isInteger(idx) || !accounts[idx])
            throw Error('Invalid CDN account index')
        })
        return [domain, site[1], cdn_li]
      }),
      site_json = site_li.map(([domain, dns, cdn_li]) => [
        domain,
        dns + 1,
        cdn_li.map((idx) => idx + 1)
      ]),
      saas_li = saas.map((item, index) => {
        if (
          !Array.isArray(item) ||
          item.length < 3 ||
          typeof item[0] !== 'string' ||
          typeof item[1] !== 'string'
        )
          throw Error('Invalid SaaS binding at index ' + index)
        const hostname = domainClean(item[0])
        if (!hostname) throw Error('Invalid SaaS hostname at index ' + index)
        if (!Number.isInteger(item[2]) || !accounts[item[2]])
          throw Error('Invalid SaaS account index')
        return [hostname, uuidKey(item[1]), item[2]]
      }),
      saas_conf = saas_li.map(([hostname, zone]) => [hostname, zone])
    return [
      account_json,
      site_json,
      site_li,
      accounts,
      saas_li,
      acme,
      saas_conf
    ]
  },
  ctxBuild = (config, bindings, account_li, fetch_impl = fetch) => {
    const accounts = config[CONF_ACCOUNT_LI],
      site_li = config[CONF_SITE_LI],
      account_by_id = new Map(),
      domain_by_id = new Map(),
      dns_cache = new Map(),
      cdn_cache = new Map(),
      saas_cache = new Map(),
      targets = new Map()
    account_li?.forEach(([id, cloud, service, owner]) => {
      const idx = accounts.findIndex(
        (account) =>
          account[ACC_CLOUD] === cloud &&
          account[ACC_SERVICE] === service &&
          account[ACC_OWNER] === owner
      )
      if (idx >= 0) account_by_id.set(String(id), [idx, accounts[idx]])
    })
    bindings?.forEach(([site_id, dns_id, cdn_ids], index) => {
      const site = site_li[index]
      if (!site) return
      const [domain, dns_idx, cdn_idx_li] = site
      domain_by_id.set(String(site_id), domain)
      account_by_id.set(String(dns_id), [dns_idx, accounts[dns_idx]])
      cdn_ids.forEach((cdn_id, j) => {
        const cdn_idx = cdn_idx_li[j]
        if (cdn_idx === undefined) return
        account_by_id.set(String(cdn_id), [cdn_idx, accounts[cdn_idx]])
      })
    })
    const dns_provider = (account_id) => {
        const key = String(account_id)
        if (!dns_cache.has(key)) {
          const hit = account_by_id.get(key)
          if (!hit) throw Error('Missing DNS account')
          dns_cache.set(key, dnsOpen(hit[1], fetch_impl))
        }
        return dns_cache.get(key)
      },
      cdn_provider = (account_idx) => {
        if (!cdn_cache.has(account_idx)) {
          const account = accounts[account_idx],
            provider = cdnOpen(account, fetch_impl)
          if (!provider) throw Error('Unsupported CDN provider')
          cdn_cache.set(account_idx, [provider, new Set()])
        }
        return cdn_cache.get(account_idx)
      }
    bindings?.forEach(([, , cdn_ids], index) => {
      const site = site_li[index]
      if (!site) return
      const [domain, , cdn_idx_li] = site
      cdn_ids.forEach((cdn_id, j) => {
        const idx = cdn_idx_li[j]
        if (idx === undefined) return
        const [provider, scope] = cdn_provider(idx)
        scope.add(domain)
        targets.set(String(cdn_id), [
          domain,
          (item_domain, crt, key, now_ms) =>
            provider[0](item_domain, crt, key, scope, now_ms)
        ])
      })
    })
    const saas_provider = (account_idx, zone) => {
        const key = String(account_idx) + '/' + zone
        if (!saas_cache.has(key)) {
          const account = accounts[account_idx]
          if (!account || account[0] !== 'cloudflare' || account[1] !== 'saas')
            throw Error('Unsupported SaaS provider')
          const keys = account[ACC_KEYS],
            zone_fn = (path, method, body) =>
              cfRequest(
                keys,
                '/zones/' + zone + '/' + path,
                method,
                body,
                fetch_impl
              )
          saas_cache.set(key, cfSaasOpen(zone_fn))
        }
        return saas_cache.get(key)
      },
      domain_li = [...domain_by_id.entries()],
      open_dns = async (domain_id, account_id, name, rr, signal) => {
        const domain = domain_by_id.get(String(domain_id)) ?? name
        return dns_provider(account_id)(domain, rr, signal)
      },
      provider_for = (domain, zone) => {
        const entry = config[CONF_SAAS_LI].find(
          ([hostname, item_zone]) =>
            hostname.toLowerCase() === String(domain).toLowerCase() &&
            item_zone === zone
        )
        if (!entry) throw Error('Missing SaaS binding')
        return saas_provider(entry[SAAS_ACCOUNT], zone)
      }
    return [
      account_by_id,
      domain_by_id,
      dns_provider,
      cdn_provider,
      targets,
      saas_provider,
      open_dns,
      provider_for,
      domain_li
    ]
  },
  vendorPush = async (
    config,
    endpoint,
    domain,
    crt_pem,
    key,
    fetch_impl = fetch
  ) => {
    const [cloud, service, owner, spec] = pushTargetParse(endpoint),
      account = (config?.[CONF_ACCOUNT_LI] ?? []).find(
        (item) =>
          item[ACC_CLOUD] === cloud &&
          item[ACC_SERVICE] === service &&
          (!owner || item[ACC_OWNER] === owner)
      )
    if (!account)
      throw Error('Missing vendor push account: ' + cloud + '/' + service)
    const keys = account[ACC_KEYS]
    if (!keys?.[0] || !keys?.[1]) throw Error('Missing vendor push credentials')
    if (cloud === 'tencent' && service === 'ssl') {
      const sep = spec.indexOf(':'),
        resource_type = sep > 0 ? spec.slice(0, sep).trim() : '',
        raw_ids = sep > 0 ? spec.slice(sep + 1) : '',
        instance_id_li = raw_ids
          .split(',')
          .map((item) => item.trim())
          .filter(Boolean)
      if (!resource_type || !instance_id_li.length)
        throw Error('Invalid Tencent SSL push target')
      const call = (action, payload) =>
          tc3Call(
            keys[0],
            keys[1],
            SSL_HOST,
            SSL_SERVICE,
            SSL_VER,
            action,
            payload,
            fetch_impl
          ),
        [cert_id] = await sslUpload(call, domain, crt_pem, key)
      return sslDeploy(call, resource_type, instance_id_li, cert_id)
    }
    const provider = cdnOpen(account, fetch_impl)
    if (!provider)
      throw Error('Unsupported vendor push provider: ' + cloud + '/' + service)
    return provider[0](domainClean(spec) || domain, crt_pem, key)
  }
