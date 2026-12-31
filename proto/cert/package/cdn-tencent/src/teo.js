import { domainClean, domainMatch } from '@anydb/cert-core/domain'
import { certFingerprint } from '@anydb/cert-core/x509'
import { TEO_HOST, TEO_SERVICE, TEO_VER, SSL_HOST, SSL_SERVICE, SSL_VER, tc3Call } from './api.js'
import { sslCertFingerprint, sslClean, sslUpload } from './ssl.js'

const PAGE_SIZE = 100,
  teoCaller = (secret_id, secret_key, fetch_impl = fetch) =>
    (action, payload) =>
      tc3Call(
        secret_id,
        secret_key,
        TEO_HOST,
        TEO_SERVICE,
        TEO_VER,
        action,
        payload,
        fetch_impl
      ),
  sslCaller = (secret_id, secret_key, fetch_impl = fetch) =>
    (action, payload) =>
      tc3Call(
        secret_id,
        secret_key,
        SSL_HOST,
        SSL_SERVICE,
        SSL_VER,
        action,
        payload,
        fetch_impl
      ),
  zoneList = async (call) => {
    const zone_li = []
    let total = null,
      offset = 0
    for (;;) {
      const resp = await call('DescribeZones', {
          Offset: offset,
          Limit: PAGE_SIZE
        }),
        page_li = resp?.Zones,
        count = resp?.TotalCount
      if (!Array.isArray(page_li) || !Number.isSafeInteger(count) || count < 0)
        throw Error('Incomplete EdgeOne zone list')
      if (total === null) total = count
      else if (count !== total)
        throw Error('Incomplete EdgeOne zone list')
      if (page_li.length !== Math.min(PAGE_SIZE, total - zone_li.length))
        throw Error('Incomplete EdgeOne zone list')
      zone_li.push(...page_li)
      if (zone_li.length >= total) return zone_li
      offset += page_li.length
    }
  },
  zoneForDomain = async (call, domain) => {
    const clean = domainClean(domain),
      zone_li = await zoneList(call),
      isActive = (zone) => zone?.Status === 'active' && !zone?.Paused,
      matched = zone_li
        .filter((zone) => {
          const zname = domainClean(zone?.ZoneName)
          return zname && (clean === zname || clean.endsWith('.' + zname))
        })
        .sort((a, b) => {
          const len_diff =
            domainClean(b.ZoneName).length - domainClean(a.ZoneName).length
          if (len_diff !== 0) return len_diff
          // Prefer an active zone when duplicate zones share the same ZoneName.
          return Number(isActive(b)) - Number(isActive(a))
        })[0]
    if (!matched?.ZoneId) throw Error('EdgeOne zone not found')
    if (!isActive(matched)) throw Error('EdgeOne zone inactive')
    return String(matched.ZoneId)
  },
  domainList = async (call, zone_id) => {
    const host_li = []
    let total = null,
      offset = 0
    for (;;) {
      const resp = await call('DescribeAccelerationDomains', {
          ZoneId: zone_id,
          Offset: offset,
          Limit: PAGE_SIZE
        }),
        page_li = resp?.AccelerationDomains,
        count = resp?.TotalCount
      if (!Array.isArray(page_li) || !Number.isSafeInteger(count) || count < 0)
        throw Error('Incomplete EdgeOne acceleration domains')
      if (total === null) total = count
      else if (count !== total)
        throw Error('Incomplete EdgeOne acceleration domains')
      if (page_li.length !== Math.min(PAGE_SIZE, total - host_li.length))
        throw Error('Incomplete EdgeOne acceleration domains')
      host_li.push(...page_li)
      if (host_li.length >= total) return host_li
      offset += page_li.length
    }
  }

export const teoFreeSync = async (call, zone_id, host_li) => {
    const clean_li = [...new Set(host_li.map(domainClean))].filter(Boolean)
    if (!clean_li.length) return 0
    await call('ModifyHostsCertificate', {
      ZoneId: zone_id,
      Hosts: clean_li,
      Mode: 'eofreecert'
    })
    return clean_li.length
  },
  open = (secret_id, secret_key, fetch_impl = fetch) => {
    const teo_call = teoCaller(secret_id, secret_key, fetch_impl),
      ssl_call = sslCaller(secret_id, secret_key, fetch_impl)
    return [
      async (domain, crt, key) => {
        const clean = domainClean(domain),
          zone_id = await zoneForDomain(teo_call, clean),
          host_li = (await domainList(teo_call, zone_id)).filter(
            (row) =>
              row?.DomainStatus === 'online' &&
              domainMatch(clean, row?.DomainName)
          )
        if (!host_li.length) return [0, 0, 0]
        const target_fp = await certFingerprint(crt),
          fp_cache = new Map(),
          update_li = []
        let skipped = 0
        for (const row of host_li) {
          const host = domainClean(row.DomainName),
            mode = row?.Certificate?.Mode,
            cert_li = row?.Certificate?.List ?? []
          let matched = false
          // Always upgrade hosts whose Certificate.Mode is explicitly non-sslcert
          // (e.g. `eofreecert`), even if List holds a CertId with matching fingerprint.
          if (!mode || mode === 'sslcert') {
            for (const cert of cert_li) {
              const cert_id = String(cert?.CertId ?? '')
              if (!cert_id) continue
              if (!fp_cache.has(cert_id))
                fp_cache.set(
                  cert_id,
                  await sslCertFingerprint(ssl_call, cert_id)
                )
              if (fp_cache.get(cert_id) === target_fp) {
                matched = true
                break
              }
            }
          }
          if (matched) ++skipped
          else update_li.push(host)
        }
        if (!update_li.length) return [0, 0, skipped]
        const [cert_id] = await sslUpload(ssl_call, clean, crt, key)
        await teo_call('ModifyHostsCertificate', {
          ZoneId: zone_id,
          Hosts: update_li,
          Mode: 'sslcert',
          ServerCertInfo: [{ CertId: cert_id }]
        })
        return [update_li.length, 0, skipped]
      },
      async (now_ms, domains) => {
        const clean_li = [...new Set([...domains].map(domainClean))].filter(
            Boolean
          ),
          exclude_ids = new Set(),
          zone_cache = new Set()
        let first_err
        for (const domain of clean_li) {
          try {
            const zone_id = await zoneForDomain(teo_call, domain)
            if (zone_cache.has(zone_id)) continue
            zone_cache.add(zone_id)
            const host_li = await domainList(teo_call, zone_id)
            for (const row of host_li)
              for (const cert of row?.Certificate?.List ?? [])
                if (cert?.CertId) exclude_ids.add(String(cert.CertId))
          } catch (err) {
            first_err ??= err
          }
        }
        if (first_err) throw first_err
        return sslClean(ssl_call, now_ms, clean_li, exclude_ids)
      }
    ]
  }
