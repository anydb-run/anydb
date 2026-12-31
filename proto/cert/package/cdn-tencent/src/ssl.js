import { domainClean, domainMatch } from '@anydb/cert-core/domain'
import { expires } from '@anydb/cert-core/page'
import { certFingerprint } from '@anydb/cert-core/x509'
import { SSL_HOST, SSL_SERVICE, SSL_VER, tc3Call } from './api.js'

const PAGE_SIZE = 100,
  STATUS_VALID = 1,
  STATUS_EXPIRED = 3,
  IN_USE_CODE_LI = new Set([
    'FailedOperation.CertificateInUse',
    'FailedOperation.CertificateDeployed',
    'FailedOperation.ResourceInUse',
    'ResourceInUse'
  ]),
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
  certScopeMatch = (domain_li, row) => {
    const alias = String(row?.Alias ?? ''),
      domain = domainClean(row?.Domain ?? '')
    if (!alias.startsWith('ops-')) return false
    const alias_domain = domainClean(alias.slice(4))
    return domain_li.some(
      (item) =>
        (domain && domainMatch(item, domain)) ||
        (alias_domain && domainMatch(item, alias_domain))
    )
  },
  certEndMs = (row) => {
    const raw = row?.CertEndTime
    if (typeof raw === 'number') return raw
    return expires(String(raw ?? ''), '+08:00') ?? 0
  },
  certDetail = async (call, cert_id) => {
    const detail = await call('DescribeCertificateDetail', {
      CertificateId: cert_id
    })
    if (!detail?.CertificateId || String(detail.CertificateId) !== String(cert_id))
      throw Error('SSL certificate changed')
    return detail
  },
  certList = async (call) => {
    const row_li = []
    let total = null,
      offset = 0
    for (;;) {
      const resp = await call('DescribeCertificates', {
          Offset: offset,
          Limit: PAGE_SIZE
        }),
        page_li = resp?.Certificates,
        count = resp?.TotalCount
      if (!Array.isArray(page_li) || !Number.isSafeInteger(count) || count < 0)
        throw Error('Incomplete SSL certificate list')
      if (total === null) total = count
      else if (count !== total)
        throw Error('Incomplete SSL certificate list')
      if (page_li.length !== Math.min(PAGE_SIZE, total - row_li.length))
        throw Error('Incomplete SSL certificate list')
      row_li.push(...page_li)
      if (row_li.length >= total) return row_li
      offset += page_li.length
    }
  }

export const sslCertFingerprint = async (call, cert_id) => {
    const detail = await certDetail(call, cert_id)
    if (!detail?.CertificatePublicKey)
      throw Error('Missing SSL certificate public key')
    return certFingerprint(detail.CertificatePublicKey)
  },
  sslUpload = async (call, domain, crt, key) => {
    const clean = domainClean(domain),
      alias = 'ops-' + clean,
      target_fp = await certFingerprint(crt),
      row_li = await certList(call)
    for (const row of row_li) {
      if (row.Alias !== alias || row.Status !== STATUS_VALID) continue
      const detail = await certDetail(call, row.CertificateId)
      if (
        detail.CertificatePublicKey &&
        (await certFingerprint(detail.CertificatePublicKey)) === target_fp
      )
        return [String(row.CertificateId), true]
    }
    const uploaded = await call('UploadCertificate', {
      CertificatePublicKey: crt,
      CertificatePrivateKey: key,
      CertificateType: 'SVR',
      Alias: alias,
      Repeatable: false
    })
    if (!uploaded?.CertificateId) throw Error('Missing uploaded SSL CertificateId')
    return [String(uploaded.CertificateId), false]
  },
  sslDeploy = async (call, resource_type, instance_id_li, cert_id) => {
    const resp = await call('DeployCertificateInstance', {
      CertificateId: cert_id,
      ResourceType: resource_type,
      InstanceIdList: instance_id_li,
      Status: 1
    })
    return String(resp?.DeployRecordId ?? '')
  },
  sslClean = async (call, now_ms, domains, exclude_ids = new Set()) => {
    const clean_li = [...new Set([...domains].map(domainClean))].filter(Boolean)
    if (!clean_li.length) return [0, 0]
    const row_li = await certList(call),
      owned_li = row_li.filter((row) => certScopeMatch(clean_li, row)),
      active_by_domain = new Map(),
      expired_li = []
    for (const row of owned_li) {
      const raw_dom = domainClean(
          row.Domain || String(row.Alias ?? '').slice(4)
        ),
        dom = clean_li.find((item) => domainMatch(item, raw_dom)) ?? raw_dom,
        end_ms = certEndMs(row),
        id = String(row.CertificateId ?? '')
      if (!id) continue
      if (row.Status === STATUS_VALID && end_ms > now_ms)
        active_by_domain.set(dom, (active_by_domain.get(dom) ?? 0) + 1)
      else if (row.Status === STATUS_EXPIRED || (end_ms > 0 && end_ms <= now_ms))
        expired_li.push([id, dom])
    }
    let deleted = 0,
      kept = 0,
      fatal
    for (const [id, dom] of expired_li) {
      if (exclude_ids.has(id) || (active_by_domain.get(dom) ?? 0) < 1) {
        ++kept
        continue
      }
      try {
        const detail = await certDetail(call, id)
        // Require confirmed expired status before deleting so renewing/pending states are skipped.
        if (
          detail.Status !== STATUS_EXPIRED ||
          certEndMs(detail) > now_ms ||
          Number(detail.DeployedResources?.length ?? 0) > 0
        ) {
          ++kept
          continue
        }
        await call('DeleteCertificate', { CertificateId: id })
        ++deleted
      } catch (err) {
        ++kept
        if (!IN_USE_CODE_LI.has(err?.code)) fatal ??= err
      }
    }
    if (fatal) throw fatal
    return [deleted, kept]
  },
  open = (secret_id, secret_key, fetch_impl = fetch) => {
    const call = sslCaller(secret_id, secret_key, fetch_impl)
    return [
      async (domain, crt, key) => {
        const [, skipped] = await sslUpload(call, domain, crt, key)
        return skipped ? [0, 0, 1] : [1, 0, 0]
      },
      async (now_ms, domains) => sslClean(call, now_ms, domains)
    ]
  }
