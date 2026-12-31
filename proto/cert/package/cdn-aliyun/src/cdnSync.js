import { certFingerprint } from '@anydb/cert-core/x509'
import { domainMatch } from '@anydb/cert-core/domain'
import pages from '@anydb/cert-core/page'
import httpsPages from './cdnHttps.js'
import { CDN_HOST, CDN_VER } from './api.js'

export const inventory = async (call, domains) => {
  const scope_li = [...domains],
    hosts = new Map(),
    managed = (host) => scope_li.some((domain) => domainMatch(domain, host)),
    read = async (page, size) => {
      const { Domains, TotalCount } = await call(
        CDN_HOST,
        'DescribeUserDomains',
        CDN_VER,
        [
          ['PageNumber', page],
          ['PageSize', size]
        ]
      )
      return [Domains?.PageData ?? [], TotalCount]
    }
  for await (const rows of pages(read, 500))
    for (const { DomainName, DomainStatus } of rows)
      if (DomainStatus === 'online' && managed(DomainName))
        hosts.set(DomainName, null)
  if (hosts.size)
    for await (const rows of httpsPages(call))
      for (const [host, status, name] of rows)
        if (hosts.has(host) && ['ok', 'expire_soon'].includes(status))
          hosts.set(host, name)
  return [hosts, new Map()]
}

const currentFingerprint = async (call, name) => {
  const { Cert } = await call(
    CDN_HOST,
    'DescribeCdnCertificateDetail',
    CDN_VER,
    [['CertName', name]]
  )
  if (!Cert) throw Error('Missing CDN certificate')
  return certFingerprint(Cert)
}

export default async (
  call,
  domain,
  crt,
  key,
  snapshot,
  now_ms = Date.now()
) => {
  const [hosts, fingerprints] = await (snapshot ?? inventory(call, [domain])),
    target = await certFingerprint(crt)
  let bound = 0,
    skipped = 0
  for (const [host, name] of hosts) {
    if (!domainMatch(domain, host)) continue
    if (name) {
      if (!fingerprints.has(name))
        fingerprints.set(name, currentFingerprint(call, name))
      if ((await fingerprints.get(name)) === target) {
        ++skipped
        continue
      }
    }
    await call(
      CDN_HOST,
      'SetCdnDomainSSLCertificate',
      CDN_VER,
      [
        ['DomainName', host],
        ['SSLProtocol', 'on'],
        ['CertType', 'upload'],
        ['CertName', 'ops-' + host + '-' + now_ms],
        ['SSLPub', crt],
        ['SSLPri', key]
      ],
      'FORM'
    )
    ++bound
  }
  return [bound, 0, skipped]
}
