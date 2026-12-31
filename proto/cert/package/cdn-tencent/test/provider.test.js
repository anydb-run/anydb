import { expect, test } from 'bun:test'
import read from '@1-/read'
import { SSL_HOST, TEO_HOST, TEO_SERVICE, TEO_VER, tc3Call } from '../src/api.js'
import { open as sslOpen, sslDeploy } from '../src/ssl.js'
import { open as teoOpen, teoFreeSync } from '../src/teo.js'

const leaf = await read(import.meta.dirname + '/../../core/test/fixture/leaf.pem'),
  alt = '-----BEGIN CERTIFICATE-----\nAQIDBAUGBwg=\n-----END CERTIFICATE-----\n',
  resJson = (body, status = 200) => ({
    ok: status >= 200 && status < 300,
    status,
    text: async () => JSON.stringify({ Response: body })
  }),
  headerVal = (headers, name) =>
    headers.find(([k]) => k.toLowerCase() === name.toLowerCase())?.[1],
  NOW_MS = Date.parse('2026-06-01T00:00:00Z'),
  FUTURE = '2027-06-01 00:00:00',
  PAST = '2025-06-01 00:00:00'

test('EdgeOne sync skips matching cert and uploads+binds mismatched host certs', async () => {
  const teo_calls = [],
    ssl_calls = [],
    fetch_impl = async (url, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (url === 'https://' + TEO_HOST + '/') {
        teo_calls.push([action, payload])
        if (action === 'DescribeZones')
          return resJson({
            TotalCount: 1,
            Zones: [{ ZoneId: 'zone-1', ZoneName: 'example.org', Status: 'active' }]
          })
        if (action === 'DescribeAccelerationDomains')
          return resJson({
            TotalCount: 2,
            AccelerationDomains: [
              {
                DomainName: 'a.example.org',
                DomainStatus: 'online',
                Certificate: { List: [{ CertId: 'cert-cur' }] }
              },
              {
                DomainName: 'b.example.org',
                DomainStatus: 'online',
                Certificate: { List: [{ CertId: 'cert-old' }] }
              }
            ]
          })
        return resJson({})
      }
      if (url === 'https://' + SSL_HOST + '/') {
        ssl_calls.push([action, payload])
        if (action === 'DescribeCertificateDetail')
          return resJson({
            CertificateId: payload.CertificateId,
            CertificatePublicKey: payload.CertificateId === 'cert-cur' ? leaf : alt
          })
        if (action === 'DescribeCertificates')
          return resJson({ TotalCount: 0, Certificates: [] })
        if (action === 'UploadCertificate')
          return resJson({ CertificateId: 'cert-new' })
      }
      throw Error('Unexpected request: ' + url + ' ' + action)
    },
    [sync] = teoOpen('sid', 'skey', fetch_impl)
  expect(await sync('example.org', leaf, 'KEY')).toEqual([1, 0, 1])
  expect(teo_calls[2]).toEqual([
    'ModifyHostsCertificate',
    {
      ZoneId: 'zone-1',
      Hosts: ['b.example.org'],
      Mode: 'sslcert',
      ServerCertInfo: [{ CertId: 'cert-new' }]
    }
  ])
  expect(ssl_calls.map(([a]) => a)).toContain('UploadCertificate')
})

test('EdgeOne free cert sync switches host list to eofreecert mode', async () => {
  const calls = [],
    call = (action, payload) =>
      tc3Call(
        'sid',
        'skey',
        TEO_HOST,
        TEO_SERVICE,
        TEO_VER,
        action,
        payload,
        async (_, init) => {
          calls.push([headerVal(init.headers, 'x-tc-action'), JSON.parse(init.body)])
          return resJson({})
        }
      )
  expect(await teoFreeSync(call, 'zone-1', ['A.Example.org.', 'a.example.org'])).toBe(1)
  expect(calls).toEqual([
    [
      'ModifyHostsCertificate',
      {
        ZoneId: 'zone-1',
        Hosts: ['a.example.org'],
        Mode: 'eofreecert'
      }
    ]
  ])
})

test('EdgeOne cleanup preserves bound cert ids and deletes only verified expired ops certs', async () => {
  const deleted = [],
    fetch_impl = async (url, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (url === 'https://' + TEO_HOST + '/') {
        if (action === 'DescribeZones')
          return resJson({
            TotalCount: 1,
            Zones: [{ ZoneId: 'zone-1', ZoneName: 'example.org', Status: 'active' }]
          })
        if (action === 'DescribeAccelerationDomains')
          return resJson({
            TotalCount: 1,
            AccelerationDomains: [
              {
                DomainName: 'a.example.org',
                DomainStatus: 'online',
                Certificate: { List: [{ CertId: 'cert-bound-exp' }] }
              }
            ]
          })
      }
      if (url === 'https://' + SSL_HOST + '/') {
        if (action === 'DescribeCertificates')
          return resJson({
            TotalCount: 4,
            Certificates: [
              {
                CertificateId: 'cert-active',
                Domain: 'example.org',
                Alias: 'ops-example.org',
                Status: 1,
                CertEndTime: FUTURE
              },
              {
                CertificateId: 'cert-bound-exp',
                Domain: 'example.org',
                Alias: 'ops-example.org',
                Status: 3,
                CertEndTime: PAST
              },
              {
                CertificateId: 'cert-del',
                Domain: 'example.org',
                Alias: 'ops-example.org',
                Status: 3,
                CertEndTime: PAST
              },
              {
                CertificateId: 'cert-foreign',
                Domain: 'example.org',
                Alias: 'manual-keep',
                Status: 3,
                CertEndTime: PAST
              }
            ]
          })
        if (action === 'DescribeCertificateDetail')
          return resJson({
            CertificateId: payload.CertificateId,
            Status: 3,
            CertEndTime: PAST,
            DeployedResources: []
          })
        if (action === 'DeleteCertificate') {
          deleted.push(payload.CertificateId)
          return resJson({ DeleteResult: true })
        }
      }
      throw Error('Unexpected request: ' + url + ' ' + action)
    },
    [, cleanup] = teoOpen('sid', 'skey', fetch_impl)
  expect(await cleanup(NOW_MS, new Set(['example.org']))).toEqual([1, 1])
  expect(deleted).toEqual(['cert-del'])
})

test('SSL cleanup aborts deletion when detail check changes and propagates fatal errors', async () => {
  const deleted = [],
    base_certs = [
      {
        CertificateId: 'cert-active',
        Domain: 'example.org',
        Alias: 'ops-example.org',
        Status: 1,
        CertEndTime: FUTURE
      },
      {
        CertificateId: 'cert-changed',
        Domain: 'example.org',
        Alias: 'ops-example.org',
        Status: 3,
        CertEndTime: PAST
      },
      {
        CertificateId: 'cert-inuse',
        Domain: 'example.org',
        Alias: 'ops-example.org',
        Status: 3,
        CertEndTime: PAST
      }
    ],
    [, cleanup] = sslOpen('sid', 'skey', async (_, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (action === 'DescribeCertificates')
        return resJson({ TotalCount: 3, Certificates: base_certs })
      if (action === 'DescribeCertificateDetail') {
        if (payload.CertificateId === 'cert-changed')
          return resJson({ CertificateId: 'cert-changed', Status: 1, CertEndTime: FUTURE })
        return resJson({ CertificateId: payload.CertificateId, Status: 3, CertEndTime: PAST })
      }
      if (action === 'DeleteCertificate') {
        deleted.push(payload.CertificateId)
        return resJson({ Error: { Code: 'FailedOperation.CertificateInUse' } })
      }
      return resJson({})
    })
  expect(await cleanup(NOW_MS, new Set(['example.org']))).toEqual([0, 2])
  expect(deleted).toEqual(['cert-inuse'])

  const [, fail_cleanup] = sslOpen('sid', 'skey', async (_, init) => {
    const action = headerVal(init.headers, 'x-tc-action')
    if (action === 'DescribeCertificates')
      return resJson({ Error: { Code: 'AuthFailure.SignatureFailure' } })
    return resJson({})
  })
  await expect(fail_cleanup(NOW_MS, new Set(['example.org']))).rejects.toThrow()
})

test('sslDeploy invokes DeployCertificateInstance', async () => {
  const calls = [],
    id = await sslDeploy(
      async (action, payload) => {
        calls.push([action, payload])
        return { DeployRecordId: 9001 }
      },
      'cdn',
      ['cdn.example.org'],
      'cert-1'
    )
  expect(id).toBe('9001')
  expect(calls).toEqual([
    [
      'DeployCertificateInstance',
      {
        CertificateId: 'cert-1',
        ResourceType: 'cdn',
        InstanceIdList: ['cdn.example.org'],
        Status: 1
      }
    ]
  ])
})

test('EdgeOne handles multi-zone longest-suffix sync, empty eofreecert upgrade, offline skip, and fail-closed cleanup', async () => {
  const teo_calls = [],
    ssl_calls = [],
    fetch_impl = async (url, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (url === 'https://' + TEO_HOST + '/') {
        teo_calls.push([action, payload])
        if (action === 'DescribeZones')
          return resJson({
            TotalCount: 2,
            Zones: [
              { ZoneId: 'zone-root', ZoneName: 'example.org', Status: 'active' },
              { ZoneId: 'zone-sub', ZoneName: 'sub.example.org', Status: 'active' }
            ]
          })
        if (action === 'DescribeAccelerationDomains') {
          if (payload.ZoneId === 'zone-sub')
            return resJson({
              TotalCount: 3,
              AccelerationDomains: [
                {
                  DomainName: 'app.sub.example.org',
                  DomainStatus: 'online',
                  Certificate: { Mode: 'eofreecert', List: [] }
                },
                {
                  DomainName: 'off.sub.example.org',
                  DomainStatus: 'offline',
                  Certificate: { List: [] }
                },
                {
                  DomainName: 'deep.app.sub.example.org',
                  DomainStatus: 'online',
                  Certificate: { List: [] }
                }
              ]
            })
          return resJson({
            TotalCount: 1,
            AccelerationDomains: [
              {
                DomainName: 'a.example.org',
                DomainStatus: 'online',
                Certificate: { List: [{ CertId: 'cert-root-bound' }] }
              }
            ]
          })
        }
        return resJson({})
      }
      if (url === 'https://' + SSL_HOST + '/') {
        ssl_calls.push([action, payload])
        if (action === 'DescribeCertificates')
          return resJson({ TotalCount: 0, Certificates: [] })
        if (action === 'UploadCertificate')
          return resJson({ CertificateId: 'cert-sub-new' })
      }
      throw Error('Unexpected request: ' + url + ' ' + action)
    },
    [sync, cleanup] = teoOpen('sid', 'skey', fetch_impl)

  // Longest matching zone (zone-sub) is selected; only online single-label match upgrades to sslcert.
  expect(await sync('sub.example.org', leaf, 'KEY')).toEqual([1, 0, 0])
  expect(teo_calls).toContainEqual([
    'ModifyHostsCertificate',
    {
      ZoneId: 'zone-sub',
      Hosts: ['app.sub.example.org'],
      Mode: 'sslcert',
      ServerCertInfo: [{ CertId: 'cert-sub-new' }]
    }
  ])

  // Deduplicates DescribeAccelerationDomains per zone across a.example.org and example.org;
  // aborts without deleting any SSL certs if another domain's zone fails.
  teo_calls.length = 0
  await expect(
    cleanup(NOW_MS, new Set(['example.org', 'a.example.org', 'missing.org']))
  ).rejects.toThrow('EdgeOne zone not found')
  expect(
    teo_calls.filter(([a]) => a === 'DescribeAccelerationDomains').length
  ).toBe(1)
  expect(ssl_calls.map(([a]) => a)).not.toContain('DeleteCertificate')
})

test('EdgeOne prefers active zone over inactive duplicate zone for same ZoneName', async () => {
  const teo_calls = [],
    fetch_impl = async (url, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (url === 'https://' + TEO_HOST + '/') {
        teo_calls.push([action, payload])
        if (action === 'DescribeZones')
          return resJson({
            TotalCount: 2,
            Zones: [
              {
                ZoneId: 'zone-old',
                ZoneName: 'example.org',
                Status: 'paused',
                Paused: true
              },
              {
                ZoneId: 'zone-active',
                ZoneName: 'example.org',
                Status: 'active',
                Paused: false
              }
            ]
          })
        if (action === 'DescribeAccelerationDomains')
          return resJson({
            TotalCount: 1,
            AccelerationDomains: [
              {
                DomainName: 'a.example.org',
                DomainStatus: 'online',
                Certificate: { List: [] }
              }
            ]
          })
        return resJson({})
      }
      if (url === 'https://' + SSL_HOST + '/') {
        if (action === 'DescribeCertificates')
          return resJson({ TotalCount: 0, Certificates: [] })
        if (action === 'UploadCertificate')
          return resJson({ CertificateId: 'cert-new' })
      }
      return resJson({})
    },
    [sync] = teoOpen('sid', 'skey', fetch_impl)
  expect(await sync('example.org', leaf, 'KEY')).toEqual([1, 0, 0])
  expect(teo_calls).toContainEqual([
    'ModifyHostsCertificate',
    {
      ZoneId: 'zone-active',
      Hosts: ['a.example.org'],
      Mode: 'sslcert',
      ServerCertInfo: [{ CertId: 'cert-new' }]
    }
  ])
})

test('EdgeOne upgrades eofreecert host to sslcert even when Certificate.List carries stale CertId', async () => {
  const teo_calls = [],
    fetch_impl = async (url, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (url === 'https://' + TEO_HOST + '/') {
        teo_calls.push([action, payload])
        if (action === 'DescribeZones')
          return resJson({
            TotalCount: 1,
            Zones: [
              { ZoneId: 'zone-active', ZoneName: 'example.org', Status: 'active' }
            ]
          })
        if (action === 'DescribeAccelerationDomains')
          return resJson({
            TotalCount: 1,
            AccelerationDomains: [
              {
                DomainName: 'a.example.org',
                DomainStatus: 'online',
                Certificate: {
                  Mode: 'eofreecert',
                  List: [{ CertId: 'cert-cur' }]
                }
              }
            ]
          })
        return resJson({})
      }
      if (url === 'https://' + SSL_HOST + '/') {
        if (action === 'DescribeCertificateDetail')
          return resJson({
            CertificateId: 'cert-cur',
            CertificatePublicKey: leaf
          })
        if (action === 'DescribeCertificates')
          return resJson({ TotalCount: 0, Certificates: [] })
        if (action === 'UploadCertificate')
          return resJson({ CertificateId: 'cert-new' })
      }
      return resJson({})
    },
    [sync] = teoOpen('sid', 'skey', fetch_impl)
  expect(await sync('example.org', leaf, 'KEY')).toEqual([1, 0, 0])
  expect(teo_calls).toContainEqual([
    'ModifyHostsCertificate',
    {
      ZoneId: 'zone-active',
      Hosts: ['a.example.org'],
      Mode: 'sslcert',
      ServerCertInfo: [{ CertId: 'cert-new' }]
    }
  ])
})

test('sslClean skips DeployedResources, InUse variants, zero active cert, and mid-pagination changes', async () => {
  const deleted = [],
    certs = [
      {
        CertificateId: 'cert-active',
        Domain: 'example.org',
        Alias: 'ops-example.org',
        Status: 1,
        CertEndTime: FUTURE
      },
      {
        CertificateId: 'cert-deployed',
        Domain: 'example.org',
        Alias: 'ops-example.org',
        Status: 3,
        CertEndTime: PAST
      },
      {
        CertificateId: 'cert-inuse-dep',
        Domain: 'example.org',
        Alias: 'ops-example.org',
        Status: 3,
        CertEndTime: PAST
      },
      {
        CertificateId: 'cert-inuse-res',
        Domain: 'example.org',
        Alias: 'ops-example.org',
        Status: 3,
        CertEndTime: PAST
      },
      {
        CertificateId: 'cert-no-active-peer',
        Domain: 'orphan.org',
        Alias: 'ops-orphan.org',
        Status: 3,
        CertEndTime: PAST
      }
    ],
    [, cleanup] = sslOpen('sid', 'skey', async (_, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (action === 'DescribeCertificates')
        return resJson({ TotalCount: certs.length, Certificates: certs })
      if (action === 'DescribeCertificateDetail') {
        if (payload.CertificateId === 'cert-deployed')
          return resJson({
            CertificateId: 'cert-deployed',
            Status: 3,
            CertEndTime: PAST,
            DeployedResources: [{ Type: 'cdn', Count: 1 }]
          })
        return resJson({
          CertificateId: payload.CertificateId,
          Status: 3,
          CertEndTime: PAST,
          DeployedResources: []
        })
      }
      if (action === 'DeleteCertificate') {
        deleted.push(payload.CertificateId)
        if (payload.CertificateId === 'cert-inuse-dep')
          return resJson({
            Error: { Code: 'FailedOperation.CertificateDeployed' }
          })
        return resJson({ Error: { Code: 'ResourceInUse' } })
      }
      return resJson({})
    })
  expect(await cleanup(NOW_MS, new Set(['example.org', 'orphan.org']))).toEqual([
    0, 4
  ])
  expect(deleted).toEqual(['cert-inuse-dep', 'cert-inuse-res'])

  // Mid-pagination TotalCount mutation across >100 certificates must abort before deleting.
  const page1 = Array.from({ length: 100 }, (_, i) => ({
      CertificateId: 'c-' + i,
      Domain: 'example.org',
      Alias: 'ops-example.org',
      Status: i === 0 ? 1 : 3,
      CertEndTime: i === 0 ? FUTURE : PAST
    })),
    [, page_abort_cleanup] = sslOpen('sid', 'skey', async (_, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (action === 'DescribeCertificates') {
        if (payload.Offset === 0)
          return resJson({ TotalCount: 101, Certificates: page1 })
        return resJson({ TotalCount: 100, Certificates: [] })
      }
      if (action === 'DeleteCertificate')
        throw Error('Must not delete after inventory change')
      return resJson({})
    })
  await expect(
    page_abort_cleanup(NOW_MS, new Set(['example.org']))
  ).rejects.toThrow('Incomplete SSL certificate list')
})

test('sslClean aborts deletion when DescribeCertificateDetail mutates Status to non-expired state', async () => {
  const deleted = [],
    [, cleanup] = sslOpen('sid', 'skey', async (_, init) => {
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      if (action === 'DescribeCertificates')
        return resJson({
          TotalCount: 2,
          Certificates: [
            {
              CertificateId: 'cert-active',
              Domain: 'example.org',
              Alias: 'ops-example.org',
              Status: 1,
              CertEndTime: FUTURE
            },
            {
              CertificateId: 'cert-renewing',
              Domain: 'example.org',
              Alias: 'ops-example.org',
              Status: 3,
              CertEndTime: PAST
            }
          ]
        })
      if (action === 'DescribeCertificateDetail')
        return resJson({
          CertificateId: 'cert-renewing',
          Status: 13,
          CertEndTime: PAST,
          DeployedResources: []
        })
      if (action === 'DeleteCertificate') {
        deleted.push(payload.CertificateId)
        return resJson({ DeleteResult: true })
      }
      return resJson({})
    })
  expect(await cleanup(NOW_MS, new Set(['example.org']))).toEqual([0, 1])
  expect(deleted).toEqual([])
})
