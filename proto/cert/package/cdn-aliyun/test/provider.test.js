import { expect, test } from 'bun:test'
import read from '@1-/read'
import { open as casOpenProvider } from '../src/cas.js'
import { open as cdnOpenProvider } from '../src/cdn.js'
import { open as esaOpenProvider } from '../src/esa.js'
import esaClean from '../src/esaClean.js'

const leaf = await read(
  import.meta.dirname + '/../../core/test/fixture/leaf.pem'
)

const response = (body, status = 200) => ({
  ok: status >= 200 && status < 300,
  status,
  json: async () => body
})

const actionOf = (init) => {
  const entry = init.headers.find(
    ([key]) => key.toLowerCase() === 'x-acs-action'
  )
  return entry?.[1]
}

const esaCert = (id, status, fp, not_before, not_after) => ({
    Id: id,
    FingerprintSha256: fp.repeat(64),
    Type: 'upload',
    Name: 'ops-example.org',
    Status: status,
    CommonName: 'example.org',
    SAN: '*.example.org',
    NotBefore: not_before,
    NotAfter: not_after
  }),
  esaSiteResponse = (domain) => ({
    Sites: [
      {
        SiteId: 's1',
        SiteName: domain,
        AccessType: 'CNAME',
        Status: 'active'
      }
    ],
    TotalCount: 1
  }),
  casRow = (id, tail) => ({
    CertificateId: id,
    Name: 'ops-example.org-17000000000' + tail,
    CommonName: 'example.org',
    Sans: '*.example.org',
    Upload: true,
    Expired: true
  })

test('Aliyun CDN sync uploads a new certificate to managed hosts', async () => {
  const requests = []
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    requests.push([action, url, init])
    if (action === 'DescribeUserDomains')
      return response({
        Domains: {
          PageData: [
            { DomainName: 'a.example.org', DomainStatus: 'online' },
            { DomainName: 'b.example.org', DomainStatus: 'offline' }
          ]
        },
        TotalCount: 2
      })
    if (action === 'DescribeCdnHttpsDomainList')
      return response({ CertInfos: { CertInfo: [] }, TotalCount: 0 })
    if (action === 'SetCdnDomainSSLCertificate') return response({})
    throw Error('unexpected action ' + action)
  }
  const [sync] = cdnOpenProvider('ak', 'sk', fetch_impl)
  const report = await sync(
    'example.org',
    leaf,
    'PRIVATE KEY',
    new Set(['example.org']),
    1700000000000
  )
  expect(report).toEqual([1, 0, 0])
  const set_req = requests.find(
    ([action]) => action === 'SetCdnDomainSSLCertificate'
  )
  expect(set_req).toBeDefined()
  expect(set_req[1]).toBe('https://cdn.aliyuncs.com/')
  expect(set_req[2].body).toContain('DomainName=a.example.org')
  expect(set_req[2].body).toContain('CertName=ops-a.example.org-1700000000000')
  expect(set_req[2].body).toContain('SSLPri=PRIVATE%20KEY')
})

test('Aliyun CDN sync skips when the current certificate fingerprint matches', async () => {
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    if (action === 'DescribeUserDomains')
      return response({
        Domains: {
          PageData: [{ DomainName: 'a.example.org', DomainStatus: 'online' }]
        },
        TotalCount: 1
      })
    if (action === 'DescribeCdnHttpsDomainList')
      return response({
        CertInfos: {
          CertInfo: [
            {
              DomainName: 'a.example.org',
              CertStatus: 'ok',
              CertName: 'old-cert'
            }
          ]
        },
        TotalCount: 1
      })
    if (action === 'DescribeCdnCertificateDetail')
      return response({ Cert: leaf })
    throw Error('unexpected action ' + action)
  }
  const [sync] = cdnOpenProvider('ak', 'sk', fetch_impl)
  expect(
    await sync(
      'example.org',
      leaf,
      'KEY',
      new Set(['example.org']),
      1700000000000
    )
  ).toEqual([0, 0, 1])
})

test('Aliyun ESA sync uploads upload-type certificate with form body', async () => {
  const requests = []
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    requests.push([action, url, init])
    if (action === 'ListSites')
      return response({
        Sites: [
          {
            SiteId: 'site-1',
            SiteName: 'example.org',
            AccessType: 'CNAME',
            Status: 'active'
          }
        ],
        TotalCount: 1
      })
    if (action === 'ListCertificates')
      return response({ Result: [], TotalCount: 0 })
    if (action === 'SetCertificate') return response({})
    throw Error('unexpected action ' + action)
  }
  const [sync] = esaOpenProvider('ak', 'sk', fetch_impl)
  expect(await sync('example.org', leaf, 'KEY')).toEqual([1, 0, 0])
  const set_req = requests.find(([action]) => action === 'SetCertificate')
  expect(set_req[1]).toBe('https://esa.cn-hangzhou.aliyuncs.com/')
  expect(set_req[2].body).toContain('SiteId=site-1')
  expect(set_req[2].body).toContain('Type=upload')
  expect(set_req[2].body).toContain('Name=ops-example.org')
  expect(
    set_req[2].body.split('&').some((part) => part.startsWith('Id='))
  ).toBe(false)
})

test('ESA cleanup keeps current and deletes confirmed expired candidate', async () => {
  const now_ms = Date.UTC(2027, 0, 1),
    calls = []
  const cert = (
    id,
    status,
    not_before,
    not_after,
    name = 'ops-example.org'
  ) => ({
    Id: id,
    FingerprintSha256: 'a'.repeat(64).replace(/a/g, id === 'cur' ? 'b' : 'c'),
    Type: 'upload',
    Name: name,
    Status: status,
    CommonName: 'example.org',
    SAN: '*.example.org',
    NotBefore: not_before,
    NotAfter: not_after
  })
  const rows = [
    cert('cur', 'OK', '2026-01-01T00:00:00Z', '2027-06-01T00:00:00Z'),
    cert('old', 'Expired', '2025-01-01T00:00:00Z', '2026-01-01T00:00:00Z')
  ]
  const call = async (action, params) => {
    calls.push([action, params])
    if (action === 'ListSites')
      return {
        Sites: [
          {
            SiteId: 's1',
            SiteName: 'example.org',
            AccessType: 'CNAME',
            Status: 'active'
          }
        ],
        TotalCount: 1
      }
    if (action === 'ListCertificates')
      return {
        Result: rows,
        TotalCount: rows.length,
        PageNumber: 1,
        PageSize: 20,
        SiteId: 's1'
      }
    if (action === 'GetCertificate') {
      const id = params.find(([k]) => k === 'Id')[1]
      return { SiteId: 's1', Result: rows.find((row) => row.Id === id) }
    }
    if (action === 'DeleteCertificate') {
      const id = params.find(([k]) => k === 'Id')[1]
      const idx = rows.findIndex((row) => row.Id === id)
      rows.splice(idx, 1)
      return {}
    }
    throw Error('unexpected action ' + action)
  }
  const report = await esaClean(call, now_ms, 'example.org')
  expect(report).toEqual([1, 0])
  expect(calls.some(([action]) => action === 'DeleteCertificate')).toBe(true)
})

test('ESA cleanup rejects ambiguous ready certificates without deleting', async () => {
  const now_ms = Date.UTC(2027, 0, 1),
    calls = [],
    rows = [
      esaCert(
        'cur-1',
        'OK',
        'a',
        '2026-01-01T00:00:00Z',
        '2027-06-01T00:00:00Z'
      ),
      esaCert(
        'cur-2',
        'OK',
        'b',
        '2026-01-01T00:00:00Z',
        '2027-06-01T00:00:00Z'
      ),
      esaCert(
        'old',
        'Expired',
        'c',
        '2025-01-01T00:00:00Z',
        '2026-01-01T00:00:00Z'
      )
    ],
    call = async (action) => {
      calls.push(action)
      if (action === 'ListSites') return esaSiteResponse('example.org')
      if (action === 'ListCertificates')
        return {
          Result: rows,
          TotalCount: rows.length,
          PageNumber: 1,
          PageSize: 20,
          SiteId: 's1'
        }
      throw Error('unexpected action ' + action)
    }
  await expect(esaClean(call, now_ms, 'example.org')).rejects.toThrow(
    'Ambiguous ESA certificate'
  )
  expect(calls.includes('DeleteCertificate')).toBe(false)
})

test('ESA provider cleanup propagates account failure after all domains', async () => {
  const actions = [],
    fetch_impl = async (url, init) => {
      const action = actionOf(init)
      actions.push(action)
      if (action === 'ListSites') return response({ Code: 'Forbidden' }, 403)
      throw Error('unexpected action ' + action)
    },
    [, cleanup] = esaOpenProvider('ak', 'sk', fetch_impl)
  await expect(
    cleanup(Date.UTC(2027, 0, 1), new Set(['a.example.org', 'b.example.org']))
  ).rejects.toThrow('Aliyun ListSites failed (403): Forbidden')
  expect(actions.filter((item) => item === 'ListSites').length).toBe(2)
})

test('ESA cleanup aborts when certificates change after listing', async () => {
  const now_ms = Date.UTC(2027, 0, 1),
    run = async (changed_id) => {
      const calls = [],
        rows = [
          esaCert(
            'cur',
            'OK',
            'a',
            '2026-01-01T00:00:00Z',
            '2027-06-01T00:00:00Z'
          ),
          esaCert(
            'old',
            'Expired',
            'b',
            '2025-01-01T00:00:00Z',
            '2026-01-01T00:00:00Z'
          )
        ],
        call = async (action, params) => {
          calls.push([action, params])
          if (action === 'ListSites') return esaSiteResponse('example.org')
          if (action === 'ListCertificates')
            return {
              Result: rows,
              TotalCount: rows.length,
              PageNumber: 1,
              PageSize: 20,
              SiteId: 's1'
            }
          if (action === 'GetCertificate') {
            const id = params.find(([key]) => key === 'Id')[1],
              row = rows.find((item) => item.Id === id),
              result =
                id === changed_id
                  ? { ...row, FingerprintSha256: 'c'.repeat(64) }
                  : row
            return { SiteId: 's1', Result: result }
          }
          throw Error('unexpected action ' + action)
        }
      const report = await esaClean(call, now_ms, 'example.org')
      expect(report).toEqual([0, 1])
      expect(calls.some(([action]) => action === 'DeleteCertificate')).toBe(
        false
      )
    }
  await run('cur')
  await run('old')
})

test('CAS cleanup ignores bound certificates and keeps CertInUse', async () => {
  const delete_li = [],
    fetch_impl = async (url, init) => {
      const action = actionOf(init)
      if (action === 'ListUserCertificateOrder')
        return response({
          CertificateOrderList: [
            casRow(100, '00'),
            casRow(200, '01'),
            casRow(300, '02'),
            casRow(400, '03')
          ],
          TotalCount: 4
        })
      if (action === 'ListCloudResources')
        return response({ Data: [{ CertId: 100 }], Total: 1 })
      if (action === 'DescribeCdnHttpsDomainList')
        return response({
          CertInfos: {
            CertInfo: [
              {
                DomainName: 'example.org',
                CertStatus: 'ok',
                CertName: 'ops-example.org-1700000000001'
              }
            ]
          },
          TotalCount: 1
        })
      if (action === 'DeleteUserCertificate') {
        const cert_id = new URLSearchParams(init.body).get('CertId')
        delete_li.push(cert_id)
        if (cert_id === '400') return response({ Code: 'CertInUse' }, 400)
        return response({})
      }
      throw Error('unexpected action ' + action)
    },
    [, cleanup] = casOpenProvider('ak', 'sk', fetch_impl)
  expect(await cleanup(0, new Set(['example.org']))).toEqual([1, 1])
  expect(delete_li).toEqual(['300', '400'])
})

test('CAS cleanup throws on fatal API failure', async () => {
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    if (action === 'ListUserCertificateOrder')
      return response({
        CertificateOrderList: [casRow(300, '02')],
        TotalCount: 1
      })
    if (action === 'ListCloudResources') return response({ Data: [], Total: 0 })
    if (action === 'DescribeCdnHttpsDomainList')
      return response({ CertInfos: { CertInfo: [] }, TotalCount: 0 })
    if (action === 'DeleteUserCertificate')
      return response({ Code: 'InternalError' }, 500)
    throw Error('unexpected action ' + action)
  }
  const [, cleanup] = casOpenProvider('ak', 'sk', fetch_impl)
  await expect(cleanup(0, new Set(['example.org']))).rejects.toThrow(
    'Aliyun DeleteUserCertificate failed (500): InternalError'
  )
})
