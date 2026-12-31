import { expect, test } from 'bun:test'
import {
  ALIYUN_DNS_HOST,
  ALIYUN_DNS_VER,
  aliyunDnsOpen
} from '../src/challenge.js'

const response = (body, status = 200) => ({
    ok: status >= 200 && status < 300,
    status,
    json: async () => body
  }),
  actionOf = (init) =>
    init.headers.find(([key]) => key.toLowerCase() === 'x-acs-action')?.[1],
  versionOf = (init) =>
    init.headers.find(([key]) => key.toLowerCase() === 'x-acs-version')?.[1],
  paramsOf = (init) => Object.fromEntries(new URLSearchParams(init.body ?? '')),
  record = (overrides = {}) => ({
    RecordId: '1',
    RR: '_acme-challenge',
    Type: 'TXT',
    Value: '',
    TTL: 600,
    Status: 'ENABLE',
    Line: 'default',
    ...overrides
  })

test('Aliyun DNS challenge reads existing TXT and adds a missing value', async () => {
  const calls = [],
    signal = new AbortController().signal
  let rows = [record({ Value: 'old-token' })]
  const fetch_impl = async (url, init) => {
    expect(url).toBe('https://' + ALIYUN_DNS_HOST + '/')
    expect(versionOf(init)).toBe(ALIYUN_DNS_VER)
    expect(init.signal).toBe(signal)
    const action = actionOf(init),
      params = paramsOf(init)
    calls.push([action, params])
    if (action === 'DescribeDomainRecords')
      return response({
        TotalCount: rows.length,
        DomainRecords: { Record: rows }
      })
    if (action === 'AddDomainRecord') {
      rows = [
        ...rows,
        record({ RecordId: '2', RR: params.RR, Value: params.Value })
      ]
      return response({ RecordId: '2' })
    }
    throw Error('unexpected action ' + action)
  }
  const challenge = aliyunDnsOpen('ak', 'sk', ALIYUN_DNS_HOST, fetch_impl),
    [existing, write] = await challenge(
      'Example.ORG.',
      '_acme-challenge',
      signal
    )
  expect(existing).toEqual(['"old-token"'])
  expect(calls[0][1]).toEqual({
    DomainName: 'example.org',
    RRKeyWord: '_acme-challenge',
    PageNumber: '1',
    PageSize: '100'
  })
  expect(await write(['"new-token"'], [])).toBe(true)
  expect(calls[1]).toEqual([
    'AddDomainRecord',
    {
      DomainName: 'example.org',
      RR: '_acme-challenge',
      Type: 'TXT',
      Value: 'new-token',
      TTL: '600'
    }
  ])
  const [existing2, write2] = await challenge(
    'example.org',
    '_acme-challenge',
    signal
  )
  expect(existing2).toEqual(['"old-token"', '"new-token"'])
  expect(await write2(['"new-token"'], [])).toBe(false)
  expect(calls.map(([action]) => action)).toEqual([
    'DescribeDomainRecords',
    'AddDomainRecord',
    'DescribeDomainRecords'
  ])
})

test('Aliyun DNS challenge ignores other RR names and rejects missing record lists', async () => {
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    if (action !== 'DescribeDomainRecords')
      throw Error('unexpected action ' + action)
    return response({
      TotalCount: 3,
      DomainRecords: {
        Record: [
          record({ RecordId: '41', Value: 'token' }),
          record({ RecordId: '42', RR: 'sub._acme-challenge', Value: 'other' }),
          record({
            RecordId: '43',
            RR: 'sub._acme-challenge',
            Type: 'CNAME',
            Value: 'target.example.net'
          })
        ]
      }
    })
  }
  const challenge = aliyunDnsOpen('ak', 'sk', ALIYUN_DNS_HOST, fetch_impl),
    [existing] = await challenge('example.org', '_acme-challenge')
  expect(existing).toEqual(['"token"'])
  const empty_impl = async () => response({ TotalCount: 0 })
  await expect(
    aliyunDnsOpen('ak', 'sk', ALIYUN_DNS_HOST, empty_impl)(
      'example.org',
      '_acme-challenge'
    )
  ).rejects.toThrow('Incomplete or pending DNS response')
})

test('Aliyun DNS challenge keeps unchanged values without calling the API', async () => {
  const calls = []
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    calls.push(action)
    if (action === 'DescribeDomainRecords')
      return response({
        TotalCount: 1,
        DomainRecords: { Record: [record({ Value: '"token"' })] }
      })
    throw Error('unexpected action ' + action)
  }
  const challenge = aliyunDnsOpen('ak', 'sk', ALIYUN_DNS_HOST, fetch_impl),
    [existing, write] = await challenge('example.org', '_acme-challenge')
  expect(existing).toEqual(['"token"'])
  expect(await write(['"token"'], [])).toBe(false)
  expect(calls).toEqual(['DescribeDomainRecords'])
})

test('Aliyun DNS challenge deletes dropped TXT records by record id', async () => {
  const calls = []
  const fetch_impl = async (url, init) => {
    const action = actionOf(init),
      params = paramsOf(init)
    calls.push([action, params])
    if (action === 'DescribeDomainRecords')
      return response({
        TotalCount: 2,
        DomainRecords: {
          Record: [
            record({ RecordId: '11', Value: 'old-token' }),
            record({ RecordId: '12', Value: 'keep-token' })
          ]
        }
      })
    if (action === 'DeleteDomainRecord') return response({})
    throw Error('unexpected action ' + action)
  }
  const challenge = aliyunDnsOpen('ak', 'sk', ALIYUN_DNS_HOST, fetch_impl),
    [existing, write] = await challenge('example.org', '_acme-challenge')
  expect(existing).toEqual(['"old-token"', '"keep-token"'])
  expect(await write([], ['"old-token"'])).toBe(true)
  expect(calls[1]).toEqual(['DeleteDomainRecord', { RecordId: '11' }])
})

test('Aliyun DNS challenge tolerates DomainRecordDuplicate on add', async () => {
  const fetch_impl = async (url, init) => {
    const action = actionOf(init)
    if (action === 'DescribeDomainRecords')
      return response({ TotalCount: 0, DomainRecords: { Record: [] } })
    if (action === 'AddDomainRecord')
      return response({ Code: 'DomainRecordDuplicate' }, 400)
    throw Error('unexpected action ' + action)
  }
  const challenge = aliyunDnsOpen('ak', 'sk', ALIYUN_DNS_HOST, fetch_impl),
    [existing, write] = await challenge('example.org', '_acme-challenge')
  expect(existing).toEqual([])
  expect(await write(['"token"'], [])).toBe(false)
})

test('Aliyun DNS challenge rejects ambiguous, disabled and non-default records', async () => {
  const open_with = (rows, total = rows.length) => {
      const fetch_impl = async (url, init) => {
        const action = actionOf(init)
        if (action === 'DescribeDomainRecords')
          return response({ TotalCount: total, DomainRecords: { Record: rows } })
        throw Error('unexpected action ' + action)
      }
      return aliyunDnsOpen('ak', 'sk', ALIYUN_DNS_HOST, fetch_impl)
    },
    run = (rows, total) =>
      open_with(rows, total)('example.org', '_acme-challenge')
  await expect(
    run([record({ RecordId: '31', Type: 'CNAME', Value: 'target.example.net' })])
  ).rejects.toThrow('Ambiguous DNS challenge record')
  await expect(run([record({ Status: 'DISABLE', Value: 'token' })])).rejects.toThrow(
    'Incomplete or pending DNS response'
  )
  await expect(run([record({ Line: 'telecom', Value: 'token' })])).rejects.toThrow(
    'Incomplete or pending DNS response'
  )
  await expect(run([record({ Value: 'token' })], 2)).rejects.toThrow(
    'Incomplete or pending DNS response'
  )
})

test('Aliyun DNS challenge rejects incomplete pagination', async () => {
  const page_rows = (count, offset) =>
    Array.from({ length: count }, (_, index) =>
      record({ RecordId: String(offset + index), Value: 'token-' + (offset + index) })
    )
  const open_with = (pages) => {
      const fetch_impl = async (url, init) => {
        const action = actionOf(init),
          params = paramsOf(init)
        if (action !== 'DescribeDomainRecords')
          throw Error('unexpected action ' + action)
        const page = Number(params.PageNumber),
          rows = pages[page - 1] ?? []
        return response({
          TotalCount: 150,
          DomainRecords: { Record: rows }
        })
      }
      return aliyunDnsOpen('ak', 'sk', ALIYUN_DNS_HOST, fetch_impl)
    },
    run = (pages) => open_with(pages)('example.org', '_acme-challenge')
  await expect(run([page_rows(100, 0), page_rows(40, 100)])).rejects.toThrow(
    'Incomplete or pending DNS response'
  )
  await expect(run([page_rows(100, 0)])).rejects.toThrow(
    'Incomplete or pending DNS response'
  )
  const challenge = open_with([page_rows(100, 0), page_rows(50, 100)]),
    [existing] = await challenge('example.org', '_acme-challenge')
  expect(existing.length).toBe(150)
})
