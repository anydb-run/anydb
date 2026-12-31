import { expect, test } from 'bun:test'
import { huaweiDnsOpen } from '../src/challenge.js'

const response = (body, status = 200) => ({
  ok: status >= 200 && status < 300,
  status,
  text: async () => JSON.stringify(body)
})

test('Huawei DNS challenge reads TXT and writes desired record set', async () => {
  const writes = []
  let current = []
  const fetch_impl = async (url, init) => {
    const method = init.method
    if (url.includes('/v2/zones?'))
      return response({ zones: [{ id: 'zone-1', name: 'example.org.' }] })
    if (method === 'GET' && url.includes('/recordsets'))
      return response({
        recordsets: current.length
          ? [
              {
                id: 'rs-1',
                name: '_acme-challenge.example.org.',
                type: 'TXT',
                status: 'ACTIVE',
                records: current,
                ttl: 60
              }
            ]
          : [],
        metadata: { total_count: current.length ? 1 : 0 }
      })
    if (method === 'GET') throw Error('unexpected GET ' + url)
    const body = JSON.parse(init.body)
    writes.push([method, body])
    current = body.records
    return response({ id: 'rs-1' })
  }
  const challenge = huaweiDnsOpen(
    'ak',
    'sk',
    'https://dns.myhuaweicloud.com',
    fetch_impl
  )
  const [existing, write] = await challenge('example.org', '_acme-challenge')
  expect(existing).toEqual([])
  expect(await write(['"token"'], [])).toBe(true)
  expect(writes[0][0]).toBe('POST')
  expect(writes[0][1].records).toEqual(['"token"'])
  const [existing2] = await challenge('example.org', '_acme-challenge')
  expect(existing2).toEqual(['"token"'])
})

test('Huawei DNS challenge deletes the record set when the last TXT value is dropped', async () => {
  const calls = []
  const fetch_impl = async (url, init) => {
    const method = init.method
    calls.push([method, url, init.body])
    if (url.includes('/v2/zones?'))
      return response({ zones: [{ id: 'zone-1', name: 'example.org.' }] })
    if (method === 'GET' && url.includes('/recordsets'))
      return response({
        recordsets: [
          {
            id: 'rs-1',
            name: '_acme-challenge.example.org.',
            type: 'TXT',
            status: 'ACTIVE',
            records: ['"old-token"'],
            ttl: 60
          }
        ],
        metadata: { total_count: 1 }
      })
    if (method === 'DELETE') return response({ id: 'rs-1' })
    throw Error('unexpected request ' + method + ' ' + url)
  }
  const challenge = huaweiDnsOpen(
      'ak',
      'sk',
      'https://dns.myhuaweicloud.com',
      fetch_impl
    ),
    [existing, write] = await challenge('example.org', '_acme-challenge')
  expect(existing).toEqual(['"old-token"'])
  expect(await write([], ['"old-token"'])).toBe(true)
  const removed = calls.find(([method]) => method === 'DELETE')
  expect(removed?.[1]).toBe(
    'https://dns.myhuaweicloud.com/v2/zones/zone-1/recordsets/rs-1'
  )
  expect(removed?.[2]).toBeUndefined()
})

test('Huawei DNS challenge rejects ambiguous and pending record sets', async () => {
  const txt_row = (overrides = {}) => ({
      id: 'rs-1',
      name: '_acme-challenge.example.org.',
      type: 'TXT',
      status: 'ACTIVE',
      records: ['"token"'],
      ttl: 60,
      ...overrides
    }),
    open_with = (recordsets, metadata = { total_count: recordsets.length }) => {
      const fetch_impl = async (url, init) => {
        if (url.includes('/v2/zones?'))
          return response({ zones: [{ id: 'zone-1', name: 'example.org.' }] })
        if (init.method === 'GET' && url.includes('/recordsets'))
          return response({ recordsets, metadata })
        throw Error('unexpected request ' + init.method + ' ' + url)
      }
      return huaweiDnsOpen(
        'ak',
        'sk',
        'https://dns.myhuaweicloud.com',
        fetch_impl
      )
    }
  await expect(
    open_with([txt_row(), txt_row({ id: 'rs-2' })])(
      'example.org',
      '_acme-challenge'
    )
  ).rejects.toThrow('Ambiguous DNS challenge record')
  await expect(
    open_with([txt_row({ id: 'rs-3', type: 'CNAME' })])(
      'example.org',
      '_acme-challenge'
    )
  ).rejects.toThrow('Ambiguous DNS challenge record')
  await expect(
    open_with([txt_row({ weight: 2 })])('example.org', '_acme-challenge')
  ).rejects.toThrow('Ambiguous DNS challenge record')
  await expect(
    open_with([txt_row({ status: 'PENDING' })])(
      'example.org',
      '_acme-challenge'
    )
  ).rejects.toThrow('Incomplete or pending DNS response')
  await expect(
    open_with([txt_row()], { total_count: 2 })(
      'example.org',
      '_acme-challenge'
    )
  ).rejects.toThrow('Incomplete or pending DNS response')
})
