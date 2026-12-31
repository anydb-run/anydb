import { expect, test } from 'bun:test'
import { open as saasOpen } from '../src/saas.js'
import { MIN_PER_DAY } from '@anydb/cert-core/time'

const hostnameRow = (overrides = {}) => ({
  id: '12345678-1234-1234-1234-123456789abc',
  hostname: 'example.org',
  status: 'active',
  ssl: {
    status: 'pending_validation',
    method: 'http',
    expires_on: '2027-01-01T00:00:00Z',
    validity_days: 90
  },
  ...overrides
})

test('Cloudflare SaaS provider creates missing custom hostname and reports status', async () => {
  const calls = []
  const zone = async (path, method, body) => {
    calls.push([path, method, body])
    if (path.startsWith('custom_hostnames?')) return []
    if (method === 'POST')
      return {
        id: '12345678-1234-1234-1234-123456789abc',
        status: 'pending',
        ssl: {
          status: 'pending_validation',
          method: 'http',
          expires_on: '2027-01-01T00:00:00Z',
          validity_days: 90
        },
        ownership_verification: {
          type: 'txt',
          name: '_cf-custom-hostname.example.org',
          value: 'proof-value'
        }
      }
    throw Error('unexpected call')
  }
  const sync = saasOpen(zone),
    result = await sync('example.org', 100, null, null)
  expect(result[0]).toEqual([1, 0, 0])
  expect(result[1][0]).toBe('12345678-1234-1234-1234-123456789abc')
  expect(result[2]).toBe('proof-value')
  expect(
    calls.some(
      ([path, method]) => path === 'custom_hostnames' && method === 'POST'
    )
  ).toBe(true)
})

test('Cloudflare SaaS refresh PATCH respects the daily validation interval', async () => {
  for (const status of ['pending_validation', 'validation_timed_out']) {
    const row = hostnameRow({
        ssl: { status, method: 'http', validity_days: 90 }
      }),
      patches = []
    const zone = async (path, method, body) => {
      if (path.startsWith('custom_hostnames?')) return [row]
      if (method === 'PATCH') {
        patches.push(body)
        return row
      }
      throw Error('unexpected call ' + path + ' ' + method)
    }
    const sync = saasOpen(zone)
    // The first observation has no stored validation time and refreshes once.
    const first = await sync('example.org', 100, row.id, null)
    expect(patches.length).toBe(1)
    expect(patches[0].ssl).toEqual({ type: 'dv', method: 'http' })
    expect(first[0]).toEqual([1, 0, 0])
    expect(first[1][5]).toBe(100)
    // Within the same UTC day the stored validation time suppresses refresh.
    const within = await sync('example.org', 100 + MIN_PER_DAY - 1, row.id, 100)
    expect(patches.length).toBe(1)
    expect(within[0]).toEqual([0, 0, 1])
    expect(within[1][5]).toBe(100)
    // Once a full day has passed the worker refreshes validation again.
    const due = await sync('example.org', 100 + MIN_PER_DAY, row.id, 100)
    expect(patches.length).toBe(2)
    expect(due[0]).toEqual([1, 0, 0])
    expect(due[1][5]).toBe(100 + MIN_PER_DAY)
  }
})

test('Cloudflare SaaS active hostname with active ssl drops ownership verification', async () => {
  const row = hostnameRow({
      ssl: {
        status: 'active',
        method: 'http',
        expires_on: '2027-01-01T00:00:00Z',
        validity_days: 90
      },
      ownership_verification: {
        type: 'txt',
        name: '_cf-custom-hostname.example.org',
        value: 'proof-value'
      }
    }),
    calls = []
  const zone = async (path, method) => {
    calls.push([path, method])
    if (path.startsWith('custom_hostnames?')) return [row]
    throw Error('unexpected call ' + path + ' ' + method)
  }
  const result = await saasOpen(zone)('example.org', 100, row.id, 100)
  expect(result[0]).toEqual([0, 0, 1])
  expect(result[1][1]).toBe('active')
  expect(result[1][2]).toBe('active')
  expect(result[1][3]).toBeGreaterThan(100)
  expect(result[2]).toBe(null)
  expect(
    calls.some(([, method]) => method === 'PATCH' || method === 'POST')
  ).toBe(false)
})

test('Cloudflare SaaS rejects retained custom origin and full hostname quota', async () => {
  const custom_zone = async (path) => {
    if (path.startsWith('custom_hostnames?'))
      return [hostnameRow({ custom_origin_server: 'origin.example.net' })]
    throw Error('unexpected call ' + path)
  }
  await expect(
    saasOpen(custom_zone)('example.org', 100, null, null)
  ).rejects.toThrow('Preserving custom origin')
  const full_zone = async (path) => {
    if (path === 'custom_hostnames?hostname=example.org') return []
    if (path === 'custom_hostnames?per_page=100')
      return Array.from({ length: 100 }, (_, index) => ({
        hostname: 'h' + index + '.example.org'
      }))
    throw Error('unexpected call ' + path)
  }
  await expect(
    saasOpen(full_zone)('example.org', 100, null, null)
  ).rejects.toThrow('Check free custom hostname quota')
})
