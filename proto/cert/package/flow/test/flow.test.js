import { expect, test } from 'bun:test'
import read from '@1-/read'
import { issueTick } from '../src/issue.js'
import { dnsTick } from '../src/dns.js'
import { cdnTick } from '../src/cdn.js'
import { pushTick } from '../src/push.js'
import { alertTick } from '../src/alert.js'
import { cleanupTick } from '../src/cleanup.js'

const leaf = await read(
  import.meta.dirname + '/../../core/test/fixture/leaf.pem'
)

test('issue flow opens order, waits for DNS, prepares key and saves certificate', async () => {
  const calls = [],
    dep_li = [
      async () => ['order-1', 'finalize-1', [['chal-1', 'token-1']]],
      async (name, values) => {
        calls.push(['ready', name, values])
        return true
      },
      async (urls) => calls.push(['trigger', urls]),
      async () => ['ready', 'finalize-1', 'cert-1'],
      async () => ['KEY-PEM', 'CSR-B64'],
      async () => ['valid', 'cert-1'],
      async () => leaf
    ],
    finish_calls = [],
    finish = async (min, results) => {
      finish_calls.push([min, results])
      const first = results[0]
      if (first?.[1] === 2) return [[String(first[0]), true]]
      return []
    },
    domains = [[1, 'example.org']]
  const opened = await issueTick(
    100,
    [['job-1', '1', 0, null, null, false, null]],
    domains,
    dep_li,
    finish
  )
  expect(opened).toEqual([
    ['job-1', 0, 'order-1', 'finalize-1', [['chal-1', 'token-1']]]
  ])
  expect(finish_calls[0][1]).toEqual(opened)

  const waiting = await issueTick(
    101,
    [
      ['job-1', '1', 1, 'order-1', 'finalize-1', false, [['chal-1', 'token-1']]]
    ],
    domains,
    dep_li,
    finish
  )
  expect(waiting).toEqual([['job-1', 1]])
  expect(calls[0]).toEqual([
    'ready',
    '_acme-challenge.example.org',
    ['token-1']
  ])
  expect(calls[1]).toEqual(['trigger', ['chal-1']])

  const prepared = await issueTick(
    102,
    [['job-1', '1', 2, 'order-1', 'finalize-1', false, null]],
    domains,
    dep_li,
    finish
  )
  expect(prepared).toEqual([['job-1', 2, 'KEY-PEM', 'CSR-B64']])
  // The final finish call stores the issued certificate after finalize.
  expect(finish_calls.length).toBe(4)
  expect(finish_calls[3][1][0][1]).toBe(3)
  expect(finish_calls[3][1][0][2]).toBe(leaf)
})

test('issue flow retries finalize with the stored CSR after a crash', async () => {
  const calls = [],
    finish_calls = [],
    dep_li = [
      async () => {
        throw Error('order must not be recreated')
      },
      async () => true,
      async () => {},
      async () => ['ready', 'finalize-1', ''],
      async () => {
        throw Error('key must not be regenerated')
      },
      async (url, csr) => {
        calls.push([url, csr])
        return ['valid', 'cert-1']
      },
      async () => leaf
    ]
  const results = await issueTick(
    103,
    [['job-1', '1', 3, 'order-1', 'finalize-1', true, null, 'CSR-B64']],
    [[1, 'example.org']],
    dep_li,
    async (min, items) => {
      finish_calls.push([min, items])
      return []
    }
  )
  expect(calls).toEqual([['finalize-1', 'CSR-B64']])
  expect(results[0][1]).toBe(3)
  expect(results[0][2]).toBe(leaf)
  expect(finish_calls[0][1]).toEqual(results)
})

test('issue flow maps state failure to backoff result', async () => {
  const calls = []
  const dep_li = [
    async () => {
      throw Error('acme down')
    }
  ]
  const got = await issueTick(
    100,
    [['job-2', '1', 0, null, null, false, null]],
    [[1, 'example.org']],
    dep_li,
    async (min, results) => {
      calls.push(results)
      return []
    }
  )
  expect(got).toEqual([['job-2', 9]])
  expect(calls).toEqual([[['job-2', 9]]])
})

test('DNS flow publishes TXT after ownership commit and reports cleanup', async () => {
  const writes = [],
    owned = [],
    finished = []
  const open_dns = async (domain_id, account_id, name, rr, signal) => {
    expect(signal).toBeDefined()
    return [
      [],
      async (add, drop) => {
        writes.push([add, drop])
        return true
      }
    ]
  }
  const own = async (min, groups) => {
    owned.push(groups)
    return groups.map(([id]) => String(id))
  }
  const finish = async (min, results) => {
    finished.push(results)
    return []
  }
  await dnsTick(
    100,
    [['10', '1', 1, '20', 'example.org', '30', [['11', 'token', null, 130]]]],
    open_dns,
    own,
    finish
  )
  expect(owned.length).toBe(1)
  expect(owned[0][0][2]).toEqual([['11', 130, null, true]])
  expect(writes).toEqual([[['"token"'], []]])
  expect(finished[0][0]).toEqual(['10', '20', 2, []])

  await dnsTick(
    140,
    [['10', '1', 1, '21', 'example.org', '30', [['11', 'token', true, 130]]]],
    async () => [[], async () => true],
    own,
    finish
  )
  expect(finished[1][0]).toEqual(['10', '21', 0, ['11']])
})

test('CDN, push, alert and cleanup flows isolate failures', async () => {
  const cdn_results = []
  await cdnTick(
    1000,
    100,
    102,
    [
      ['9', '8', leaf, 'KEY'],
      ['10', '7', '', '']
    ],
    new Map([
      [
        '8',
        [
          'example.org',
          async (domain, crt) => {
            expect(domain).toBe('example.org')
            expect(crt).toBe(leaf)
          }
        ]
      ]
    ]),
    async (min, lease, results) => cdn_results.push(results)
  )
  expect(cdn_results[0]).toEqual([
    ['9', 0],
    ['10', 2]
  ])

  const pushed = []
  await pushTick(
    [['1', '2', 1, '127.0.0.1:443', 'example.org', leaf, 'KEY']],
    async (kind, endpoint, domain, crt, key) => {
      pushed.push([kind, endpoint, domain, crt, key])
    },
    async () => {},
    100,
    102
  )
  expect(pushed.length).toBe(1)
  expect(pushed[0][0]).toBe(1)

  const alert_results = []
  await alertTick(
    [['1', 'cert.push', 'example.org', 5, 'exhausted', 5, 100]],
    async (id, module) => {
      expect(String(id)).toBe('1')
      expect(module).toBe('cert.push')
    },
    async (min, lease, results) => alert_results.push(results),
    100,
    102
  )
  expect(alert_results[0]).toEqual([['1', 0]])

  const cleaned = await cleanupTick(1000, [
    [async () => [1, 0]],
    [
      async () => {
        throw Error('cleanup failed')
      }
    ]
  ])
  expect(cleaned).toEqual([[0, [1, 0]], [1]])
})

test('SaaS flow encodes hostname state and isolates provider errors', async () => {
  const { saasTick } = await import('../src/saas.js')
  const finished = []
  const rows = [
    ['1', 'example.org', 'a'.repeat(32), null, null],
    ['2', 'bad.example.org', 'b'.repeat(32), null, null]
  ]
  const provider_for = (domain) => async () => {
    if (domain === 'bad.example.org')
      throw Object.assign(Error('denied'), { status: 403 })
    return [
      [0, 0, 1],
      [
        '12345678-1234-1234-1234-123456789abc',
        'active',
        'active',
        500,
        600,
        null
      ],
      'proof-value'
    ]
  }
  const results = await saasTick(
    100,
    105,
    rows,
    provider_for,
    async (min, lease, items) => finished.push(items)
  )
  expect(results[0]).toEqual([
    '1',
    0,
    '12345678123412341234123456789abc',
    2,
    4,
    500,
    600,
    null,
    'proof-value'
  ])
  expect(results[1]).toEqual(['2', 403])
  expect(finished.length).toBe(1)
})

test('cleanup flow reports failures through the optional callback', async () => {
  const failures = []
  const results = await cleanupTick(
    1000,
    [
      [async () => [1, 0]],
      [
        async () => {
          throw Error('cleanup failed')
        }
      ]
    ],
    async (idx, err) => failures.push([idx, err.message])
  )
  expect(results).toEqual([[0, [1, 0]], [1]])
  expect(failures).toEqual([[1, 'cleanup failed']])
  const tolerated = await cleanupTick(
    1000,
    [
      [
        async () => {
          throw Error('x')
        }
      ]
    ],
    async () => {
      throw Error('report failed')
    }
  )
  expect(tolerated).toEqual([[1]])
})
