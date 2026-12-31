import { expect, test } from 'bun:test'
import {
  TENCENT_DNS_HOST,
  TENCENT_DNS_VER,
  tencentDnsOpen
} from '../src/challenge.js'

const resJson = (body, status = 200) => ({
    ok: status >= 200 && status < 300,
    status,
    text: async () => JSON.stringify({ Response: body })
  }),
  headerVal = (headers, name) =>
    headers.find(([k]) => k.toLowerCase() === name.toLowerCase())?.[1]

test('Tencent DNS challenge reads TXT, skips unchanged, adds missing and drops stale records', async () => {
  const call_li = [],
    fetch_impl = async (url, init) => {
      expect(url).toBe('https://' + TENCENT_DNS_HOST + '/')
      expect(headerVal(init.headers, 'x-tc-version')).toBe(TENCENT_DNS_VER)
      expect(headerVal(init.headers, 'authorization')).toContain(
        'TC3-HMAC-SHA256 Credential=sid/'
      )
      const action = headerVal(init.headers, 'x-tc-action'),
        payload = JSON.parse(init.body)
      call_li.push([action, payload])
      if (action === 'DescribeRecordList') {
        return resJson({
          RecordCountInfo: { TotalCount: 2 },
          RecordList: [
            {
              RecordId: 11,
              Name: '_acme-challenge',
              Type: 'TXT',
              Line: '默认',
              Status: 'ENABLE',
              Value: 'old-token'
            },
            {
              RecordId: 12,
              Name: '_acme-challenge',
              Type: 'TXT',
              Line: '默认',
              Status: 'ENABLE',
              Value: 'keep-token'
            }
          ]
        })
      }
      return resJson({ RecordId: 13 })
    },
    challenge = tencentDnsOpen('sid', 'skey', TENCENT_DNS_HOST, fetch_impl),
    [existing, write] = await challenge('Example.ORG.', '_acme-challenge')
  expect(existing).toEqual(['"old-token"', '"keep-token"'])
  expect(
    await write(['"keep-token"', '"new-token"'], ['"old-token"'])
  ).toBe(true)
  expect(call_li).toEqual([
    [
      'DescribeRecordList',
      {
        Domain: 'example.org',
        Subdomain: '_acme-challenge',
        Offset: 0,
        Limit: 100
      }
    ],
    [
      'DeleteRecord',
      {
        Domain: 'example.org',
        RecordId: 11
      }
    ],
    [
      'CreateRecord',
      {
        Domain: 'example.org',
        SubDomain: '_acme-challenge',
        RecordType: 'TXT',
        RecordLine: '默认',
        Value: 'new-token',
        TTL: 600
      }
    ]
  ])
})

test('Tencent DNS handles empty NoDataOfRecord, duplicate creation, and unchanged state', async () => {
  let mode = 'empty'
  const call_li = [],
    fetch_impl = async (_, init) => {
      const action = headerVal(init.headers, 'x-tc-action')
      call_li.push(action)
      if (action === 'DescribeRecordList') {
        if (mode === 'empty')
          return resJson({ Error: { Code: 'ResourceNotFound.NoDataOfRecord' } })
        return resJson({
          RecordCountInfo: { TotalCount: 1 },
          RecordList: [
            {
              RecordId: 21,
              Name: '_acme-challenge',
              Type: 'TXT',
              Line: '默认',
              Status: 'ENABLE',
              Value: 'same-token'
            }
          ]
        })
      }
      if (action === 'CreateRecord')
        return resJson({ Error: { Code: 'InvalidParameterValue.RecordExist' } })
      return resJson({})
    },
    challenge = tencentDnsOpen('sid', 'skey', TENCENT_DNS_HOST, fetch_impl)
  const [empty_rows, write_empty] = await challenge(
    'example.org',
    '_acme-challenge'
  )
  expect(empty_rows).toEqual([])
  expect(await write_empty(['"tok"'], [])).toBe(false)
  mode = 'present'
  const [same_rows, write_same] = await challenge(
    'example.org',
    '_acme-challenge'
  )
  expect(same_rows).toEqual(['"same-token"'])
  expect(await write_same(['"same-token"'], [])).toBe(false)
  expect(call_li).toEqual([
    'DescribeRecordList',
    'CreateRecord',
    'DescribeRecordList'
  ])
})

test('Tencent DNS rejects ambiguous, disabled, non-default line, and incomplete pagination', async () => {
  const cases = [
    {
      RecordCountInfo: { TotalCount: 1 },
      RecordList: [
        {
          RecordId: 1,
          Name: '_acme-challenge',
          Type: 'CNAME',
          Line: '默认',
          Status: 'ENABLE',
          Value: 'target.example.'
        }
      ]
    },
    {
      RecordCountInfo: { TotalCount: 1 },
      RecordList: [
        {
          RecordId: 2,
          Name: '_acme-challenge',
          Type: 'TXT',
          Line: '默认',
          Status: 'DISABLE',
          Value: 'tok'
        }
      ]
    },
    {
      RecordCountInfo: { TotalCount: 1 },
      RecordList: [
        {
          RecordId: 3,
          Name: '_acme-challenge',
          Type: 'TXT',
          Line: '电信',
          Status: 'ENABLE',
          Value: 'tok'
        }
      ]
    },
    {
      RecordCountInfo: { TotalCount: 2 },
      RecordList: [
        {
          RecordId: 4,
          Name: '_acme-challenge',
          Type: 'TXT',
          Line: '默认',
          Status: 'ENABLE',
          Value: 'tok'
        }
      ]
    }
  ]
  for (const body of cases) {
    const challenge = tencentDnsOpen(
      'sid',
      'skey',
      TENCENT_DNS_HOST,
      async () => resJson(body)
    )
    await expect(challenge('example.org', '_acme-challenge')).rejects.toThrow()
  }
})

test('Tencent DNS rejects mid-pagination NoDataOfRecord, handles FailedOperation.RecordExist, and filters unrelated records', async () => {
  // Page 1 returns 100 rows out of TotalCount=101, then page 2 returns NoDataOfRecord.
  const page1 = Array.from({ length: 100 }, (_, i) => ({
      RecordId: i + 1,
      Name: 'other-' + i,
      Type: 'A',
      Line: '默认',
      Status: 'ENABLE',
      Value: '1.2.3.4'
    })),
    mid_page_fail = tencentDnsOpen(
      'sid',
      'skey',
      TENCENT_DNS_HOST,
      async (_, init) => {
        const payload = JSON.parse(init.body)
        if (payload.Offset === 0)
          return resJson({
            RecordCountInfo: { TotalCount: 101 },
            RecordList: page1
          })
        return resJson({ Error: { Code: 'ResourceNotFound.NoDataOfRecord' } })
      }
    )
  await expect(
    mid_page_fail('example.org', '_acme-challenge')
  ).rejects.toThrow()

  // Unrelated Name records are ignored; duplicate TXT rows drop together; FailedOperation.RecordExist is idempotent;
  // long >255-byte TXT values split on read and unquote on write.
  const long_tok = 'a'.repeat(260),
    split_tok = '"' + 'a'.repeat(255) + '" "' + 'a'.repeat(5) + '"',
    calls = [],
    mixed_challenge = tencentDnsOpen(
      'sid',
      'skey',
      TENCENT_DNS_HOST,
      async (_, init) => {
        const action = headerVal(init.headers, 'x-tc-action'),
          payload = JSON.parse(init.body)
        calls.push([action, payload])
        if (action === 'DescribeRecordList')
          return resJson({
            RecordCountInfo: { TotalCount: 4 },
            RecordList: [
              {
                RecordId: 10,
                Name: 'www',
                Type: 'A',
                Line: '默认',
                Status: 'ENABLE',
                Value: '1.2.3.4'
              },
              {
                RecordId: 11,
                Name: '_ACME-CHALLENGE',
                Type: 'TXT',
                Line: '默认',
                Status: 'ENABLE',
                Value: 'dup-old'
              },
              {
                RecordId: 12,
                Name: '_acme-challenge',
                Type: 'TXT',
                Line: '默认',
                Status: 'ENABLE',
                Value: 'dup-old'
              },
              {
                RecordId: 13,
                Name: '_acme-challenge',
                Type: 'TXT',
                Line: '默认',
                Status: 'ENABLE',
                Value: split_tok
              }
            ]
          })
        if (action === 'CreateRecord')
          return resJson({ Error: { Code: 'FailedOperation.RecordExist' } })
        return resJson({})
      }
    ),
    [existing, write] = await mixed_challenge('example.org', '_acme-challenge')
  expect(existing).toEqual(['"dup-old"', split_tok])
  // Deleting both duplicate rows returns changed=true even when CreateRecord hits FailedOperation.RecordExist.
  expect(
    await write([split_tok, '"' + long_tok + '-new"'], ['"dup-old"'])
  ).toBe(true)
  expect(calls.slice(1)).toEqual([
    ['DeleteRecord', { Domain: 'example.org', RecordId: 11 }],
    ['DeleteRecord', { Domain: 'example.org', RecordId: 12 }],
    [
      'CreateRecord',
      {
        Domain: 'example.org',
        SubDomain: '_acme-challenge',
        RecordType: 'TXT',
        RecordLine: '默认',
        Value: long_tok + '-new',
        TTL: 600
      }
    ]
  ])

  // Mixed TXT + CNAME on the challenge RR itself is ambiguous.
  const mixed_rr = tencentDnsOpen(
    'sid',
    'skey',
    TENCENT_DNS_HOST,
    async () =>
      resJson({
        RecordCountInfo: { TotalCount: 2 },
        RecordList: [
          {
            RecordId: 21,
            Name: '_acme-challenge',
            Type: 'TXT',
            Line: '默认',
            Status: 'ENABLE',
            Value: 'tok'
          },
          {
            RecordId: 22,
            Name: '_ACME-CHALLENGE',
            Type: 'CNAME',
            Line: '默认',
            Status: 'ENABLE',
            Value: 'alias.example.'
          }
        ]
      })
  )
  await expect(mixed_rr('example.org', '_acme-challenge')).rejects.toThrow(
    'Ambiguous DNS challenge record'
  )
})
